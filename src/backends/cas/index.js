import path from 'node:path';
import crypto from 'node:crypto';
import { createReadStream, createWriteStream, mkdirSync } from 'node:fs';
import { mkdir, open, opendir, readFile, rename, rm, stat, unlink } from 'node:fs/promises';
import { Readable, Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import Debug from 'debug';
import StorageBackend from '../StorageBackend.js';
import { blobHash, blobKey } from '../../utils/blob-key.js';
import adoptCacacheStore from './adopt-cacache.js';

const debug = Debug('stored:backend:cas');

const fault = (code, message) => Object.assign(new Error(message), { code });
const missing = error => error.code === 'ENOENT' || error.code === 'ENOTDIR';
const PAIR = /^[0-9a-f]{2}$/;
// A partial write this old belongs to nothing that is still running.
const STALE_MS = 24 * 60 * 60 * 1000;

/**
 * Local content store: every blob is one plain file at
 * `<root>/aa/bb/<sha256 hex>`, named by the SHA-256 of its bytes. There is no
 * index beside the files; the directory tree is the store. An S3 bucket in
 * `cas` mode has the same layout, so `rsync`, `aws s3 sync` or a file manager
 * can copy or inspect it, and `<root>/manifest/` (written by the workspace
 * runtime) says which document each blob belongs to.
 *
 * A key is the blob's own key (utils/blob-key). Writing under another key is
 * refused. A blob is written to `<root>/.tmp/`, flushed, and renamed into
 * place, so a file under `aa/bb/` is always complete; identical content
 * written twice ends as one file.
 *
 * `type = 'local'`: writes are synchronous, with no sync queue. Not watched
 * or scanned: nothing but this driver writes here.
 *
 * `config`: { root }
 */
export default class CasBackend extends StorageBackend {
    #root;
    #ready;

    constructor(name, config = {}) {
        super(name, config);
        if (!config.root) throw new Error('CasBackend requires root path');
        this.#root = path.resolve(config.root);
        this.type = 'local';
        mkdirSync(this.#root, { recursive: true });
        // A store written by the cacache driver is moved to this layout once,
        // before the first operation.
        this.#ready = adoptCacacheStore(this.#root);
        this.#ready.catch(() => {});
        debug(`CasBackend "${name}" initialized at ${this.#root}`);
    }

    get root() { return this.#root; }
    /** Every key is derived from the content, never chosen by the caller. */
    get contentAddressed() { return true; }
    static getCapabilities(config = {}) { return { ...super.getCapabilities(config), canEnumerate: true, trash: true }; }
    /** Unfinished writes, on the store's filesystem so that publishing one is a rename. */
    get tempDir() { return path.join(this.#root, '.tmp'); }

    #file(key) {
        const hash = blobHash(key);
        return hash ? path.join(this.#root, hash.slice(0, 2), hash.slice(2, 4), hash) : null;
    }

    #own(key, sha256) {
        if (key !== blobKey(sha256)) throw fault('INVALID_KEY', `A content store names every object by its SHA-256: expected "${blobKey(sha256)}", got "${key}"`);
    }

    async #partial() {
        await mkdir(this.tempDir, { recursive: true });
        return path.join(this.tempDir, `${Date.now()}-${crypto.randomUUID()}`);
    }

    // Put a finished, flushed file at its key. The rename replaces a file that
    // is already there with the same bytes, so a concurrent delete of that key
    // cannot leave the store without the blob this write promised.
    async #publish(partial, sha256) {
        const key = blobKey(sha256), file = this.#file(key);
        await mkdir(path.dirname(file), { recursive: true });
        await rename(partial, file);
        return { key, file };
    }

    // Stream `source` into a partial file, hashing on the way.
    async #receive(source) {
        await this.#ready;
        const partial = await this.#partial();
        const hash = crypto.createHash('sha256');
        let size = 0;
        const measure = new Transform({ transform(chunk, _encoding, done) { hash.update(chunk); size += chunk.length; done(null, chunk); } });
        try {
            await pipeline(source, measure, createWriteStream(partial));
            await flush(partial);
        } catch (error) {
            await rm(partial, { force: true });
            throw error;
        }
        return { partial, size, sha256: hash.digest('hex') };
    }

    async #store(source, key) {
        const { partial, size, sha256 } = await this.#receive(source);
        try {
            this.#own(key, sha256);
            await this.#publish(partial, sha256);
        } catch (error) {
            await rm(partial, { force: true });
            throw error;
        }
        debug(`PUT ${key} (${size} bytes)`);
        return { key, size };
    }

    put(key, data) { return this.#store(Readable.from([data]), key); }

    /** Store a copy of the file at `srcPath`. The file stays where it is. */
    commit(key, srcPath) { return this.#store(createReadStream(srcPath), key); }

    /**
     * Store a stream whose key is only known at its end. `resolveKey` receives
     * the complete, unpublished file ({ file, size, sha256 }) and returns the
     * key, which must be the content's own. When it throws, nothing is stored.
     */
    async ingestStream(source, resolveKey) {
        const { partial, size, sha256 } = await this.#receive(source);
        try {
            const key = await resolveKey({ file: partial, size, sha256 });
            this.#own(key, sha256);
            const { file } = await this.#publish(partial, sha256);
            return { key, size, file };
        } catch (error) {
            await rm(partial, { force: true });
            throw error;
        }
    }

    /**
     * Store a finished file the caller hands over by moving it in: no copy.
     * `sha256` (hex) is the file's digest, which the caller vouches for. A
     * file on another filesystem is streamed in and then removed.
     */
    async adoptFile(file, { sha256, size }, resolveKey) {
        await this.#ready;
        const key = await resolveKey({ file, size, sha256 });
        this.#own(key, sha256);
        try {
            await flush(file);
            const placed = await this.#publish(file, sha256);
            return { key, size, file: placed.file };
        } catch (error) {
            if (error.code !== 'EXDEV') throw error;
        }
        const stored = await this.#store(createReadStream(file), key);
        await rm(file, { force: true });
        return { ...stored, file: this.#file(key) };
    }

    async get(key, options = {}) {
        await this.#ready;
        const file = this.#file(key);
        if (!file) return null;
        if (!options.stream) return readFile(file).catch(error => { if (missing(error)) return null; throw error; });
        return await this.stat(key) ? createReadStream(file) : null;
    }

    /** A byte window of the blob; `end` is inclusive. Null when the key is absent. */
    async getRange(key, { start, end }) {
        return await this.stat(key) ? createReadStream(this.#file(key), { start, end }) : null;
    }

    async delete(key) {
        await this.#ready;
        const file = this.#file(key);
        if (!file) return false;
        try { await unlink(file); }
        catch (error) { if (missing(error)) return false; throw error; }
        debug(`DELETE ${key}`);
        return true;
    }

    async stat(key) {
        await this.#ready;
        const file = this.#file(key);
        if (!file) return null;
        const info = await stat(file).catch(error => { if (missing(error)) return null; throw error; });
        return info?.isFile() ? { key, size: info.size, modified: Math.round(info.mtimeMs), created: Math.round(info.birthtimeMs || info.mtimeMs) } : null;
    }

    /** The file that holds the bytes of `key`, with the SHA-256 it is named by. */
    async contentFile(key) {
        const info = await this.stat(key);
        return info ? { file: this.#file(key), size: info.size, sha256: blobHash(key) } : null;
    }

    async *list(options = {}) {
        await this.#ready;
        const { prefix = '' } = options;
        for await (const { key, file } of this.#blobs()) {
            if (prefix && !key.startsWith(prefix)) continue;
            const info = await stat(file).catch(() => null);
            if (info) yield { key, size: info.size, modified: Math.round(info.mtimeMs), created: Math.round(info.birthtimeMs || info.mtimeMs) };
        }
    }

    // Every blob file, in directory order. Anything else under the root (the
    // manifest, partial writes, set-aside files) is not a blob and is skipped.
    async *#blobs() {
        for await (const first of entries(this.#root)) {
            if (!first.isDirectory() || !PAIR.test(first.name)) continue;
            for await (const second of entries(path.join(this.#root, first.name))) {
                if (!second.isDirectory() || !PAIR.test(second.name)) continue;
                const directory = path.join(this.#root, first.name, second.name);
                for await (const blob of entries(directory)) {
                    const key = `${first.name}/${second.name}/${blob.name}`;
                    if (blob.isFile() && blobHash(key)) yield { key, file: path.join(directory, blob.name) };
                }
            }
        }
    }

    /** Remove what interrupted writes left in the partial-write directory:
     * files untouched for a day. A write in progress is not disturbed. */
    async collectGarbage() {
        await this.#ready;
        const result = { reclaimedCount: 0, reclaimedSize: 0 };
        for await (const entry of entries(this.tempDir)) {
            const file = path.join(this.tempDir, entry.name);
            const info = await stat(file).catch(() => null);
            if (!info?.isFile() || Date.now() - info.mtimeMs < STALE_MS) continue;
            await rm(file, { force: true });
            result.reclaimedCount++;
            result.reclaimedSize += info.size;
        }
        return result;
    }

    /**
     * Read every blob and compare it with the hash in its name. A blob that
     * does not match is moved to `<root>/.damaged/<sha256>`, out of the store
     * but still on disk, and reported.
     */
    async verify() {
        await this.#ready;
        const result = { verifiedCount: 0, verifiedSize: 0, damaged: [] };
        for await (const { key, file } of this.#blobs()) {
            const hash = crypto.createHash('sha256');
            let size = 0;
            try { for await (const chunk of createReadStream(file)) { hash.update(chunk); size += chunk.length; } }
            catch (error) { if (missing(error)) continue; throw error; }
            if (hash.digest('hex') === blobHash(key)) { result.verifiedCount++; result.verifiedSize += size; }
            else result.damaged.push(key);
        }
        return result;
    }

    async stop() { await this.#ready.catch(() => {}); }

    /** Remove every blob and partial write. Other files under the root stay. */
    async clear() {
        await this.#ready;
        for await (const entry of entries(this.#root)) {
            if (entry.isDirectory() && (PAIR.test(entry.name) || entry.name === '.tmp')) await rm(path.join(this.#root, entry.name), { recursive: true, force: true });
        }
    }
}

// Wait until the bytes of `file` are on disk.
async function flush(file) {
    const handle = await open(file, 'r');
    try { await handle.sync(); } finally { await handle.close(); }
}

async function* entries(directory) {
    let handle;
    try { handle = await opendir(directory); }
    catch (error) { if (missing(error)) return; throw error; }
    yield* handle;
}
