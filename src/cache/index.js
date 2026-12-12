import path from 'node:path';
import crypto from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { link, mkdir, open, opendir, readFile, rename, rm, stat, writeFile } from 'node:fs/promises';
import { PassThrough, Readable, Transform, Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import Debug from 'debug';
import adoptCacacheCache from './adopt-cacache.js';

const debug = Debug('stored:cache');

const missing = error => error.code === 'ENOENT' || error.code === 'ENOTDIR';
// A partial write this old belongs to nothing that is still running.
const STALE_MS = 24 * 60 * 60 * 1000;

/**
 * The store's working copies: bytes kept under a key the caller chooses
 * (a content id waiting for upload, the staged content of a replica
 * operation, a thumbnail), each with a small metadata record.
 *
 * Layout, with `h` the SHA-256 of the key:
 *
 *   <root>/entries/<h[0:2]>/<h>.json       { key, file, sha256, size, time, metadata }
 *   <root>/entries/<h[0:2]>/<h>.<random>   the bytes `file` names
 *   <root>/.tmp/                           writes in progress
 *
 * The record is the entry: it is replaced by one rename, after the bytes it
 * names are in place, and the bytes it named before are removed afterwards.
 * A reader therefore sees the old entry or the new one, never a mix. Two keys
 * with the same bytes (alias, link) are hard links to one file, so removing a
 * key frees the bytes once the last name is gone.
 *
 * Nothing here is read back and compared on a normal read; `verify()` does
 * that on request.
 */
export default class Cache {
    #root;
    #ready;
    // Entry publication, removal and maintenance run one at a time. Receiving
    // bytes does not wait here.
    #mutations = Promise.resolve();

    constructor(config) {
        if (!config?.path) throw new Error('Cache path required');
        this.#root = path.resolve(config.path);
        // A cache written through cacache is converted once, before first use.
        this.#ready = adoptCacacheCache(this.#root, (key, file, info) => this.#enter(key, file, info, 'link'));
        this.#ready.catch(() => {});
        debug(`Cache initialized at "${this.#root}"`);
    }

    get root() { return this.#root; }
    get #tmp() { return path.join(this.#root, '.tmp'); }
    get #entries() { return path.join(this.#root, 'entries'); }

    #record(key) {
        const hash = crypto.createHash('sha256').update(key).digest('hex');
        const directory = path.join(this.#entries, hash.slice(0, 2));
        return { directory, base: path.join(directory, hash), record: path.join(directory, `${hash}.json`) };
    }

    async #read(key) {
        const { directory, record } = this.#record(key);
        let text;
        try { text = await readFile(record, 'utf8'); }
        catch (error) { if (missing(error)) return null; throw error; }
        try {
            const entry = JSON.parse(text);
            if (entry?.key === key && typeof entry.file === 'string') return { ...entry, path: path.join(directory, entry.file) };
        } catch { /* a damaged record is no entry */ }
        return null;
    }

    // Stream `source` into a partial file, hashing on the way.
    async #receive(source, { durable }) {
        await this.#ready;
        await mkdir(this.#tmp, { recursive: true });
        const partial = path.join(this.#tmp, `${Date.now()}-${crypto.randomUUID()}`);
        const hash = crypto.createHash('sha256');
        let size = 0;
        const measure = new Transform({ transform(chunk, _encoding, done) { hash.update(chunk); size += chunk.length; done(null, chunk); } });
        try {
            await pipeline(source, measure, createWriteStream(partial));
            if (durable) { const handle = await open(partial, 'r'); try { await handle.sync(); } finally { await handle.close(); } }
        } catch (error) {
            await rm(partial, { force: true });
            throw error;
        }
        return { partial, size, sha256: hash.digest('hex') };
    }

    // Give `key` the bytes of `file`, taken over by rename or shared by hard
    // link. Returns the entry, or null when a link is not possible.
    #enter(key, file, { sha256, size, metadata = {} }, how = 'rename') {
        if (typeof key !== 'string' || !key) throw new Error('Cache key required');
        return this.#serialize(async () => {
            const { directory, base, record } = this.#record(key);
            await mkdir(directory, { recursive: true });
            const name = `${path.basename(base)}.${crypto.randomBytes(6).toString('hex')}`;
            const target = path.join(directory, name);
            if (how === 'rename') await rename(file, target);
            else {
                try { await link(file, target); }
                catch (error) {
                    if (['EXDEV', 'EPERM', 'EMLINK', 'ENOTSUP', 'EOPNOTSUPP', 'ENOENT'].includes(error.code)) return null;
                    throw error;
                }
            }
            const prior = await this.#read(key);
            const entry = { key, file: name, sha256, size, time: Date.now(), metadata };
            const partial = `${record}.${process.pid}.tmp`;
            await writeFile(partial, JSON.stringify(entry));
            await rename(partial, record);
            if (prior && prior.file !== name) await rm(prior.path, { force: true });
            return { ...entry, path: target };
        });
    }

    async #write(source, key, metadata, options) {
        const { partial, size, sha256 } = await this.#receive(source, options);
        try { return await this.#enter(key, partial, { sha256, size, metadata }); }
        catch (error) { await rm(partial, { force: true }); throw error; }
    }

    /**
     * Store a stream whose key is only known at its end. `resolveEntry`
     * receives the complete file ({ file, size, sha256 }) and returns
     * `{ key, metadata }`. When it throws, nothing is stored. The bytes are
     * flushed to disk before the entry exists.
     */
    async ingestStream(source, resolveEntry) {
        const { partial, size, sha256 } = await this.#receive(source, { durable: true });
        try {
            const { key, metadata } = await resolveEntry({ file: partial, size, sha256 });
            const entry = await this.#enter(key, partial, { sha256, size, metadata });
            return { key, size, sha256, file: entry.path };
        } catch (error) {
            await rm(partial, { force: true });
            throw error;
        }
    }

    // Working copies of something held elsewhere: these do not wait for the disk.
    put(key, data, metadata = {}) { return this.#write(Readable.from([data]), key, metadata, { durable: false }); }

    /** A writable that enters `key` when it ends. Destroying it stores nothing. */
    putStream(key, metadata = {}) {
        const input = new PassThrough();
        // The write below starts reading a moment later; an input destroyed
        // before that must not go unheard.
        input.on('error', () => {});
        const written = this.#write(input, key, metadata, { durable: false });
        written.catch(() => {});
        return new Writable({
            write(chunk, encoding, done) { input.write(chunk, encoding, done); },
            final(done) { input.end(); written.then(() => done(), done); },
            destroy(error, done) {
                input.destroy(error || new Error('Cache write abandoned'));
                written.then(() => done(error), () => done(error));
            },
        });
    }

    /** Enter `key` for the bytes `source` (another key) holds. No bytes move. Null when `source` is gone. */
    async alias(key, source, metadata = {}) {
        await this.#ready;
        const info = await this.#read(source);
        return info ? this.#enter(key, info.path, { sha256: info.sha256, size: info.size, metadata }, 'link') : null;
    }

    /**
     * Enter `key` for a file another store holds (digest `sha256`, which the
     * caller vouches for) by hard link: no bytes are read or written. Neither
     * side rewrites a file in place, so the shared bytes never change under
     * either name. Null when the two cannot share a file.
     */
    async link(key, file, { sha256, size }, metadata = {}) {
        await this.#ready;
        return this.#enter(key, file, { sha256, size, metadata }, 'link');
    }

    /** `{ key, path, sha256, size, time, metadata }`, or null. */
    async getInfo(key) { await this.#ready; return this.#read(key); }
    has(key) { return this.getInfo(key); }

    /** The bytes and the entry. Rejects with ENOENT when the key is absent. */
    async get(key) {
        const info = await this.getInfo(key);
        if (!info) throw Object.assign(new Error(`No cache entry for "${key}"`), { code: 'ENOENT' });
        return { ...info, data: await readFile(info.path) };
    }

    /** The bytes as a stream, which fails with ENOENT when the key is absent. */
    getStream(key) {
        const self = this;
        return Readable.from((async function* () {
            const info = await self.getInfo(key);
            if (!info) throw Object.assign(new Error(`No cache entry for "${key}"`), { code: 'ENOENT' });
            yield* createReadStream(info.path);
        })(), { objectMode: false });
    }

    /** Remove `key`. Its bytes go with it unless another key shares them. */
    async delete(key) {
        await this.#ready;
        return this.#serialize(async () => {
            const info = await this.#read(key);
            if (!info) return false;
            await rm(this.#record(key).record, { force: true });
            await rm(info.path, { force: true });
            return true;
        });
    }

    async clear() {
        await this.#ready;
        return this.#serialize(async () => {
            await rm(this.#entries, { recursive: true, force: true });
            await rm(this.#tmp, { recursive: true, force: true });
        });
    }

    /** Every entry, one at a time, in no particular order. */
    async *listStream() {
        await this.#ready;
        for await (const { directory, name } of this.#files()) {
            if (!name.endsWith('.json')) continue;
            try {
                const entry = JSON.parse(await readFile(path.join(directory, name), 'utf8'));
                if (typeof entry?.key === 'string' && typeof entry.file === 'string') yield { ...entry, path: path.join(directory, entry.file) };
            } catch { /* removed meanwhile, or damaged */ }
        }
    }

    async *#files() {
        for await (const fan of entries(this.#entries)) {
            if (!fan.isDirectory()) continue;
            const directory = path.join(this.#entries, fan.name);
            for await (const file of entries(directory)) if (file.isFile()) yield { directory, name: file.name };
        }
    }

    async stats() {
        let count = 0, size = 0;
        for await (const entry of this.listStream()) { count += 1; size += entry.size || 0; }
        return { entries: count, size };
    }

    /**
     * Remove what interrupted writes left behind: bytes no entry names, and
     * partial writes older than a day. Reads no payloads.
     */
    async collectGarbage() {
        await this.#ready;
        return this.#serialize(async () => {
            const result = { reclaimedCount: 0, reclaimedSize: 0 };
            const drop = async file => {
                const info = await stat(file).catch(() => null);
                if (!info?.isFile()) return;
                await rm(file, { force: true });
                result.reclaimedCount++;
                result.reclaimedSize += info.size;
            };
            const live = new Set(), found = [];
            for await (const { directory, name } of this.#files()) {
                if (!name.endsWith('.json')) { found.push(path.join(directory, name)); continue; }
                try { live.add(path.join(directory, JSON.parse(await readFile(path.join(directory, name), 'utf8')).file)); }
                catch { /* a damaged record names nothing */ }
            }
            for (const file of found) if (!live.has(file)) await drop(file);
            for await (const entry of entries(this.#tmp)) {
                const file = path.join(this.#tmp, entry.name);
                const info = await stat(file).catch(() => null);
                if (info?.isFile() && Date.now() - info.mtimeMs > STALE_MS) await drop(file);
            }
            return result;
        });
    }

    /** Read every entry and compare it with its recorded hash. An entry whose
     * bytes are gone or differ is removed and reported as damaged. */
    async verify() {
        await this.#ready;
        const result = { verifiedCount: 0, verifiedSize: 0, damaged: [] };
        for await (const entry of this.listStream()) {
            const hash = crypto.createHash('sha256');
            let size = 0, readable = true;
            try { for await (const chunk of createReadStream(entry.path)) { hash.update(chunk); size += chunk.length; } }
            catch (error) { if (!missing(error)) throw error; readable = false; }
            if (readable && hash.digest('hex') === entry.sha256) { result.verifiedCount++; result.verifiedSize += size; continue; }
            // Only when the entry is still the one that was read.
            await this.#serialize(async () => {
                const current = await this.#read(entry.key);
                if (current?.file !== entry.file) return;
                await rm(this.#record(entry.key).record, { force: true });
                await rm(entry.path, { force: true });
                result.damaged.push(entry.key);
            });
        }
        return result;
    }

    #serialize(action) { const next = this.#mutations.catch(() => {}).then(action); this.#mutations = next; return next; }

    async stop() { await this.#ready.catch(() => {}); await this.#mutations.catch(() => {}); }
}

async function* entries(directory) {
    let handle;
    try { handle = await opendir(directory); }
    catch (error) { if (missing(error)) return; throw error; }
    yield* handle;
}
