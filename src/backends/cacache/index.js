import fs from 'fs-extra';
import path from 'path';
import { createReadStream } from 'fs';
import { Readable } from 'stream';
import cacache from 'cacache';
import contentPath from 'cacache/lib/content/path.js';
import collectGarbage from '../../cache/collect-garbage.js';
import ingestStream, { adoptFile } from '../../cache/ingest-stream.js';
import compactIndex from '../../cache/compact-index.js';
import { clear, rebuild, remove } from '../../cache/references.js';
import Debug from 'debug';
import StorageBackend from '../StorageBackend.js';

const debug = Debug('stored:backend:cacache');

// memoize:false — this store fronts blobs up to ~20GB across 1M+ entries; never
// let cacache's in-memory LRU hold content. All bytes flow through streams.
const CACHE_OPTS = { memoize: false };

/**
 * cacache storage backend — a content-addressable local blob store.
 *
 * Same key/value CRUD surface as FileBackend, but bytes live in a cacache
 * content store (sha-keyed, deduped, integrity-checked) instead of a plain
 * directory tree. Keys are arbitrary `stored://<backend>/<key>` keys mapped to
 * content by cacache's index. `type = 'local'` so the Stored ingest path writes
 * bytes immediately (no SyncQueue).
 *
 * There is no meaningful protocol-native URL (the store is internal), so
 * `nativeUrl` is null and `stored://<backend>/<key>` is the only address.
 *
 * Not watched/scanned: it is a managed write target, not an external source —
 * `watch`/`scan` inherit the no-op base behaviour.
 *
 * `config`: { root } — the cacache store directory ("the data route").
 */
export default class CacacheBackend extends StorageBackend {
    #root;
    #mutations = Promise.resolve();

    constructor(name, config = {}) {
        super(name, config);
        if (!config.root) throw new Error('CacacheBackend requires root path');
        this.#root = path.resolve(config.root);
        this.type = 'local';
        fs.ensureDirSync(this.#root);
        // Explicit collection must never race an unpublished content write.
        // All mutations and maintenance share this queue.
        for (const method of ['put', 'commit', 'ingestStream', 'adoptFile', 'delete', 'clear']) {
            const run = this[method].bind(this);
            this[method] = (...args) => this.#serialize(() => run(...args));
        }
        debug(`CacacheBackend "${name}" initialized at ${this.#root}`);
    }

    get root() { return this.#root; }
    // list() streams the cacache index, so full-key enumeration works even
    // though the store is opaque byte-wise.
    static getCapabilities(config = {}) { return { ...super.getCapabilities(config), canEnumerate: true }; }
    // Legacy keyed writes/transfers still stage before checking preconditions.
    // Keep these outside cacache's tmp, which explicit verify() can remove.
    get tempDir() { return path.join(this.#root, '.stored-tmp'); }

    // Internal blob store: no protocol-native URL to surface.
    nativeUrl(_key) { return null; }

    // ─────────────────────────────────────────────────────────────────────────
    // CRUD Operations
    // ─────────────────────────────────────────────────────────────────────────

    async put(key, data) {
        const { size } = await ingestStream(this.#root, Readable.from([data]), () => ({ key }));
        debug(`PUT ${key} (${size} bytes)`);
        return { key, size };
    }

    // Commit an already-written file (the Stored streaming-ingest temp) at `key`
    // by streaming it into the content store.
    async commit(key, srcPath) {
        const { size } = await ingestStream(this.#root, createReadStream(srcPath), () => ({ key }));
        debug(`COMMIT ${key} (${size} bytes)`);
        return { key, size };
    }

    // Write bytes once using cacache's atomic content writer. A generated key
    // is only known after EOF; resolveKey can inspect the completed blob before
    // publication. Failed/aborted uploads never replace an existing key.
    async ingestStream(source, resolveKey) {
        return ingestStream(this.#root, source, async content => ({ key: await resolveKey(content) }));
    }

    // Move a finished file in instead of copying it (see adoptFile).
    async adoptFile(file, digest, resolveKey) {
        return adoptFile(this.#root, file, digest, async content => ({ key: await resolveKey(content) }));
    }

    // Ranged read for HTTP Range/streaming: cacache has no ranged API, so read a
    // byte window straight off the content-addressed blob file. `end` is
    // inclusive (matches HTTP Range and fs.createReadStream). Returns null on a
    // cache miss so the caller can fall back to a full read.
    async getRange(key, { start, end }) {
        const info = await cacache.get.info(this.#root, key);
        if (!info) return null;
        return createReadStream(contentPath(this.#root, info.integrity), { start, end });
    }

    async get(key, options = {}) {
        if (options.stream) {
            // get.stream emits ENOENT on miss; surface null instead of throwing.
            const exists = await cacache.get.info(this.#root, key);
            return exists ? cacache.get.stream(this.#root, key, CACHE_OPTS) : null;
        }
        try {
            const { data } = await cacache.get(this.#root, key, CACHE_OPTS);
            return data;
        } catch (err) {
            if (err.code === 'ENOENT') return null;
            throw err;
        }
    }

    /** Remove `key`. Its bytes go with it unless another key names them. */
    async delete(key) {
        const removed = await remove(this.#root, key);
        if (removed) debug(`DELETE ${key}`);
        return removed;
    }

    async stat(key) {
        const info = await cacache.get.info(this.#root, key);
        if (!info) return null;
        return { key, size: info.size, modified: info.time, created: info.time };
    }

    /** The file that holds the bytes of `key`, with the SHA-256 the store
     * addresses it by. Null for a missing key or a store keyed otherwise. */
    async contentFile(key) {
        const info = await cacache.get.info(this.#root, key);
        const digest = /^sha256-([A-Za-z0-9+/=]+)$/.exec(info?.integrity || '');
        if (!digest) return null;
        return { file: contentPath(this.#root, info.integrity), size: info.size, sha256: Buffer.from(digest[1], 'base64').toString('hex') };
    }

    async *list(options = {}) {
        const { prefix = '' } = options;
        // Stream the index so a 1M+ entry store is walked without ever building
        // the full key→info map in memory.
        for await (const info of cacache.ls.stream(this.#root)) {
            if (prefix && !info.key.startsWith(prefix)) continue;
            yield { key: info.key, size: info.size, modified: info.time, created: info.time };
        }
    }

    #serialize(fn) {
        const next = this.#mutations.catch(() => {}).then(fn);
        this.#mutations = next;
        return next;
    }

    collectGarbage() {
        return this.#serialize(() => collectGarbage(this.#root));
    }

    // Explicit integrity scrub only: reads all bytes and may discard corruption.
    verify() { return this.#serialize(async () => { const result = await cacache.verify(this.#root); await rebuild(this.#root); return result; }); }
    compact() { return this.#serialize(() => compactIndex(this.#root)); }

    async stop() {
        await this.#mutations;
    }

    // Drop the whole content store (index + content). Used by Destroy/reset paths.
    async clear() { return clear(this.#root); }
}
