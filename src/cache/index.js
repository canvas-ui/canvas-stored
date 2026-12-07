import cacache from 'cacache';
import Debug from 'debug';
import { PassThrough, Readable, Writable } from 'node:stream';
import collectGarbage from './collect-garbage.js';
import ingestStream, { linkFile } from './ingest-stream.js';
import compactIndex from './compact-index.js';
import { clear, enter, rebuild, remove } from './references.js';

const debug = Debug('stored:cache');

// memoize:false on every read/write — the cache fronts blobs up to ~20GB and is
// hit by 1M+ entries; cacache's in-memory LRU memoizer would defeat the point of
// a disk-backed store and risk OOM. Bytes always flow through the content store.
const CACHE_OPTS = { memoize: false };

export default class Cache {
    #root;
    #mutations = Promise.resolve();

    constructor(config) {
        if (!config?.path) throw new Error('Cache path required');
        this.#root = config.path;
        debug(`Cache initialized at "${this.#root}"`);
    }

    get root() { return this.#root; }

    ingestStream(source, resolveEntry) {
        return this.#serialize(() => ingestStream(this.#root, source, resolveEntry));
    }

    // Materializes the entire index into one object — fine for small stores, but
    // prefer listStream() at scale (1M+ entries) to avoid the in-RAM map.
    list() { return cacache.ls(this.#root); }

    // Streaming index walk: yields one entry at a time, never building the whole
    // index in memory. Use this for large stores.
    listStream() { return cacache.ls.stream(this.#root); }

    has(key) { return cacache.get.info(this.#root, key); }

    // Cache entries are working copies: nothing here waits for the disk.
    #write(source, key, metadata, published) {
        return ingestStream(this.#root, source, content => { published?.(content); return { key, metadata }; }, { durable: false });
    }

    put(key, data, metadata = {}) {
        return this.#serialize(() => this.#write(Readable.from([data]), key, metadata));
    }

    /** A writable that enters `key` once it ends, and emits `integrity`
     * before the key is published. It holds the mutation lock from its first
     * byte to its end. */
    putStream(key, metadata = {}) {
        const input = new PassThrough();
        const self = this;
        let written;
        return new Writable({
            construct(done) {
                const output = this;
                written = self.#serialize(() => {
                    done();
                    return self.#write(input, key, metadata, content => output.emit('integrity', content.integrity));
                });
                written.catch(error => output.destroy(error));
            },
            write(chunk, encoding, done) { input.write(chunk, encoding, done); },
            final(done) { input.end(); written.then(() => done(), done); },
            destroy(error, done) { input.destroy(error || new Error('Cache write abandoned')); done(error); },
        });
    }

    /** Enter `key` for the content `source` (another key of this cache)
     * already names. No bytes move. Null when `source` is gone. */
    alias(key, source, metadata = {}) {
        return this.#serialize(async () => {
            const info = await cacache.get.info(this.#root, source);
            return info ? enter(this.#root, key, info.integrity, { size: info.size, metadata }) : null;
        });
    }

    /** Enter `key` for a content file of another store by hard link (see
     * linkFile). Null when the two cannot share a file. */
    link(key, file, digest, metadata = {}) {
        return this.#serialize(() => linkFile(this.#root, key, file, digest, metadata));
    }

    get(key) { return cacache.get(this.#root, key, CACHE_OPTS); }

    getStream(key) { return cacache.get.stream(this.#root, key, CACHE_OPTS); }

    getInfo(key) { return cacache.get.info(this.#root, key); }

    /** Remove `key`. Its bytes go with it unless another key names them. */
    delete(key) { return this.#serialize(() => remove(this.#root, key)); }

    clear() { return this.#serialize(() => clear(this.#root)); }

    #serialize(action) { const next = this.#mutations.catch(() => {}).then(action); this.#mutations = next; return next; }
    // Explicit maintenance only. verify() reads all bytes and can discard
    // corrupt content with its keys; collection reclaims content no key names,
    // which a crash or a damaged key list can leave behind.
    verify() { return this.#serialize(async () => { const result = await cacache.verify(this.#root); await rebuild(this.#root); return result; }); }
    collectGarbage() { return this.#serialize(() => collectGarbage(this.#root)); }
    compact() { return this.#serialize(() => compactIndex(this.#root)); }
    async stop() { await this.#mutations; }

    // Stream the index so a 1M+ entry store is tallied without ever holding the
    // full key set in memory.
    async stats() {
        let entries = 0;
        let size = 0;
        for await (const entry of cacache.ls.stream(this.#root)) {
            entries += 1;
            size += entry.size || 0;
        }
        return { entries, size };
    }
}
