import EventEmitter2 from 'eventemitter2';
import path from 'path';
import crypto from 'crypto';
import MutationQueue from './runtime/MutationQueue.js';
import { createReadStream, createWriteStream, promises as fsp } from 'fs';
import { once } from 'events';
import { Readable } from 'stream';
import { pipeline } from 'stream/promises';
import { setImmediate as yieldToIO } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import Debug from 'debug';
import Cache from './cache/index.js';
import { blobKey } from './utils/blob-key.js';
import BackendManager from './backends/BackendManager.js';
export { getBackendCapabilities } from './backends/BackendManager.js';
import Index from './index/index.js';
import { prepareIndex } from './storage/recover-index.js';
import SyncQueue from './sync/SyncQueue.js';
import JobQueue from './sync/JobQueue.js';
import Ledger from './sync/Ledger.js';
import Mirror from './sync/Mirror.js';
import BackendTrash from './trash.js';
import ReplicaService from './sync/ReplicaService.js';
import { isBuffer, isFileAsync, isStream, resolveStoredPaths } from './utils/common.js';
import { checksumBuffer, checksumStream, formatId } from './utils/checksum.js';
import { detectMimeType, detectMimeFromHead } from './utils/mime.js';

const debug = Debug('stored');
// Source retirement belongs to the final move event, never a source-loss unlink.
const MOVE_SOURCE = Symbol('move-source');
// A remote source already downloaded for this copy: { path, checksums, size, backend, key }.
const STAGED = Symbol('staged-source');

const HEAD_BYTES = 4096;

async function readHead(file) {
    const handle = await fsp.open(file, 'r');
    try {
        const buffer = Buffer.alloc(HEAD_BYTES);
        const { bytesRead } = await handle.read(buffer, 0, HEAD_BYTES, 0);
        return buffer.subarray(0, bytesRead);
    } finally { await handle.close(); }
}

// A filesystem move reaches the watcher as unlink(old) + add(new). Unlink
// processing is held back this long so an add carrying the same inode can
// claim it as a rename (in-place URL rewrite, no orphan churn). Expired
// holds process as genuine deletions.
const RENAME_WINDOW_MS = 1000;

// A copy/move writes and deletes through the same watched roots the file
// backends observe, so our own writes come back as add/unlink events. Affected
// keys are suppressed for the duration of the operation plus this grace period
// (chokidar's awaitWriteFinish alone is 200ms, and an unlink is held for
// RENAME_WINDOW_MS on top) — without it a move is seen a second time as a
// delete of the source, which downstream drops the location for.
const MOVE_SUPPRESS_MS = 3000;

export default class Stored extends EventEmitter2 {
    /** Safe startup for persistent indexes. The sync constructor remains for
     * callers that already verified their environment (or create a new one).
     */
    static async open(config = {}) {
        const databasePath = resolveStoredPaths(config).index;
        config.onStartupStage?.({ stage: 'stored.index.verify', databasePath });
        const recovery = await prepareIndex(databasePath);
        if (recovery) {
            config.onStartupStage?.({ stage: 'stored.index.quarantined', ...recovery });
            console.warn(`Stored index verification failed; preserved at ${recovery.preservedIndexPath}. Opening an empty index; rescan backends to rebuild. Operational records remain in quarantine. Reason: ${recovery.reason}`);
        }
        config.onStartupStage?.({ stage: 'stored.index.open', databasePath });
        return new this(config);
    }

    supportsScopedFolderDeletion = true;
    #mutations;
    #closing = false;
    #stopPromise = null;

    withStorageMutation(action, operation) { return this.#mutations.run(action, operation); }
    detachedStorageWork(action) { return this.#mutations.detach(action); }
    get mutationDiagnostics() { return this.#mutations.diagnostics; }
    #cache;
    #backends;
    #index;
    #config;
    #paths;
    #syncQueue;
    #extract;   // optional injected metadata extractor: (source,{mimeType,key})→Promise<obj>
    // `${backend}|${dev}:${ino}` → { data, timer } — unlink events held for
    // RENAME_WINDOW_MS awaiting a same-inode add (see #handleFileEvent).
    #pendingUnlinks = new Map();
    // `${backend}:${key}` → refcount. Watcher events for these keys are ours
    // (an in-flight copy/move) and must not be re-processed as external change.
    #suppressedKeys = new Map();
    // id → [{ sourceLocation, target, destKey }] — moves onto a `type:'remote'`
    // backend, held until the SyncQueue confirms the destination write. The
    // source is only removed once the copy is durable somewhere else.
    #pendingMoves = new Map();
    #retention = null;
    #retainedDb = null;
    #retentionTasks = new Map();
    #trash;
    #sweepTimer = null;
    #directoryMovesDb = null;
    #directoryMoveTasks = new Map();
    #moveUnqueued;
    #replicas;

    constructor(config = {}) {
        // Wildcards (':' delimiter) let consumers bind `object:*` across backends.
        super({ wildcard: true, delimiter: ':', maxListeners: 100, verboseMemoryLeak: false });
        this.#mutations = new MutationQueue({ onStall: config.onStall || (state => debug('Mutation still pending: %o', state)) });
        // API/FUSE mutations and replication share one physical executor.
        // Reentrant calls (rename -> move, replica -> write) keep the lock.
        for (const name of ['put', 'copy', 'move', 'writeObject', 'removeObject', 'removeToTrash', 'renameObject', 'renameDirectory', 'trashDirectory', 'removeDirectory',
            'ensureDirectory', 'removeEmptyDirectory', 'restoreTrash', 'discardTrash', 'restoreRetained', 'deleteByUrl', 'delete']) {
            const method = this[name].bind(this);
            if (name === 'move') this.#moveUnqueued = method;
            if (name === 'copy') this[name] = (idOrKey, options = {}) => this.#routeCopy(method, idOrKey, options);
            // A delete or rename on a streaming remote is one request and one
            // index transaction, so several run side by side.
            else if (name === 'removeObject' || name === 'renameObject') {
                this[name] = (backendName, ...rest) => (this.#streamsRemote(backendName)
                    ? method(backendName, ...rest)
                    : this.withStorageMutation(() => method(backendName, ...rest), name));
            } else this[name] = (...args) => this.withStorageMutation(() => method(...args), name);
        }
        this.#paths = resolveStoredPaths(config);
        this.#config = {
            checksums: config.checksums || ['sha256'],
            primaryChecksum: config.primaryChecksum || 'sha256',
            ...config,
        };
        // Retention window for displaced bytes (overwrite/delete on a local
        // file backend): `{ days }`; absent/false = off. See #retain().
        const days = config.retention ? Number(config.retention.days ?? 30) : 0;
        this.#retention = days > 0 ? { days, sweepEveryMs: Number(config.retention.sweepEveryMs ?? 60 * 60_000) } : null;

        this.#extract = typeof config.extract === 'function' ? config.extract : null;

        this.#cache = new Cache({ path: this.#paths.cache });
        this.#backends = new BackendManager();
        // The index's change log is re-emitted as `change` events (one per
        // entry, after the transaction that produced them committed).
        this.#index = new Index(this.#paths.index, {
            changes: config.changes,
            onChange: (entries) => this.detachedStorageWork(() => { for (const entry of entries) this.emit('change', entry); }),
        });

        this.#trash = new BackendTrash(this);

        try { this.#replicas = new ReplicaService(this, config.replication || {}); }
        catch (error) { this.#index.close(); void this.#cache.stop(); throw error; }
        this.#replicas.on('changed', operation => this.detachedStorageWork(() => this.emit('replica:changed', operation)));
        this.#replicas.on('fault', error => this.emit('error', error));
        this.#syncQueue = new SyncQueue({ service: this.#replicas });
        this.#syncQueue.on('synced', ({ id, results }) => this.#handleSyncResult(id, results));
        this.#syncQueue.on('error', error => this.emit('error', error));
        this.#pendingMoves = this.#index.openDB('pending-moves.v1');

        debug('Stored initialized');
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Getters
    // ─────────────────────────────────────────────────────────────────────────

    get root() { return this.#paths.root; }
    get paths() { return { ...this.#paths }; }
    get dataPath() { return this.#paths.data; }
    get cache() { return this.#cache; }
    get index() { return this.#index; }
    get backends() { return this.#backends; }
    get replicas() { return this.#replicas; }

    // Called only after the executor has verified the exact target bytes.
    // `row` is the backend row of an upload that just finished, when the
    // caller has it; otherwise the key is looked up.
    async acknowledgeReplica(backendName, key, id, origin, row = null) {
        const stat = row || await this.#backends.get(backendName).stat(key);
        if (!stat) throw new Error('Verified replica disappeared');
        const meta = this.#index.get(id);
        if (!meta) throw new Error('Replica content is not indexed');
        const location = this.#buildLocation(backendName, key, true, {
            size: stat.size, mtime: stat.modified,
            ...(stat.rev != null ? { rev: stat.rev } : {}),
            ...(stat.ino != null ? { ino: stat.ino, dev: stat.dev } : {}),
        });
        const saved = this.#index.put(id, { ...meta, locations: this.#mergeLocations(meta, [location]) }, { origin });
        this.#emitLocationEvent('location:add', saved, location, { origin });
    }

    /** Drop the placeholder locations of copies that never arrived. Returns
     * whether the content still has a verified copy somewhere. */
    forgetPendingReplicas(id, endpoints) {
        const meta = this.#index.get(id);
        if (!meta) return false;
        const pending = l => l.synced === false && endpoints.some(e => e.backend === l.backend && e.key === l.key);
        const locations = (meta.locations || []).filter(l => !pending(l));
        const kept = locations.some(l => l.synced !== false);
        if (kept && locations.length !== meta.locations.length) this.#index.put(id, { ...meta, locations });
        return kept;
    }

    async ensureDirectory(backendName, key) {
        const backend = this.#backends.get(backendName);
        if (!this.#replicas.capabilities(backendName).directories || !this.#isSafeKey(key)) throw new Error('Safe directory creation is unsupported');
        if (!(await this.#verifyBackendRoot(backend)).ok) throw Object.assign(new Error('Backend is offline'), { code: 'BACKEND_UNAVAILABLE', retryable: true });
        return backend.createContainer(key);
    }

    async removeEmptyDirectory(backendName, key) {
        const backend = this.#backends.get(backendName);
        if (!this.#replicas.capabilities(backendName).directories || !this.#isSafeKey(key) || typeof backend.removeEmptyContainer !== 'function') throw new Error('Safe directory removal is unsupported');
        if (!(await this.#verifyBackendRoot(backend)).ok) throw Object.assign(new Error('Backend is offline'), { code: 'BACKEND_UNAVAILABLE', retryable: true });
        return backend.removeEmptyContainer(key);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Backend Management
    // ─────────────────────────────────────────────────────────────────────────

    addBackend(name, config) {
        const backend = this.#backends.add(name, config);

        backend.on('file:add', e => this.#handleFileEvent('file:add', e));
        backend.on('file:change', e => this.#handleFileEvent('file:change', e));
        backend.on('file:unlink', e => this.#handleFileEvent('file:unlink', e));
        // Generic change events from non-file backends — forwarded as-is for
        // consumers; they carry {backend, kind, key, ...}.
        backend.on('object:add', e => this.emit('object:add', e));
        backend.on('object:change', e => this.emit('object:change', e));
        backend.on('object:unlink', e => this.emit('object:unlink', e));
        backend.on('backend:state', e => this.emit('backend:state', e));
        backend.on('scan:start', e => this.emit('scan:start', e));
        backend.on('scan:complete', e => this.emit('scan:complete', e));
        backend.on('error', e => this.emit('error', e));

        backend.isDirectoryProtected = key => this.#replicas.owners().some(owner => owner.replicas.some(r =>
            r.kind === 'directory' && r.backend === name && (r.key === key || r.key.startsWith(`${key}/`))));
        // A driver that polls on its own asks the index before it reads an object.
        backend.knownChecksums = (key, stat) => this.#knownIfUnchanged(name, key, stat);
        if (config.watch) backend.watch().catch(error => {
            debug('Backend %s watcher startup failed: %s', name, error.message);
            this.emit('backend:state', { backend: name, watching: false, error: error.message });
            if (this.listenerCount('error')) this.emit('error', error);
        });
        return backend;
    }

    // Unregister a backend and drop its now-dangling locations from the index.
    // Entries left with no locations are removed (the index is derived state —
    // synapsd documents are durable and rebuildable via scan()).
    async removeBackend(name) {
        const removed = await this.#backends.remove(name);
        if (removed) this.#removeMissingLocations(name, new Set());
        return removed;
    }

    listBackends() { return this.#backends.list(); }
    getBackend(name) { return this.#backends.get(name); }
    getBackendCapabilities(name) { return this.#backends.get(name)?.capabilities || null; }

    /**
     * Parse a canonical `stored://<backend>/<key>` URL. The backend name may
     * itself contain colons (e.g. `workspace:data`), so we split on the first
     * `/` after the scheme. Returns { backend, key } or null if malformed.
     */
    #parseStoredUrl(url) {
        const prefix = 'stored://';
        if (typeof url !== 'string' || !url.startsWith(prefix)) return null;
        const rest = url.slice(prefix.length);
        const slash = rest.indexOf('/');
        if (slash < 0) return null;
        return { backend: rest.slice(0, slash), key: rest.slice(slash + 1) };
    }

    // Fetch bytes directly by `stored://` URL, bypassing the content index.
    // Returns Buffer | null (never throws on bad input).
    async getByUrl(url) {
        const p = this.#parseStoredUrl(url);
        const backend = p && this.#backends.get(p.backend);
        return backend ? backend.get(p.key) : null;
    }

    // Same as getByUrl but returns a Readable | null.
    async getStreamByUrl(url) {
        const p = this.#parseStoredUrl(url);
        const backend = p && this.#backends.get(p.backend);
        return backend ? backend.get(p.key, { stream: true }) : null;
    }

    /**
     * Ranged stream for HTTP Range / media streaming. Returns
     * `{ stream, ranged }` where `ranged` is true only when the backend actually
     * served the requested byte window (`getRange`). Backends without ranged
     * reads (e.g. remote proxies) fall back to a full stream with `ranged:false`,
     * so the caller can respond 200 instead of a length-mismatched 206.
     * `range` = { start, end } with an inclusive `end`. Null on a miss.
     */
    async getRangeStreamByUrl(url, range) {
        const p = this.#parseStoredUrl(url);
        const backend = p && this.#backends.get(p.backend);
        if (!backend) return null;
        if (typeof backend.getRange === 'function') {
            const stream = await backend.getRange(p.key, range);
            if (stream) return { stream, ranged: true };
        }
        const stream = await backend.get(p.key, { stream: true });
        return stream ? { stream, ranged: false } : null;
    }

    /**
     * Delete the bytes behind a `stored://<backend>/<key>` URL. Does not touch
     * the consumer's document index (synapsd owns that) — callers trim
     * `locations[]` — but DOES drop the location from stored's own index: an
     * index that still claims bytes we just deleted makes a later `copy()` skip
     * the target as "already there" and report success for a no-op.
     * Returns { ok:boolean, reason?:'malformed-url'|'unknown-backend'|'read-only-backend' }.
     */
    async deleteByUrl(url) {
        const p = this.#parseStoredUrl(url);
        if (!p) return { ok: false, reason: 'malformed-url' };
        const backend = this.#backends.get(p.backend);
        if (!backend) return { ok: false, reason: 'unknown-backend' };
        if (!backend.canDelete) return { ok: false, reason: 'read-only-backend' };
        const retained = await this.#retain(p.backend, p.key, this.#index.get(`${p.backend}:${p.key}`), 'delete');
        const trashed = retained?.trashItem;
        const deleted = !!(await backend.delete(p.key));
        if (deleted) this.#trash.finish(trashed);
        if (deleted) this.#dropLocation(p.backend, p.key);
        return { ok: deleted };
    }

    /**
     * Forget one location we just deleted the bytes for. Emits
     * `object:location:remove` when the content survives elsewhere; drops the
     * whole entry when that was its last home.
     */
    #dropLocation(backendName, key) {
        const meta = this.#index.get(`${backendName}:${key}`);
        if (!meta) return;
        const removed = (meta.locations || []).find(l => l.backend === backendName && l.key === key);
        const remaining = (meta.locations || []).filter(l => !(l.backend === backendName && l.key === key));
        if (remaining.length === 0) {
            this.#index.delete(meta.id);
            return;
        }
        const saved = this.#index.put(meta.id, { ...meta, locations: remaining });
        if (removed) this.#emitLocationEvent('location:remove', saved, removed, { reason: 'deleted' });
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Core API — cache-first writes, cache-first reads
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Store a blob. Accepts Buffer | string (content) | filesystem path |
     * Readable. Paths and streams are ingested without ever materializing the
     * whole blob in memory. `backends` is required (no implicit fan-out).
     * `adopt: true` with a path hands the file over (writeObject takes the
     * same option): a blob-store target moves
     * it in rather than copying it, and the file is gone afterwards. With
     * `checksums` (hex per configured algorithm, computed by the caller as the
     * bytes arrived) the file is not read again to hash it.
     * Returns { ok:true, id, key, size, mimeType, checksums, locations, ... }
     * or { ok:false, reason:'no-targets'|'unknown-backend' }.
     */
    async put(blob, options = {}) {
        const { key, backends, metadata = {} } = options;
        if (!Array.isArray(backends) || backends.length === 0) return { ok: false, reason: 'no-targets' };

        const targets = backends
            .map(name => ({ name, backend: this.#backends.get(name) }))
            .filter(t => t.backend);
        if (!targets.length) return { ok: false, reason: 'unknown-backend' };

        const ingestOptions = { mtime: options.mtime ?? null };
        const ingest = (isBuffer(blob) || (typeof blob === 'string' && !await isFileAsync(blob)))
            ? await this.#ingestMemory(blob, targets, key, options.mimeType, ingestOptions)
            : (options.adopt && typeof blob === 'string')
                ? await this.#ingestAdopted(blob, targets, key, options.mimeType, { ...ingestOptions, checksums: options.checksums })
                : await this.#ingestStream(blob, targets, key, options.mimeType, ingestOptions);

        // Caller-supplied metadata + inline-extracted (EXIF/GPS/dimensions/media)
        // → persisted under `custom`, returned to caller + on the 'put' event.
        const extracted = ingest.extracted && Object.keys(ingest.extracted).length ? ingest.extracted : null;
        let meta;
        this.#index.transaction(() => {
        meta = this.#index.put(ingest.id, {
            checksums: ingest.checksums,
            size: ingest.size,
            mimeType: ingest.mimeType,
            locations: this.#mergeLocations(this.#index.get(ingest.id) || {}, ingest.locations),
            custom: extracted ? { ...metadata, ...extracted } : metadata,
        }, { origin: options.origin });

        if (ingest.remoteTargets.length) {
            this.#syncQueue.enqueue({ id: ingest.id, cacheRoot: this.#cache.root, cacheKey: ingest.id, targets: ingest.remoteTargets });
        }

        });

        this.emit('put', { id: ingest.id, key: ingest.finalKey, metadata: meta });
        debug(`PUT ${ingest.id.slice(0, 19)}... → ${targets.map(t => t.name).join(', ')}`);
        return { ok: true, key: ingest.finalKey, ...meta };
    }

    async get(idOrKey) { return this.#read(idOrKey, false); }
    async getStream(idOrKey) { return this.#read(idOrKey, true); }

    async delete(idOrKey, options = {}) {
        const meta = this.#index.get(idOrKey);
        if (!meta) return { ok: false, reason: 'not-found' };

        this.#cache.delete(meta.id).catch(() => {});

        let targets = meta.locations || [];
        if (Array.isArray(options.urls)) {
            const set = new Set(options.urls);
            targets = targets.filter(l => set.has(`stored://${l.backend}/${l.key}`));
        } else if (Array.isArray(options.backends)) {
            targets = targets.filter(l => options.backends.includes(l.backend));
        }

        const deleted = [];
        const removed = new Set();
        for (const loc of targets) {
            const backend = this.#backends.get(loc.backend);
            const retained = backend && await this.#retain(loc.backend, loc.key, meta, 'delete');
            const trashed = retained?.trashItem;
            if (backend && await backend.delete(loc.key)) {
                this.#trash.finish(trashed);
                deleted.push(loc.backend);
                removed.add(loc);
            }
        }

        const remaining = (meta.locations || []).filter(l => !removed.has(l));
        if (remaining.length === 0) {
            this.#index.delete(meta.id);
        } else {
            meta.locations = remaining;
            this.#index.put(meta.id, meta);
            // Content survives elsewhere — consumers patch locations[] in place
            // rather than treating this as the object going away.
            for (const loc of removed) this.#emitLocationEvent('location:remove', meta, loc, { reason: 'deleted' });
        }

        this.emit('delete', { id: meta.id, backends: deleted });
        return { ok: true, deleted, kept: remaining.map(l => l.backend) };
    }

    async stat(idOrKey) { return this.#index.get(idOrKey); }
    async has(idOrKey) { return this.#index.has(idOrKey); }

    // ─────────────────────────────────────────────────────────────────────────
    // Change log + listing — the feed remote mirrors tail
    // ─────────────────────────────────────────────────────────────────────────

    /** See Index.changes(): `{ changes, head, oldest, cursor, cursorTooOld }`. */
    changes(options = {}) { return this.#index.changes(options); }
    head() { return this.#index.head(); }
    oldest() { return this.#index.oldest(); }
    trimChanges(options = {}) { return this.#index.trimChanges(options); }

    /** Page one backend's indexed keys in key order: `{ objects, cursor }`. */
    listObjects(backendName, options = {}) {
        if (!this.#backends.get(backendName)) return { objects: [], cursor: null, reason: 'unknown-backend' };
        return this.#index.locationsByBackend(backendName, options);
    }

    /**
     * Suppress watcher echoes for keys an external caller is about to write
     * or delete through the backend directly. Returns the release function.
     */
    holdKeys(keys) { return this.#holdKeys(Array.isArray(keys) ? keys : [keys]); }

    // ─────────────────────────────────────────────────────────────────────────
    // Keyed object writes — precondition-checked, succession-preserving
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Write `source` (Buffer | string content | file path | Readable) to
     * `backend:key`, replacing whatever is there, with HTTP-style preconditions
     * evaluated against the index right before the swap:
     *   - `ifMatch`: the sha256 (or content id) the caller believes is there
     *   - `ifNoneMatch: '*'`: the key must be free
     *   - `sha256`: what the bytes must hash to (a corrupted upload is refused)
     * The bytes are staged on the backend's own filesystem and renamed into
     * place, then the SAME watcher path a local edit takes is fed with the
     * resulting stat — so consumers see one `object:add` (with `previous` on
     * an edit) exactly as if the file had been dropped into the folder, and
     * the backend's own watcher echo is suppressed.
     *
     * Returns `{ ok:true, id, sha256, size, mtime, seq, previous, unchanged? }`
     * or `{ ok:false, reason, ... }` — `reason:'precondition-failed'` carries
     * `current` (`{ id, sha256, size, mtime }` | null) so callers can report
     * what is actually there.
     */
    async writeObject(backendName, key, source, options = {}) {
        const backend = this.#backends.get(backendName);
        if (!backend) return { ok: false, reason: 'unknown-backend', backend: backendName };
        if (!backend.canWrite) return { ok: false, reason: 'read-only-target', backend: backendName };
        const remoteCreate = backend.type === 'remote' && typeof backend.createFrom === 'function'
            && String(options.ifNoneMatch || '').trim() === '*';
        if ((!remoteCreate && backend.type !== 'local') || typeof backend.commit !== 'function') {
            return { ok: false, reason: 'unsupported-backend', backend: backendName };
        }
        const destKey = this.#normalizeKey(key, { nfc: true });
        if (!destKey || !this.#isSafeKey(destKey)) return { ok: false, reason: 'invalid-key', key };
        const live = await this.#verifyBackendRoot(backend);
        if (!live.ok) return { ok: false, reason: 'target-offline', backend: backendName, detail: live.reason };

        const pathKey = `${backendName}:${destKey}`;
        // `adopt`: the source path is a finished file the caller hands over
        // (a resumable upload's part). It is placed itself, not copied, and
        // stays where it is if the write does not happen.
        const adopted = options.adopt && typeof source === 'string' && await isFileAsync(source);
        const tempDir = backend.tempDir || path.join(this.#paths.cache, '.tmp');
        const tempPath = adopted ? source : path.join(tempDir, `${Date.now()}-${crypto.randomUUID()}`);
        if (!adopted) await fsp.mkdir(tempDir, { recursive: true });
        let ingress = null;
        let accepted = false;

        try {
            const known = adopted && options.checksums && this.#config.checksums.every(algo => /^[0-9a-f]+$/.test(options.checksums[algo] || ''));
            const { checksums, size, head } = known
                ? { checksums: Object.fromEntries(this.#config.checksums.map(algo => [algo, options.checksums[algo]])), size: (await fsp.stat(tempPath)).size, head: await readHead(tempPath) }
                : adopted
                    ? await this.#hashFile(tempPath)
                    : await this.#hashToFile(isBuffer(source) ? Readable.from([source])
                        : (typeof source === 'string' && !await isFileAsync(source)) ? Readable.from([Buffer.from(source)])
                            : (isStream(source) ? source : createReadStream(source)), tempPath);
            const id = formatId(checksums, this.#config.primaryChecksum);
            const sha256 = checksums.sha256 ?? null;
            if (options.sha256 && sha256 && String(options.sha256).toLowerCase() !== sha256) {
                return { ok: false, reason: 'checksum-mismatch', expected: String(options.sha256).toLowerCase(), actual: sha256 };
            }

            const indexed = this.#index.get(pathKey);
            const physical = await backend.stat(destKey);
            let current = physical && indexed?.locations?.some(l => l.backend === backendName && l.key === destKey && l.synced !== false) ? indexed : null;
            if (physical && backend.config.driver === 'file') {
                // A watcher/index can lag behind an external writer. Check
                // actual bytes before preconditions or the unchanged shortcut,
                // and index previously unknown files so overwrites retain them.
                const input = await backend.get(destKey, { stream: true });
                const actual = await checksumStream(Buffer.isBuffer(input) ? Readable.from([input]) : input);
                const after = await backend.stat(destKey);
                if (!after || ['size', 'modified', 'ino', 'dev'].some(k => physical[k] !== after[k])) return { ok: false, reason: 'source-changed' };
                if (!current || current.checksums?.sha256 !== actual.sha256) current = await this.refreshObject(backendName, destKey);
            }
            const currentLoc = current?.locations?.find(l => l.backend === backendName && l.key === destKey) || null;
            const failed = this.#checkPrecondition(current, currentLoc, options);
            if (failed) return failed;

            if (current && current.id === id) {
                // Same bytes already there — nothing to write, nothing to log.
                let mtime = currentLoc?.mtime ?? null;
                if (options.mtime != null && typeof backend.utimes === 'function') {
                    await backend.utimes(destKey, options.mtime).catch(() => {});
                    const st = await backend.stat(destKey).catch(() => null);
                    if (st?.modified != null && currentLoc) {
                        mtime = st.modified;
                        this.#index.put(current.id, {
                            ...current,
                            locations: current.locations.map(l => (l === currentLoc ? { ...l, mtime: st.modified, size: st.size } : l)),
                        });
                    }
                }
                return { ok: true, unchanged: true, id, sha256, checksums, size: current.size, mtime, seq: this.#index.head(), previous: null };
            }

            const mimeType = options.mimeType || await detectMimeFromHead(head, destKey);
            if (!String(options.origin || '').startsWith('replica:')) ingress = await this.#replicas.captureIngress(backendName, destKey, id, tempPath);
            const release = this.#holdKeys([pathKey]);
            try {
                const retained = current ? await this.#retain(backendName, destKey, current) : null;
                let placed = null;
                if (current && retained && typeof backend.trashFile === 'function') {
                    // Capture the actual inode before publishing. A writer
                    // outside Stored can race a precondition/retention read;
                    // its bytes must survive even if it keeps the inode open.
                    const captured = this.#trash.prepare(backendName, destKey, { retained, reason: 'overwrite' });
                    this.#trash.quarantine(captured);
                    const moved = await backend.trashFile(destKey, captured.id);
                    this.#trash.finish(captured);
                    if (moved.checksums.sha256 !== current.checksums?.sha256) {
                        await this.#trash.restore(backendName, captured.id).catch(() => {});
                        return { ok: false, reason: 'source-changed', trashId: captured.id };
                    }
                    try { placed = await backend.createFrom(destKey, tempPath, { owned: true, sha256 }); }
                    catch (error) {
                        await this.#trash.restore(backendName, captured.id).catch(() => {});
                        if (error.code === 'EEXIST') return { ok: false, reason: 'precondition-failed', trashId: captured.id };
                        throw error;
                    }
                } else if (String(options.ifNoneMatch || '').trim() === '*') {
                    if (typeof backend.createFrom !== 'function') return { ok: false, reason: 'unsupported-backend' };
                    try { placed = await backend.createFrom(destKey, tempPath, { owned: true, sha256 }); }
                    catch (error) {
                        if (error.code === 'EEXIST') return { ok: false, reason: 'precondition-failed', current: null };
                        throw error;
                    }
                } else if (typeof backend.renameFrom === 'function') {
                    try { placed = await backend.renameFrom(destKey, tempPath); }
                    catch (err) { if (err.code !== 'EXDEV') throw err; }
                }
                if (!placed) {
                    await backend.commit(destKey, tempPath);
                    placed = await backend.stat(destKey).catch(() => null);
                }
                if (options.mtime != null && typeof backend.utimes === 'function') {
                    await backend.utimes(destKey, options.mtime).catch(() => {});
                    placed = (await backend.stat(destKey).catch(() => null)) || placed;
                }
                const absPath = typeof backend.resolveKeyPath === 'function' ? backend.resolveKeyPath(destKey) : null;
                this.#handleFileEvent(current ? 'file:change' : 'file:add', {
                    backend: backendName,
                    key: destKey,
                    path: absPath,
                    checksums,
                    mimeType,
                    size,
                    modified: placed?.modified,
                    rev: placed?.rev,
                    dev: placed?.dev,
                    ino: placed?.ino,
                    ...(options.origin ? { origin: options.origin } : {}),
                }, { force: true });

                const saved = this.#index.get(id);
                const loc = saved?.locations?.find(l => l.backend === backendName && l.key === destKey) || null;
                debug(`WRITE ${pathKey} ← ${id.slice(0, 19)}...${current ? ` (replaces ${current.id.slice(0, 19)}...)` : ''}`);
                this.#replicas.commitIngress(ingress);
                accepted = true;
                return {
                    ok: true,
                    id,
                    sha256,
                    checksums,
                    size,
                    mimeType,
                    mtime: loc?.mtime ?? placed?.modified ?? null,
                    seq: this.#index.head(),
                    previous: current ? { id: current.id, checksums: current.checksums } : null,
                };
            } finally {
                release();
            }
        } finally {
            if (!accepted) await this.#replicas.discardIngress(ingress);
            if (accepted || !adopted) await fsp.rm(tempPath, { force: true }).catch(() => {});
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Retention — displaced bytes stay recoverable for a window
    // ─────────────────────────────────────────────────────────────────────────
    //
    // Every path that overwrites or deletes bytes on a local file backend
    // (writeObject over an existing key, removeObject, remove()/deleteByUrl,
    // an `onConflict:'overwrite'` transfer) first asks the backend to retain
    // the current bytes under their sha256. The `retained` sub-db records
    // when and from where; `sweepRetained` drops entries older than the
    // window. Digest-addressed, so the same bytes displaced from ten keys are
    // kept once. Off unless Stored was given `retention: { days }`.

    get retention() { return this.#retention ? { ...this.#retention } : null; }

    get #retained() {
        if (!this.#retainedDb) this.#retainedDb = this.#index.openDB('retained');
        return this.#retainedDb;
    }

    async #retain(backendName, key, meta, reason = 'version') {
        if (!this.#retention || !meta) return null;
        const backend = this.#backends.get(backendName);
        if (!backend || backend.type !== 'local' || typeof backend.retain !== 'function') return null;
        const sha256 = meta.checksums?.sha256 ? String(meta.checksums.sha256).toLowerCase() : null;
        if (!sha256) return null;
        return this.#withRetainedLock(sha256, async () => {
            try {
                const kept = await backend.retain(key, sha256);
                if (!kept) return null;
                const now = Date.now();
                const prev = this.#retained.get(sha256) || null;
                const keys = [...new Set([...(prev?.keys || []), `${backendName}:${key}`])];
                const entry = {
                    sha256,
                    backend: prev?.backend || backendName,
                    size: kept.size ?? prev?.size ?? meta.size ?? null,
                    mimeType: meta.mimeType ?? prev?.mimeType ?? null,
                    id: meta.id ?? prev?.id ?? null,
                    keys,
                    backends: [...new Set([...(prev?.backends || this.#retainedBackendNames(prev)), backendName])],
                    versionKeys: [...new Set([...(prev?.versionKeys || []), ...(reason === 'version' ? [`${backendName}:${key}`] : [])])],
                    firstAt: prev?.firstAt ?? now,
                    lastAt: now,
                    trashVersion: 1,
                    legacyKeys: prev?.legacyKeys ?? (prev && !prev.trashVersion ? prev.keys : []),
                    legacyAt: prev?.legacyAt ?? prev?.lastAt ?? null,
                };
                this.#retained.putSync(sha256, entry);
                this.#scheduleSweep();
                if (reason === 'delete') {
                    // Publish the pending deletion while still holding the
                    // digest lock: discard must see this new reference even
                    // if the physical unlink has not happened yet.
                    const mtime = meta.locations?.find(loc => loc.backend === backendName && loc.key === key)?.mtime ?? null;
                    return { ...entry, trashItem: this.#trash.prepare(backendName, key, { retained: entry, mtime }) };
                }
                return entry;
            } catch (err) {
                debug(`retain ${backendName}:${key} failed: ${err.message}`);
                // A failed backup must never turn a recoverable delete/overwrite
                // into permanent data loss (for example when the disk is full).
                throw Object.assign(new Error(`retention failed for ${backendName}:${key}: ${err.message}`, { cause: err }), { code: 'RETAIN_FAILED' });
            }
        });
    }

    #withRetainedLock(sha256, fn) {
        const previous = this.#retentionTasks.get(sha256) || Promise.resolve();
        const task = previous.catch(() => {}).then(fn);
        this.#retentionTasks.set(sha256, task);
        void task.finally(() => {
            if (this.#retentionTasks.get(sha256) === task) this.#retentionTasks.delete(sha256);
        }).catch(() => {});
        return task;
    }

    #retainedBackendNames(entry) {
        return [...new Set([...(entry?.backends || []), ...(entry?.backend ? [entry.backend] : []),
            ...this.#backends.list().filter(name => entry?.keys?.some(key => key.startsWith(`${name}:`)))])];
    }

    // Called only for a recorded Trash deletion. Other locations and retained
    // overwrite versions keep their shared bytes. Never touch the original key.
    async discardTrashBytes(item, finish) {
        return this.#withRetainedLock(item.sha256, async () => {
            const entry = this.getRetained(item.sha256);
            if (!entry) { finish(); return; }
            const address = `${item.backend}:${item.key}`;
            const shared = this.#trash.hasReference(item.sha256, item.id, address);
            const keys = (entry.keys || []).filter(key => key !== address || shared || entry.versionKeys?.includes(key));
            const backends = this.#retainedBackendNames(entry);
            if (keys.length || this.#trash.hasReference(item.sha256, item.id)) {
                this.#retained.putSync(item.sha256, { ...entry, keys, backends });
                finish();
                return;
            }
            // Leave metadata intact on failure so the user can retry; drops
            // are idempotent if an earlier attempt removed some copies.
            for (const name of backends) {
                const backend = this.#backends.get(name);
                if (!backend?.dropRetained) throw new Error(`Recovery backend unavailable: ${name}`);
                await backend.dropRetained(item.sha256);
            }
            this.#retained.removeSync(item.sha256);
            finish();
        });
    }

    #scheduleSweep() {
        if (this.#sweepTimer || !this.#retention) return;
        this.#sweepTimer = setInterval(() => { this.sweepRetained().catch(() => {}); }, this.#retention.sweepEveryMs);
        this.#sweepTimer.unref?.();
    }

    /** Retained entries, newest displaced first: `[{ sha256, backend, size, mimeType, id, keys, firstAt, lastAt }]`. */
    listRetained({ backend = null, key = null, limit = 1000 } = {}) {
        if (!this.#retention) return [];
        const out = [];
        for (const { value } of this.#retained.getRange()) {
            if (!value?.sha256) continue;
            if (backend && value.backend !== backend && !value.keys?.some((k) => k.startsWith(`${backend}:`))) continue;
            if (key && !value.keys?.some((k) => k === key || k.endsWith(`:${key}`))) continue;
            out.push(value);
        }
        out.sort((a, b) => (b.lastAt ?? 0) - (a.lastAt ?? 0));
        return out.slice(0, limit);
    }

    getRetained(sha256) {
        if (!this.#retention) return null;
        return this.#retained.get(String(sha256).toLowerCase()) || null;
    }

    /** Readable stream of retained bytes, or null. */
    async retainedStream(sha256, preferredBackend = null) {
        const entry = this.getRetained(sha256);
        if (!entry) return null;
        // Equal contents can have retained copies on several backends. A
        // missing first backend must not hide another backend's recovery copy.
        const candidates = this.#backends.list().filter(name => name === entry.backend
            || entry.keys?.some(key => key.startsWith(`${name}:`)));
        if (preferredBackend && candidates.includes(preferredBackend)) candidates.unshift(preferredBackend);
        for (const name of new Set(candidates)) {
            const backend = this.#backends.get(name);
            if (typeof backend.retainedPath !== 'function') continue;
            const p = backend.retainedPath(entry.sha256);
            if (await fsp.stat(p).catch(() => null)) return createReadStream(p);
        }
        return null;
    }

    /**
     * Put retained bytes back at `backend:key` through the ordinary keyed
     * write (succession, change log, preconditions). `ifNoneMatch:'*'` refuses
     * an occupied key; pass `ifMatch` (digest) to replace a known current.
     */
    async restoreRetained(sha256, { backend, key, ifMatch = null, ifNoneMatch = null, origin = null, mtime = null } = {}) {
        const entry = this.getRetained(sha256);
        if (!entry) return { ok: false, reason: 'not-found', sha256 };
        const stream = await this.retainedStream(entry.sha256, backend);
        if (!stream) return { ok: false, reason: 'not-found', sha256, detail: 'retained bytes missing on disk' };
        const target = backend || entry.backend;
        const targetKey = key || entry.keys?.at(-1)?.slice(target.length + 1) || null;
        if (!targetKey) return { ok: false, reason: 'invalid-key', key };
        const res = await this.writeObject(target, targetKey, stream, {
            sha256: entry.sha256, mimeType: entry.mimeType || undefined,
            ...(ifMatch != null ? { ifMatch } : {}), ...(ifNoneMatch != null ? { ifNoneMatch } : {}),
            ...(origin ? { origin } : {}), ...(mtime != null ? { mtime } : {}),
        });
        return res.ok ? { ...res, key: targetKey, backend: target, restored: entry.sha256 } : res;
    }

    /** Drop entries (and their bytes) displaced longer than the window ago. Returns `{ swept, kept }`. */
    async sweepRetained({ olderThanMs = null, now = Date.now() } = {}) {
        if (!this.#retention) return { swept: 0, kept: 0 };
        await this.#trash.sweep(now);
        const window = olderThanMs ?? this.#retention.days * 86_400_000;
        let swept = 0;
        let kept = 0;
        for (const { key: sha } of [...this.#retained.getRange()]) {
            await this.#withRetainedLock(sha, async () => {
                const value = this.#retained.get(sha);
                if (!value?.sha256) return;
                if ((now - (value.lastAt ?? 0)) < window) { kept += 1; return; }
                for (const name of this.#retainedBackendNames(value)) {
                    const backend = this.#backends.get(name);
                    if (backend?.dropRetained) await backend.dropRetained(value.sha256);
                }
                this.#retained.removeSync(sha);
                swept += 1;
            });
        }
        if (swept) debug(`retention sweep: ${swept} dropped, ${kept} kept`);
        return { swept, kept };
    }

    async forgetRetained(sha256) {
        const entry = this.getRetained(sha256);
        if (!entry) return false;
        const backend = this.#backends.get(entry.backend);
        if (backend && typeof backend.dropRetained === 'function') await backend.dropRetained(entry.sha256).catch(() => {});
        this.#retained.removeSync(entry.sha256);
        return true;
    }

    listTrash(backend, options = {}) { return this.#trash.list(backend, options); }
    removeToTrash(backend, key, options = {}) { return this.#trash.remove(backend, key, options); }
    getTrashItem(backend, id) { return this.#trash.get(backend, id); }
    restoreTrash(backend, id, options = {}) { return this.#trash.restore(backend, id, options); }
    discardTrash(backend, id) { return this.#trash.discard(backend, id); }

    /** Delete a native remote folder and unlink only its indexed descendants.
     * Local folders retain the recoverable, whole-directory Trash operation.
     * The driver owns remote deletion policy (Drive uses its native Trash).
     */
    async removeDirectory(backendName, key, { origin = null } = {}) {
        const backend = this.#backends.get(backendName);
        if (!backend?.canDelete || backend.config.readOnly === true) throw new Error('Backend is read-only or unavailable');
        if (typeof backend.trashContainer === 'function') return this.trashDirectory(backendName, key, { origin });
        if (backend.transport !== 'gdrive') throw new Error('Backend does not support native folder deletion');
        const normalized = this.#normalizeKey(key, { nfc: true });
        if (!normalized || !this.#isSafeKey(normalized)) throw new Error('Invalid folder key');
        this.#replicas.assertIdleEndpoint(backendName, normalized, { directory: true });
        const keys = new Set();
        for (const [, meta] of this.#index.entries()) {
            for (const location of meta.locations || []) {
                if (location.backend === backendName && location.key.startsWith(`${normalized}/`)) keys.add(location.key);
            }
        }
        const release = this.#holdKeys([...keys].map(k => `${backendName}:${k}`));
        try {
            // A missing folder is an idempotent success; a failed remote write
            // must leave every local location intact for retry.
            await backend.deleteContainer(normalized);
            for (const key of keys) this.#processUnlink({ backend: backendName, key, ...(origin ? { origin } : {}) });
            await this.#replicas.abandonUnownedIngress(backendName, normalized, { directory: true });
            return { ok: true, key: normalized, type: 'directory' };
        } finally { release(); }
    }

    /** Move the whole directory into private trash in one filesystem rename.
     * This preserves unindexed/hidden files, empty folders and timestamps too.
     * No recursive rm is permitted when recoverable deletion is enabled.
     */
    async trashDirectory(backendName, key, { origin = null } = {}) {
        const backend = this.#backends.get(backendName);
        if (!backend?.canDelete || typeof backend.trashContainer !== 'function') throw new Error('Backend does not support recoverable folder deletion');
        const normalized = this.#normalizeKey(key, { nfc: true });
        if (!normalized || !this.#isSafeKey(normalized)) throw new Error('Invalid trash folder key');
        this.#replicas.assertIdleEndpoint(backendName, normalized, { directory: true });
        if (!this.#retention) throw new Error('Enable backend retention before moving folders to Trash');
        const keys = [];
        for (const [, meta] of this.#index.entries()) {
            for (const location of meta.locations || []) {
                if (location.backend === backendName && location.key.startsWith(`${normalized}/`)) keys.push(location.key);
            }
        }
        const item = this.#trash.prepare(backendName, normalized, { directory: true });
        const release = this.#holdKeys(keys.map(k => `${backendName}:${k}`));
        try {
            await backend.trashContainer(normalized, item.id);
            this.#trash.finish(item);
            this.#scheduleSweep();
            for (const key of keys) this.#processUnlink({ backend: backendName, key, ...(origin ? { origin } : {}) });
            await this.#replicas.abandonUnownedIngress(backendName, normalized, { directory: true });
            return { ok: true, id: item.id, key: normalized, type: 'directory' };
        } finally { release(); }
    }

    /**
     * Delete the bytes at `backend:key` (precondition-checked like
     * writeObject) and process it as the genuine unlink it is: consumers get
     * `object:unlink`, the change log gets a `delete`.
     */
    async removeObject(backendName, key, options = {}) {
        const backend = this.#backends.get(backendName);
        if (!backend) return { ok: false, reason: 'unknown-backend', backend: backendName };
        if (!backend.canDelete) return { ok: false, reason: 'read-only-backend', backend: backendName };
        const destKey = this.#normalizeKey(key, { nfc: true });
        if (!destKey || !this.#isSafeKey(destKey)) return { ok: false, reason: 'invalid-key', key };
        this.#replicas.assertIdleEndpoint(backendName, destKey, { except: String(options.origin || '').startsWith('replica:') ? options.origin.slice(8) : null });

        const pathKey = `${backendName}:${destKey}`;
        const current = this.#index.get(pathKey);
        const currentLoc = current?.locations?.find(l => l.backend === backendName && l.key === destKey) || null;
        if (!current) return { ok: false, reason: 'not-found', key: destKey };
        const failed = this.#checkPrecondition(current, currentLoc, options);
        if (failed) return failed;

        const release = this.#holdKeys([pathKey]);
        try {
            // false = bytes already gone; the location still goes. A remote
            // driver re-evaluates the precondition at the other end (412 →
            // typed error, nothing is unlinked here).
            const retained = await this.#retain(backendName, destKey, current, options.trashItem ? 'version' : 'delete');
            const trashed = options.trashItem || retained?.trashItem || this.#remoteTrashItem(backend, destKey, current, currentLoc);
            if (trashed && typeof backend.trashFile === 'function') {
                this.#trash.quarantine(trashed);
                const moved = await backend.trashFile(destKey, trashed.id);
                const raced = moved.checksums.sha256 !== current.checksums?.sha256;
                // An entry in a remote's own trash is indexed from what it
                // records when it is put back, so it records the bytes the
                // backend took, or none when the backend cannot name them.
                if (raced && backend.type === 'remote') trashed.sha256 = moved.checksums.sha256 ?? null;
                this.#trash.finish(trashed);
                if (raced) {
                    // Another writer won the race. What was captured is
                    // recoverable: a file even while that process still has
                    // it open, an object from the backend's own trash.
                    await this.#trash.restore(backendName, trashed.id).catch(() => {});
                    return { ok: false, reason: 'source-changed', trashId: trashed.id };
                }
            } else await backend.delete(destKey, { ifMatch: options.ifMatch, origin: options.origin });
            this.#trash.finish(trashed);
            if (!options[MOVE_SOURCE]) this.#processUnlink({ backend: backendName, key: destKey, ...(options.origin ? { origin: options.origin } : {}) });
            await this.#replicas.abandonUnownedIngress(backendName, destKey);
            debug(`REMOVE ${pathKey}`);
            return { ok: true, id: current.id, sha256: current.checksums?.sha256 ?? null, seq: this.#index.head() };
        } finally {
            release();
        }
    }

    /**
     * Take a blob out of a content store during maintenance: `unreferenced`
     * (no document names it) or `damaged` (its bytes no longer match its
     * name). An unreferenced blob is deleted: the index is the authority on
     * what the store holds. A damaged one is deleted too, unless `keep` is
     * set and there is a retention window: its bytes then stay in the
     * backend's trash until the window ends.
     * Consumers get `object:unlink` with origin `maintenance:<reason>` when
     * the blob was indexed.
     */
    discardBlob(backendName, key, { reason, keep = false } = {}) {
        if (!['unreferenced', 'damaged'].includes(reason)) throw new TypeError("discardBlob: reason must be 'unreferenced' or 'damaged'");
        return this.withStorageMutation(async () => {
            const backend = this.#backends.get(backendName);
            if (!backend?.contentAddressed) return { ok: false, reason: 'not-a-content-store', backend: backendName };
            const held = await backend.contentFile(key);
            if (!held) return { ok: false, reason: 'not-found', key };
            const item = keep && reason === 'damaged' ? await this.#trash.capture(backendName, key, held) : null;
            try {
                if (this.#index.get(`${backendName}:${key}`)) {
                    const removed = await this.removeObject(backendName, key, { origin: `maintenance:${reason}`, trashItem: item });
                    if (!removed.ok) throw Object.assign(new Error(removed.reason), { code: removed.reason });
                } else {
                    await backend.delete(key);
                    this.#trash.finish(item);
                }
            } catch (error) {
                if (item) await this.#trash.release(item);
                // A transfer is reading or writing this blob right now.
                return { ok: false, reason: error.code === 'OPERATION_PENDING' ? 'busy' : error.code || error.message, key };
            }
            if (item) this.#scheduleSweep();
            return { ok: true, key, size: held.size, trashId: item?.id ?? null };
        }, 'discardBlob');
    }

    /** The trash entry for an object about to be removed from a remote that
     * keeps its own trash (`recoverable`): the backend holds the bytes, the
     * entry records what they were and where they came from. Null without a
     * retention window or a known checksum, and the removal is then final. */
    #remoteTrashItem(backend, key, current, currentLoc) {
        if (backend.type !== 'remote' || backend.recoverable !== true || typeof backend.trashFile !== 'function') return null;
        const sha256 = current?.checksums?.sha256 ? String(current.checksums.sha256).toLowerCase() : null;
        if (!sha256) return null;
        return this.#trash.prepare(backend.name, key, {
            retained: { sha256, size: currentLoc?.size ?? current.size ?? null, mimeType: current.mimeType ?? null },
            mtime: currentLoc?.mtime ?? null,
        });
    }

    /** Index the file at `backend:key` as it is now. A remote that reports
     * the SHA-256 of its files is believed; `known` is the SHA-256 when the
     * caller put those exact bytes there itself (a restore from a remote's
     * own trash); otherwise the bytes are read. A local file is always read. */
    async refreshObject(backendName, key, origin = null, known = null) {
        const backend = this.#backends.get(backendName);
        const before = await backend.stat(key);
        if (!before) return null;
        if (backend.type === 'remote') {
            const vouched = before.checksums?.sha256 || known;
            const input = vouched ? null : await backend.get(key, { stream: true });
            const checksums = vouched ? { sha256: vouched } : await checksumStream(Buffer.isBuffer(input) ? Readable.from([input]) : input);
            this.#handleFileEvent('file:add', { ...before, backend: backendName, key, checksums, origin }, { force: true });
            return this.#index.get(`${backendName}:${key}`);
        }
        const input = await backend.get(key, { stream: true });
        const checksums = await checksumStream(Buffer.isBuffer(input) ? Readable.from([input]) : input);
        const after = await backend.stat(key);
        if (!after || ['size', 'modified', 'ino', 'dev'].some(k => before[k] !== after[k])) throw new Error('File changed during refresh');
        this.#handleFileEvent('file:add', { backend: backendName, key, checksums, ...after, origin,
            path: backend.resolveKeyPath?.(key), mimeType: await detectMimeType(backend.resolveKeyPath(key)) }, { force: true });
        return this.#index.get(`${backendName}:${key}`);
    }

    /**
     * Rename `backend:from` to `backend:to` on the same backend: one
     * `rename(2)` where the driver supports it, identity and inode intact,
     * `object:move` for consumers, a single `rename` change-log entry.
     * Refuses an occupied destination (`target-exists`).
     */
    async renameObject(backendName, from, to, options = {}) {
        const backend = this.#backends.get(backendName);
        if (!backend) return { ok: false, reason: 'unknown-backend', backend: backendName };
        const fromKey = this.#normalizeKey(from, { nfc: true });
        const toKey = this.#normalizeKey(to, { nfc: true });
        if (!fromKey || !this.#isSafeKey(fromKey)) return { ok: false, reason: 'invalid-key', key: from };
        if (!toKey || !this.#isSafeKey(toKey)) return { ok: false, reason: 'invalid-key', key: to };
        if (fromKey === toKey) return { ok: false, reason: 'same-key', key: fromKey };
        const except = String(options.origin || '').startsWith('replica:') ? options.origin.slice(8) : null;
        this.#replicas.assertIdleEndpoint(backendName, fromKey, { except });
        this.#replicas.assertIdleEndpoint(backendName, toKey, { except });

        const current = this.#index.get(`${backendName}:${fromKey}`);
        const currentLoc = current?.locations?.find(l => l.backend === backendName && l.key === fromKey) || null;
        if (!current) return { ok: false, reason: 'not-found', key: fromKey };
        const failed = this.#checkPrecondition(current, currentLoc, options);
        if (failed) return failed;
        if (this.#index.get(`${backendName}:${toKey}`)) return { ok: false, reason: 'target-exists', key: toKey };
        const done = (state, row = null) => ({ ok: true, id: current.id, sha256: current.checksums?.sha256 ?? null,
            from: fromKey, to: toKey, state, seq: this.#index.head(), ...(row ? { row } : {}) });
        // A remote that renames on the service checks the source and the
        // destination itself: one call, and its row is the object's new state.
        if (backend.type === 'remote' && typeof backend.rename === 'function') {
            const release = this.#holdKeys([`${backendName}:${fromKey}`, `${backendName}:${toKey}`]);
            try {
                const renamed = await this.#tryRemoteRename(backend, currentLoc, toKey, options);
                if (!renamed.ok) return renamed;
                const result = await this.#index.transaction(() =>
                    this.#finalizeMove(current.id, currentLoc, renamed.location, { removeSourceBytes: false, origin: options.origin }));
                return result.ok ? done(result.state, renamed.result) : result;
            } finally { release(); }
        }
        if (await backend.stat(toKey).catch(() => null)) return { ok: false, reason: 'target-exists', key: toKey };

        const move = this.#streamsRemote(backendName) ? this.#moveUnqueued : this.move;
        const result = await move(`${backendName}:${fromKey}`, {
            to: backendName,
            key: toKey,
            from: `stored://${backendName}/${fromKey}`,
            onConflict: 'error',
            origin: options.origin,
            ifMatch: options.ifMatch,
        });
        return result.ok ? done(result.state) : result;
    }

    /** One filesystem rename, then an atomic re-key of indexed locations.
     * The durable operation receipt makes a lost HTTP response safe to retry.
     * No object streams, checksums or per-file filesystem moves are needed.
     */
    async renameDirectory(backendName, from, to, { operationId, origin = null } = {}) {
        const backend = this.#backends.get(backendName);
        if (!backend) return { ok: false, reason: 'unknown-backend' };
        if (!backend.canWrite) return { ok: false, reason: 'read-only-target' };
        const remote = typeof backend.renameDirectory === 'function';
        if (!remote && (!backend.root || typeof backend.resolveKeyPath !== 'function')) return { ok: false, reason: 'unsupported-backend' };
        const fromKey = this.#normalizeKey(from, { nfc: true });
        const toKey = this.#normalizeKey(to, { nfc: true });
        if (!fromKey || !toKey || !this.#isSafeKey(fromKey) || !this.#isSafeKey(toKey)
            || backend.isIgnored?.(fromKey) || backend.isIgnored?.(toKey)
            || fromKey === toKey || toKey.startsWith(`${fromKey}/`) || fromKey.startsWith(`${toKey}/`)
            || typeof operationId !== 'string' || !operationId || operationId.length > 128) {
            return { ok: false, reason: 'invalid-key' };
        }
        const receiptKey = `${backendName}:${operationId}`;
        this.#replicas.assertIdleEndpoint(backendName, fromKey, { directory: true });
        this.#replicas.assertIdleEndpoint(backendName, toKey, { directory: true });
        if (remote) return this.#renameRemoteDirectory(backend, fromKey, toKey, { operationId, origin });
        const prior = this.#directoryMoveTasks.get(backendName) || Promise.resolve();
        const task = prior.catch(() => {}).then(async () => {
            const db = this.#directoryMovesDb ||= this.#index.openDB('directory-moves');
            let receipt = db.get(receiptKey);
            if (receipt && (receipt.from !== fromKey || receipt.to !== toKey)) return { ok: false, reason: 'invalid-key' };
            const result = () => ({ ok: true, directory: true, from: fromKey, to: toKey, state: 'complete', seq: this.#index.head() });
            if (receipt?.done) return result();
            const source = backend.resolveKeyPath(fromKey);
            const target = backend.resolveKeyPath(toKey);
            const root = await fsp.realpath(backend.root);
            const contained = (p) => { const rel = path.relative(root, p); return rel === '' || (!rel.startsWith('..') && !path.isAbsolute(rel)); };
            const stat = async (p) => { try { return await fsp.lstat(p); } catch (e) { if (e.code === 'ENOENT') return null; throw e; } };
            const sourceStat = await stat(source);
            if (!receipt) {
                if (!sourceStat) return { ok: false, reason: 'not-found' };
                if (!sourceStat.isDirectory() || !contained(await fsp.realpath(source))) return { ok: false, reason: 'invalid-key' };
                if (await stat(target)) return { ok: false, reason: 'target-exists' };
                const rows = this.#index.locationsByBackend(backendName, { prefix: `${fromKey}/`, limit: Number.MAX_SAFE_INTEGER }).objects;
                if (rows.some(row => backend.isIgnored?.(`${toKey}/${row.key.slice(fromKey.length + 1)}`))) return { ok: false, reason: 'invalid-key' };
                receipt = { from: fromKey, to: toKey, dev: sourceStat.dev, ino: sourceStat.ino, keys: rows.map(row => row.key) };
                db.putSync(receiptKey, receipt);
            }
            const movedKey = (key) => `${toKey}/${key.slice(fromKey.length + 1)}`;
            const release = this.#holdKeys(receipt.keys.flatMap(key => [`${backendName}:${key}`, `${backendName}:${movedKey(key)}`]));
            try {
                if (sourceStat?.dev === receipt.dev && sourceStat.ino === receipt.ino) {
                    if (!contained(await fsp.realpath(source))) return { ok: false, reason: 'invalid-key' };
                    if (await stat(target)) return { ok: false, reason: 'target-exists' };
                    // Check existing parents before mkdir: a symlink must not create
                    // directories outside this backend, even if the rename fails.
                    let parent = path.dirname(target);
                    while (!await stat(parent)) parent = path.dirname(parent);
                    if (!contained(await fsp.realpath(parent))) return { ok: false, reason: 'invalid-key' };
                    await fsp.mkdir(path.dirname(target), { recursive: true });
                    if (!contained(await fsp.realpath(path.dirname(target)))) return { ok: false, reason: 'invalid-key' };
                    await fsp.rename(source, target); // EXDEV is an error, never a copy fallback.
                } else {
                    // A recreated source may now have different indexed data.
                    // Leave both trees intact instead of re-keying that data.
                    if (sourceStat) return { ok: false, reason: 'target-exists' };
                    const targetStat = await stat(target);
                    if (targetStat?.dev !== receipt.dev || targetStat.ino !== receipt.ino) return { ok: false, reason: 'target-exists' };
                }
                const events = [];
                this.#index.transaction(() => {
                    for (const key of receipt.keys) {
                        const current = this.#index.get(`${backendName}:${key}`);
                        const old = current?.locations?.find(l => l.backend === backendName && l.key === key);
                        if (!old) continue;
                        const nextKey = movedKey(key);
                        const location = this.#buildLocation(backendName, nextKey, old.synced, { ...old, key: nextKey });
                        const saved = this.#index.put(current.id, {
                            ...current,
                            locations: current.locations.map(l => l === old ? location : l),
                        }, { origin, rename: { backend: backendName, from: key, to: nextKey } });
                        events.push({ id: current.id, checksums: saved.checksums,
                            from: this.#endpoint(old), to: this.#endpoint(location),
                            location: this.#describeLocation(location),
                            locations: saved.locations.map(l => this.#describeLocation(l)), origin });
                    }
                    db.putSync(receiptKey, { from: fromKey, to: toKey, done: true });
                    this.#replicas.moveIngress(backendName, fromKey, backendName, toKey, { directory: true });
                });
                for (const event of events) this.#emitObject('move', event);
                return result();
            } finally { release(); }
        });
        this.#directoryMoveTasks.set(backendName, task);
        try { return await task; }
        finally { if (this.#directoryMoveTasks.get(backendName) === task) this.#directoryMoveTasks.delete(backendName); }
    }

    // A backend that renames a directory itself (the canvas driver: one hub
    // request). The index follows with one re-key of the locations under it.
    async #renameRemoteDirectory(backend, fromKey, toKey, { operationId, origin }) {
        const name = backend.name;
        const prefix = `${fromKey}/`;
        const rows = this.#index.locationsByBackend(name, { prefix, limit: Number.MAX_SAFE_INTEGER }).objects;
        const movedKey = (key) => `${toKey}/${key.slice(prefix.length)}`;
        const release = this.#holdKeys(rows.flatMap(row => [`${name}:${row.key}`, `${name}:${movedKey(row.key)}`]));
        try {
            const moved = await backend.renameDirectory(fromKey, toKey, { operationId, origin });
            const events = [];
            this.#index.transaction(() => {
                for (const { key } of rows) {
                    const current = this.#index.get(`${name}:${key}`);
                    const old = current?.locations?.find(l => l.backend === name && l.key === key);
                    if (!old) continue;
                    const nextKey = movedKey(key);
                    const location = this.#buildLocation(name, nextKey, old.synced, { ...old, key: nextKey });
                    const saved = this.#index.put(current.id, {
                        ...current,
                        locations: current.locations.map(l => l === old ? location : l),
                    }, { origin, rename: { backend: name, from: key, to: nextKey } });
                    events.push({ id: current.id, checksums: saved.checksums,
                        from: this.#endpoint(old), to: this.#endpoint(location),
                        location: this.#describeLocation(location),
                        locations: saved.locations.map(l => this.#describeLocation(l)), origin });
                }
            });
            for (const event of events) this.#emitObject('move', event);
            return { ok: true, directory: true, from: fromKey, to: toKey, state: 'complete', seq: moved.seq ?? null, count: events.length };
        } finally { release(); }
    }

    // `If-Match` / `If-None-Match` semantics over the index. Returns the typed
    // failure (with what is actually there) or null when the write may go on.
    #checkPrecondition(current, currentLoc, { ifMatch = null, ifNoneMatch = null } = {}) {
        const strip = (v) => String(v).trim().replace(/^W\//, '').replace(/^"|"$/g, '').toLowerCase();
        const describe = () => ({
            ok: false,
            reason: 'precondition-failed',
            code: 'PRECONDITION_FAILED',
            current: current ? {
                id: current.id,
                sha256: current.checksums?.sha256 ?? null,
                size: currentLoc?.size ?? current.size ?? null,
                mtime: currentLoc?.mtime ?? null,
            } : null,
        });
        if (ifNoneMatch != null && String(ifNoneMatch).trim() === '*' && current) return describe();
        if (ifMatch != null) {
            if (!current) return describe();
            const want = strip(ifMatch);
            const have = String(current.checksums?.sha256 || '').toLowerCase();
            if (want !== '*' && want !== have && want !== String(current.id).toLowerCase()) return describe();
        }
        return null;
    }

    // Collapse duplicate slashes, trim edge slashes; optionally NFC-normalize
    // (the canonical spelling for keys that arrive over the wire from other
    // platforms — macOS reports NFD).
    #normalizeKey(key, { nfc = false } = {}) {
        let out = String(key ?? '').replace(/\/{2,}/g, '/').replace(/^\/+|\/+$/g, '');
        if (nfc) out = out.normalize('NFC');
        return out;
    }

    // A key must stay inside the backend root: no empty, '.' or '..' segments,
    // no NUL, no absolute/backslash-absolute forms.
    #isSafeKey(key) {
        if (typeof key !== 'string' || !key.length || key.includes('\0')) return false;
        if (path.isAbsolute(key) || /^[a-zA-Z]:[\\/]/.test(key)) return false;
        return key.split('/').every(seg => seg.length > 0 && seg !== '.' && seg !== '..');
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Copy / move — location mutations that preserve content identity
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Copy the bytes behind `idOrKey` onto one or more other backends. Content
     * identity is unchanged: the same index entry simply gains locations.
     *
     * Bytes are streamed through a hashing pass and the result is checked
     * against the indexed id before anything is committed — the stream is being
     * paid for regardless, and it catches a source that rotted or was rewritten
     * behind our back (returns `checksum-mismatch` rather than silently
     * propagating the wrong bytes under the old id).
     *
     * @param {string} idOrKey Content id or `{backend}:{key}`
     * @param {object} options
     * @param {string|string[]} options.to Target backend name(s)
     * @param {string} [options.key] Key on the targets (defaults to the source key)
     * @param {string} [options.from] Source backend name or `stored://` URL
     * @param {'error'|'rename'|'overwrite'} [options.onConflict='error'] What to do
     *   when other content already occupies the destination key: refuse (default),
     *   pick the next free `name-1.ext`, or replace it.
     * @returns {Promise<{ ok:true, id, added:string[], locations } | { ok:false, reason:string }>}
     */
    /**
     * Network time stays out of the mutation executor, so transfers to and
     * from a hub run side by side. An upload to a streaming remote touches no
     * local bytes and records its result in one index transaction, so it runs
     * unqueued. A download is staged to a temp file first; only the commit
     * onto the local target is queued.
     */
    async #routeCopy(method, idOrKey, options) {
        const names = (Array.isArray(options.to) ? options.to : [options.to]).filter(Boolean).map(String);
        const targets = names.map((name) => this.#backends.get(name));
        if (names.length === 1 && this.#streamsRemote(names[0])) {
            return method(idOrKey, options);
        }
        const staged = this.#closing ? null : await this.#stageRemoteSource(idOrKey, options, targets);
        if (!staged) return this.withStorageMutation(() => method(idOrKey, options), 'copy');
        try {
            return await this.withStorageMutation(() => method(idOrKey, { ...options, [STAGED]: staged }), 'copy');
        } finally {
            await fsp.rm(staged.path, { force: true }).catch(() => {});
        }
    }

    // A remote that takes writes directly (the canvas driver): it holds no
    // local bytes, so its requests need no place in the mutation queue.
    #streamsRemote(backendName) {
        const backend = this.#backends.get(String(backendName));
        return backend?.type === 'remote' && typeof backend.putStream === 'function';
    }

    // Download a remote source next to its first local target. Null when the
    // source is not remote or cannot be read; the queued copy then reports it.
    async #stageRemoteSource(idOrKey, options, targets) {
        const meta = this.#index.get(idOrKey);
        const location = meta ? this.#resolveSourceLocation(meta, options.from) : null;
        const backend = location ? this.#backends.get(location.backend) : null;
        if (backend?.type !== 'remote') return null;
        const firstLocal = targets.find((t) => t?.type === 'local');
        const tempDir = firstLocal ? firstLocal.tempDir : path.join(this.#paths.cache, '.tmp');
        const tempPath = path.join(tempDir, `${Date.now()}-${crypto.randomUUID()}`);
        try {
            const source = await backend.get(location.key, { stream: true });
            if (!source) return null;
            await fsp.mkdir(tempDir, { recursive: true });
            const { checksums, size } = await this.#hashToFile(source, tempPath);
            return { path: tempPath, checksums, size, backend: location.backend, key: location.key };
        } catch (err) {
            debug(`Staging ${location.backend}:${location.key} failed: ${err.message}`);
            await fsp.rm(tempPath, { force: true }).catch(() => {});
            return null;
        }
    }

    async copy(idOrKey, options = {}) {
        const plan = await this.#planTransfer(idOrKey, options);
        if (!plan.ok) return plan;

        const { meta, sourceLocation, targets, destKey } = plan;
        if (!targets.length) {
            return { ok: true, id: meta.id, added: [], unchanged: true, locations: await this.locations(meta.id) };
        }

        const release = this.#holdKeys(targets.map(t => `${t.name}:${t.key || destKey}`));
        try {
            const transferred = await this.#streamToTargets(meta, sourceLocation, targets, destKey, this.#transferOptions(options), options[STAGED]);
            if (!transferred.ok) return transferred;
            // A conflict-inbox upload placed nothing at the key: no location.
            if (transferred.conflict && !transferred.locations.length) {
                return { ok: true, id: meta.id, added: [], conflict: transferred.conflict, locations: await this.locations(meta.id) };
            }

            // Displace-then-record in one transaction: the change log must
            // never show the new owner of a key before the old one let go.
            const { saved, previous } = this.#index.transaction(() => {
                const previous = this.#displaceTargets(targets, destKey, meta.id, options);
                const current = this.#index.get(meta.id) || meta;
                const saved = this.#index.put(meta.id, { ...current, locations: this.#mergeLocations(current, transferred.locations) }, { origin: options.origin });
                if (transferred.remoteTargets.length) this.#syncQueue.enqueue({ id: meta.id, cacheRoot: this.#cache.root, cacheKey: meta.id, targets: transferred.remoteTargets });
                return { saved, previous };
            });

            for (const loc of transferred.locations) {
                this.#emitLocationEvent('location:add', saved, loc, previous ? { previous } : {});
            }
            debug(`COPY ${meta.id.slice(0, 19)}... → ${targets.map(t => t.name).join(', ')}/${destKey}`);
            return {
                ok: true,
                id: meta.id,
                added: transferred.locations.map(l => `stored://${l.backend}/${l.key}`),
                locations: saved.locations.map(l => this.#describeLocation(l)),
                ...(transferred.result ? { remote: transferred.result } : {}),
                ...(transferred.conflict ? { conflict: transferred.conflict } : {}),
            };
        } finally {
            release();
        }
    }

    /**
     * Move the bytes behind `idOrKey` to another backend: a copy followed by
     * removal of the source location.
     *
     * Ordering is load-bearing — the source is never dropped until the
     * destination is durable. For a `type:'remote'` target that means waiting
     * for the SyncQueue, so the call returns `state:'pending'` and completes on
     * the `synced` event; a failed sync leaves the object as a copy rather than
     * losing it. Within one filesystem the whole transfer collapses to a single
     * `rename(2)` (no bytes cross userspace, no re-hash — the inode is the
     * proof of identity).
     *
     * Emits `object:move` on completion — consumers must patch `locations[]` in
     * place, NOT unlink + re-add, or the document loses its identity.
     *
     * @returns {Promise<{ ok:true, id, state:'complete'|'pending', from, to, locations } | { ok:false, reason:string }>}
     */
    async move(idOrKey, options = {}) {
        const plan = await this.#planTransfer(idOrKey, options);
        if (!plan.ok) return plan;

        const { meta, sourceLocation, sourceBackend, targets, destKey } = plan;
        const except = String(options.origin || '').startsWith('replica:') ? options.origin.slice(8) : null;
        this.#replicas.assertIdleEndpoint(sourceLocation.backend, sourceLocation.key, { except });
        for (const target of targets) this.#replicas.assertIdleEndpoint(target.name, target.key || destKey, { except });
        if (!targets.length) {
            return { ok: true, id: meta.id, state: 'complete', unchanged: true, locations: await this.locations(meta.id) };
        }
        // Fan-out is `copy`'s job; a move has exactly one destination, otherwise
        // "which one may the source be dropped for?" has no answer.
        if (targets.length > 1) return { ok: false, reason: 'move-single-target' };
        if (!sourceBackend.canDelete) return { ok: false, reason: 'source-not-removable', backend: sourceLocation.backend };

        const target = targets[0];
        // Conflict resolution may have renamed this target's key (see
        // #planTransfer) — everything below addresses the resolved one.
        const targetKey = target.key || destKey;
        const release = this.#holdKeys([
            `${sourceLocation.backend}:${sourceLocation.key}`,
            `${target.name}:${targetKey}`,
        ]);
        try {
            // Fast path — same filesystem, both file backends.
            const renamed = await this.#tryRename(sourceBackend, sourceLocation.key, target.backend, targetKey);
            if (renamed) {
                // The source's folder may be empty now (a hub delete moves the
                // last file of a folder to trash) — drop the shell like delete() does.
                if (typeof sourceBackend.pruneEmptyParents === 'function') await sourceBackend.pruneEmptyParents(sourceLocation.key).catch(() => {});
                const location = this.#buildLocation(target.name, targetKey, true, {
                    size: renamed.size, mtime: renamed.modified, dev: renamed.dev, ino: renamed.ino,
                });
                debug(`MOVE (rename) ${sourceLocation.backend}:${sourceLocation.key} → ${target.name}:${targetKey}`);
                return this.#index.transaction(() => {
                    const previous = this.#displaceTargets(targets, destKey, meta.id, options);
                    return this.#finalizeMove(meta.id, sourceLocation, location, { removeSourceBytes: false, origin: options.origin, previous });
                });
            }

            // Same remote backend, new key: the driver renames server-side
            // (one request, no bytes through here, identity intact).
            if (sourceLocation.backend === target.name && sourceBackend.type === 'remote' && typeof sourceBackend.rename === 'function') {
                const renamedRemote = await this.#tryRemoteRename(sourceBackend, sourceLocation, targetKey, options);
                if (!renamedRemote.ok) return renamedRemote;
                debug(`MOVE (remote rename) ${sourceLocation.backend}:${sourceLocation.key} → ${target.name}:${targetKey}`);
                return this.#index.transaction(() => {
                    const previous = this.#displaceTargets(targets, destKey, meta.id, options);
                    return this.#finalizeMove(meta.id, sourceLocation, renamedRemote.location, { removeSourceBytes: false, origin: options.origin, previous });
                });
            }

            const transferred = await this.#streamToTargets(meta, sourceLocation, targets, destKey, this.#transferOptions(options));
            if (!transferred.ok) return transferred;
            const location = transferred.locations[0];

            // Add-first: the destination location is recorded before the source
            // is touched, so a crash here leaves a copy — never an orphan.
            const { saved, previous } = this.#index.transaction(() => {
                const previous = this.#displaceTargets(targets, destKey, meta.id, options);
                const current = this.#index.get(meta.id) || meta;
                const saved = this.#index.put(meta.id, { ...current, locations: this.#mergeLocations(current, transferred.locations) }, { origin: options.origin });
                if (transferred.remoteTargets.length) {
                    const pending = this.#pendingMoves.get(meta.id) || [];
                    pending.push({ sourceLocation, target: target.name, destKey: targetKey });
                    this.#pendingMoves.putSync(meta.id, pending);
                    this.#syncQueue.enqueue({ id: meta.id, cacheRoot: this.#cache.root, cacheKey: meta.id, targets: transferred.remoteTargets });
                }
                return { saved, previous };
            });
            this.#emitLocationEvent('location:add', saved, location, previous ? { previous } : {});

            if (transferred.remoteTargets.length) {
                debug(`MOVE (pending sync) ${sourceLocation.backend}:${sourceLocation.key} → ${target.name}:${targetKey}`);
                return {
                    ok: true,
                    id: meta.id,
                    state: 'pending',
                    from: this.#endpoint(sourceLocation),
                    to: this.#endpoint(location),
                    locations: saved.locations.map(l => this.#describeLocation(l)),
                };
            }

            debug(`MOVE ${sourceLocation.backend}:${sourceLocation.key} → ${target.name}:${targetKey}`);
            return this.#finalizeMove(meta.id, sourceLocation, location, { removeSourceBytes: true, origin: options.origin });
        } finally {
            release();
        }
    }

    /**
     * Where does the content behind `idOrKey` actually live? Returns the
     * canonical, resolvable `stored://<backend>/<key>` URLs plus per-location
     * metadata. Single source of truth for the URL grammar — consumers map
     * these straight into synapsd documents and read them back via getByUrl.
     */
    async locations(idOrKey) {
        const meta = this.#index.get(idOrKey);
        return (meta?.locations || []).map(l => this.#describeLocation(l));
    }

    #describeLocation(l) {
        const backend = this.#backends.get(l.backend);
        // Live backend first (a mount may have been re-detected since indexing),
        // falling back to the snapshot on the location for offline backends.
        const remote = backend ? backend.remote : (l.source?.remote === true);
        return {
            url: `stored://${l.backend}/${l.key}`,
            nativeUrl: backend ? backend.nativeUrl(l.key) : null,
            backend: l.backend,
            key: l.key,
            driver: l.driver,
            synced: l.synced,
            size: l.size,
            remote,
            transport: backend ? backend.transport : (l.source?.transport ?? null),
            source: l.source,
        };
    }

    // Iterate all indexed metadata entries.
    async *list() {
        for (const [, meta] of this.#index.entries()) yield meta;
    }

    // Iterate a single backend's native listing (raw keys, not index entries).
    async *listBackend(name, options = {}) {
        const backend = this.#backends.get(name);
        if (backend) yield* backend.list(options);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Scan / Index
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Index existing objects from one backend (or all). `options` is forwarded
     * verbatim to each backend's `scan()` so each driver defines its own knobs.
     * File backends get a size+mtime skip predicate so unchanged files are not
     * re-hashed. Returns { ok:true, backend, count, files } | { ok:false, reason }.
     */
    async scan(backendName, options = {}) {
        const { onFile, isCancelled, ...backendOptions } = options;
        const checkCancelled = () => {
            if (isCancelled?.()) throw Object.assign(new Error('Scan cancelled'), { code: 'RESYNC_CANCELLED' });
        };
        const list = backendName
            ? [this.#backends.get(backendName)].filter(Boolean)
            : this.#backends.all();
        if (backendName && !list.length) return { ok: false, reason: 'unknown-backend' };

        const files = [];
        let complete = true;
        let errors = null;
        for (const backend of list) {
            checkCancelled();
            // Per-file ingest into the stored index — idempotent, guarded so the
            // streaming path (backend onFile) and the returned-rows path don't
            // double-process a key.
            const processed = new Set();
            const ingest = (file) => {
                if (processed.has(file.key)) return;
                processed.add(file.key);
                if (!file.checksums) return;
                const id = formatId(file.checksums, this.#config.primaryChecksum);
                const occupant = this.#index.get(`${file.backend}:${file.key}`);
                // Scans must report the same edit provenance as watcher/API
                // writes. Otherwise consumers see new content as a new file,
                // lose the document ID, and later mistake the old row for a
                // deletion. Keep the hint on both streamed and returned rows.
                const previous = occupant && occupant.id !== id ? occupant : null;
                if (previous) file.previous = { id: previous.id, checksums: previous.checksums };
                const existing = this.#index.get(id);
                const locations = existing?.locations || [];
                const match = locations.find(l => l.backend === file.backend && l.key === file.key);
                // Avoid LMDB/index/change-feed churn on warm scans. Still emit
                // the row to consumers: their document index may need repair.
                if (!previous && match && match.synced === true && match.size === file.size && match.mtime === file.modified
                    && (file.rev == null || match.rev === file.rev)
                    && (file.ino == null || (match.ino === file.ino && match.dev === file.dev))
                    && existing.size === file.size && existing.mimeType === file.mimeType) return;
                if (match) {
                    match.size = file.size;
                    match.mtime = file.modified;
                    if (file.rev != null) match.rev = file.rev;
                    if (file.ino != null) { match.ino = file.ino; match.dev = file.dev; }
                } else {
                    locations.push(this.#buildLocation(file.backend, file.key, true, {
                        size: file.size,
                        mtime: file.modified,
                        // Revision token of a remote object (an S3 ETag): the
                        // next scan reuses these checksums while it is unchanged.
                        ...(file.rev != null ? { rev: file.rev } : {}),
                        // Inode identity — enables rename matching (same
                        // (dev,ino) at a new path is a move, not delete+add).
                        ...(file.ino != null ? { ino: file.ino, dev: file.dev } : {}),
                    }));
                }
                this.#index.transaction(() => {
                    if (previous) {
                        const remaining = previous.locations.filter(l => !(l.backend === file.backend && l.key === file.key));
                        if (remaining.length) this.#index.put(previous.id, { ...previous, locations: remaining });
                        else this.#index.delete(previous.id);
                    }
                    this.#index.put(id, { checksums: file.checksums, size: file.size, mimeType: file.mimeType, locations });
                });
            };

            // Inode identity snapshot for rename matching: same (dev, ino) at a
            // NEW path with unchanged size+mtime is a move — reuse the indexed
            // checksums instead of rehashing, so a folder rename (thousands of
            // "moves") collapses into cheap URL rewrites.
            const inodeMap = await this.#buildInodeMap(backend.name);
            checkCancelled();

            const result = await backend.scan({
                knownChecksums: (k, st) =>
                    this.#knownIfUnchanged(backend.name, k, st) || this.#knownByInode(inodeMap, k, st),
                ...backendOptions,
                // Stream-through: index the file, then hand it to the caller so
                // consumers (workspace doc upserts) see results as the walk runs.
                onFile: async (file) => {
                    checkCancelled();
                    ingest(file);
                    if (typeof onFile === 'function') await onFile(file);
                    if (processed.size % 32 === 0) await yieldToIO();
                },
            });
            checkCancelled();
            // Snapshot shape { files, complete, errors } (file driver) or a bare
            // rows array (legacy/simple drivers — treated as a complete walk).
            // Backends whose scan() reports via events instead (non-array, no
            // files[]) are not content-addressable here.
            const snapshot = Array.isArray(result)
                ? { files: result, complete: true, errors: null }
                : (Array.isArray(result?.files) ? result : null);
            if (!snapshot || result?.ok === false) {
                complete = false;
                errors = { ...(errors || {}), [backend.name]: { root: 'scan returned no usable snapshot' } };
                continue;
            }

            if (snapshot.complete === false) complete = false;
            if (snapshot.errors) errors = { ...(errors || {}), [backend.name]: snapshot.errors };

            // Backends that ignore onFile still get their rows indexed here.
            let visited = 0;
            for (const file of snapshot.files) {
                if (++visited % 128 === 0) { await yieldToIO(); checkCancelled(); }
                ingest(file);
            }
            // Index change listeners may request cancellation synchronously on
            // the last ingested row, without another file callback or I/O turn.
            checkCancelled();

            // Removal only ever runs against a usable snapshot: a dead/absent
            // root (errors.root) means the backend is offline — nothing is
            // removed. Hash-failed rows are still rows, so their keys count as
            // present; unreadable subtrees carry their prior entries forward.
            if (snapshot.errors?.root) continue;
            const presentKeys = new Set(snapshot.files.map(file => file.key));
            const erroredPrefixes = (snapshot.errors?.dirs || []).map(d => d.prefix).filter(Boolean);
            if (snapshot.complete !== false) this.#removeMissingLocations(backend.name, presentKeys, erroredPrefixes);
            files.push(...snapshot.files);
        }
        return { ok: true, backend: backendName ?? null, count: files.length, files, complete, errors };
    }

    /**
     * Cheap structural walk of one backend (dirs + file count, no hashing).
     * Returns { ok, dirs, files } or { ok:false } when the backend does not
     * support it (only file backends do).
     */
    async shape(backendName) {
        const backend = this.#backends.get(backendName);
        if (!backend) return { ok: false, reason: 'unknown-backend' };
        if (typeof backend.shape !== 'function') return { ok: false, reason: 'unsupported' };
        const { dirs, files } = await backend.shape();
        return { ok: true, dirs, files };
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Lifecycle
    // ─────────────────────────────────────────────────────────────────────────

    stop() {
        if (!this.#stopPromise) { this.#closing = true; this.#mutations.close(); this.#stopPromise = this.#stop(); }
        return this.#stopPromise;
    }
    async #stop() {
        if (this.#sweepTimer) { clearInterval(this.#sweepTimer); this.#sweepTimer = null; }
        await this.#replicas.stop();
        await this.#mutations.drain();
        await this.#syncQueue.stop();
        await this.#backends.stopAll();
        // Flush held unlinks (watchers are stopped — no add can claim them now)
        // so the index reflects them before it closes.
        for (const [pendingKey, { data, timer }] of this.#pendingUnlinks) {
            clearTimeout(timer);
            this.#pendingUnlinks.delete(pendingKey);
            this.#processUnlink(data);
        }
        // No stream writers remain at shutdown. Verify reclaims content whose
        // staging keys were released without racing an ingress stream.
        await this.#cache.stop();
        this.#replicas.releaseExecutor();
        await this.#index.close();
        debug('Stopped');
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private — sync result handling
    // ─────────────────────────────────────────────────────────────────────────

    #handleSyncResult(id, results) {
        const meta = this.#index.get(id);
        if (!meta) return;

        for (const r of results) {
            if (!r.success) continue;
            const loc = meta.locations.find(l => l.backend === r.backend && l.key === r.key);
            if (loc) loc.synced = true;
        }

        this.#index.put(meta.id, meta);
        this.emit('synced', { id, results });
        // Source retirement is replayed by resumePendingMoves, under the same
        // executor lock, after the durable destination receipt commits.
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private — copy / move
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Validate a copy/move request before a single byte is read: content must
     * exist, the source must be readable and online, every target must exist, be
     * writable and be online. Targets that already hold `destKey` are dropped
     * (a copy onto an existing location is a no-op, not an error).
     */
    async #planTransfer(idOrKey, options = {}) {
        const meta = this.#index.get(idOrKey);
        if (!meta) return { ok: false, reason: 'not-found' };

        const onConflict = ['error', 'overwrite', 'rename'].includes(options.onConflict)
            ? options.onConflict
            : 'error';

        const toNames = (Array.isArray(options.to) ? options.to : [options.to]).filter(Boolean).map(String);
        if (!toNames.length) return { ok: false, reason: 'no-targets' };

        const sourceLocation = this.#resolveSourceLocation(meta, options.from);
        if (!sourceLocation) return { ok: false, reason: 'no-source' };
        const sourceBackend = this.#backends.get(sourceLocation.backend);
        const sourceLive = await this.#verifyBackendRoot(sourceBackend);
        if (!sourceLive.ok) {
            return { ok: false, reason: 'source-offline', backend: sourceLocation.backend, detail: sourceLive.reason };
        }

        // Normalize the destination key: a template that leaves an empty
        // segment ('Fotky//2019') writes a file the OS reports back under the
        // collapsed path, and the watcher would then index it a SECOND time as
        // a new location. The index must spell keys the way the filesystem does.
        const chosenKey = this.#normalizeKey(options.key || sourceLocation.key);
        if (!chosenKey) return { ok: false, reason: 'invalid-key' };
        const conflictKey = options.conflictKey ? this.#normalizeKey(options.conflictKey) : null;
        const targets = [];
        for (const name of toNames) {
            const backend = this.#backends.get(name);
            if (!backend) return { ok: false, reason: 'unknown-backend', backend: name };
            if (!backend.canWrite) return { ok: false, reason: 'read-only-target', backend: name };
            // A content store names every object by its checksum.
            const destKey = backend.capabilities.blobs || backend.contentAddressed ? this.#generateKey(meta.checksums) : chosenKey;
            if (name === sourceLocation.backend && destKey === sourceLocation.key) continue;
            // Already recorded there — but only skip if the bytes are REALLY
            // there. An index that outlived its file (deleted behind our back,
            // an unmounted share, a failed sync) must not turn a copy into a
            // silent no-op that reports success.
            const ours = (meta.locations || []).some(l => l.backend === name && l.key === destKey);
            // A streaming remote enforces If-Match / If-None-Match itself, so
            // the indexed view of the key stands in for a round trip.
            const preconditioned = backend.type === 'remote' && typeof backend.putStream === 'function'
                && (options.ifMatch != null || options.ifNoneMatch != null);
            const present = preconditioned
                ? (this.#index.get(`${name}:${destKey}`) ? { key: destKey } : null)
                : await backend.stat(destKey).catch(() => null);
            if (ours && present) continue;
            if (ours) debug(`Stale location ${name}:${destKey} (indexed, no bytes) — re-transferring`);

            const live = await this.#verifyBackendRoot(backend);
            if (!live.ok) return { ok: false, reason: 'target-offline', backend: name, detail: live.reason };

            // Somebody else's bytes are sitting on the destination key. Writing
            // over them is silent data loss, so it takes an explicit policy.
            let key = destKey;
            let overwrite = false;
            if (present && !ours && !backend.capabilities.blobs && !this.#isSameContent(name, destKey, meta.id)) {
                if (onConflict === 'error') return { ok: false, reason: 'target-exists', backend: name, key: destKey };
                if (onConflict === 'rename') {
                    // A caller-chosen conflict name (`… (conflict from laptop …).ext`)
                    // wins when free; otherwise the generic `name-1.ext` ladder.
                    const wanted = conflictKey && conflictKey !== destKey && !(await backend.stat(conflictKey).catch(() => null))
                        ? conflictKey : null;
                    key = wanted || await this.#freeKey(backend, destKey);
                    debug(`Conflict on ${name}:${destKey} — using ${key}`);
                }
                // 'overwrite' keeps destKey and lets the commit replace it; the
                // displaced content is reconciled after the bytes landed.
                if (onConflict === 'overwrite') overwrite = true;
            }
            targets.push({ name, backend, key, overwrite });
        }

        return { ok: true, meta, sourceLocation, sourceBackend, targets, destKey: chosenKey };
    }

    /** Do the bytes already on `key` happen to BE this content? Then it is not a conflict. */
    #isSameContent(backendName, key, id) {
        return this.#index.get(`${backendName}:${key}`)?.id === id;
    }

    /**
     * First free variant of `key`: `photo.jpg` → `photo-1.jpg` → `photo-2.jpg`.
     * Two photos taken in the same second produce the same templated name, and
     * silently overwriting one with the other is the worst possible outcome.
     */
    async #freeKey(backend, key) {
        const dot = key.lastIndexOf('.');
        const slash = key.lastIndexOf('/');
        const hasExt = dot > slash + 1;
        const stem = hasExt ? key.slice(0, dot) : key;
        const ext = hasExt ? key.slice(dot) : '';

        for (let n = 1; n <= 1000; n += 1) {
            const candidate = `${stem}-${n}${ext}`;
            if (!(await backend.stat(candidate).catch(() => null))) return candidate;
        }
        throw new Error(`No free key for ${key} after 1000 attempts`);
    }

    /**
     * Which location do we read from? An explicit `from` (backend name or
     * `stored://` URL) wins; otherwise the cheapest readable one — local disk
     * before a network mount, so a copy between two local backends never pulls
     * the bytes over the LAN just because the NAS location was indexed first.
     */
    #resolveSourceLocation(meta, from) {
        const locations = meta.locations || [];
        if (from) {
            const parsed = this.#parseStoredUrl(from);
            const match = parsed
                ? locations.find(l => l.backend === parsed.backend && l.key === parsed.key)
                : locations.find(l => l.backend === from);
            if (!match) return null;
            const backend = this.#backends.get(match.backend);
            return backend && backend.canRead && match.synced ? match : null;
        }
        return this.#readableLocations(meta)[0] || null;
    }

    /**
     * Liveness gate. For file backends an absent mountpoint must fail the whole
     * transfer up front: writing into the empty directory where a NAS used to be
     * silently creates a second, divergent copy — and reading from one yields
     * "not found" for content that is merely offline.
     */
    async #verifyBackendRoot(backend) {
        if (!backend) return { ok: false, reason: 'unknown-backend' };
        if (typeof backend.verifyRoot !== 'function') return { ok: true };
        return backend.verifyRoot();
    }

    /**
     * Stream source bytes onto the targets through one hashing pass, verifying
     * content identity before committing. The temp file is staged on the first
     * local target's filesystem so `#commit` can hardlink instead of copying.
     */
    async #streamToTargets(meta, sourceLocation, targets, destKey, options = {}, staged = null) {
        const sourceBackend = this.#backends.get(sourceLocation.backend);
        // One remote target that speaks `putStream`: stream straight to it —
        // no temp file, no cache entry, no SyncQueue. The hub verifies the
        // digest (`X-Canvas-Sha256`) and answers the precondition itself.
        if (targets.length === 1 && targets[0].backend.type === 'remote' && typeof targets[0].backend.putStream === 'function') {
            return this.#streamToRemote(meta, sourceBackend, sourceLocation, targets[0], destKey, options);
        }
        const prefetched = staged && staged.backend === sourceLocation.backend && staged.key === sourceLocation.key ? staged : null;
        const source = prefetched ? null : await sourceBackend.get(sourceLocation.key, { stream: true });
        if (!prefetched && !source) return { ok: false, reason: 'source-unreadable', backend: sourceLocation.backend, key: sourceLocation.key };

        const firstLocal = targets.find(t => t.backend.type === 'local')?.backend;
        const tempDir = firstLocal ? firstLocal.tempDir : path.join(this.#paths.cache, '.tmp');
        const tempPath = prefetched ? prefetched.path : path.join(tempDir, `${Date.now()}-${crypto.randomUUID()}`);
        if (!prefetched) await fsp.mkdir(tempDir, { recursive: true });

        try {
            const { checksums, size } = prefetched || await this.#hashToFile(source, tempPath);
            const id = formatId(checksums, this.#config.primaryChecksum);
            if (id !== meta.id) {
                debug(`Transfer aborted: ${sourceLocation.backend}:${sourceLocation.key} hashes to ${id}, indexed as ${meta.id}`);
                return { ok: false, reason: 'checksum-mismatch', expected: meta.id, actual: id };
            }
            const { locations, remoteTargets } = await this.#commit(
                targets, destKey, meta.id, { file: tempPath }, { checksums, size, mimeType: meta.mimeType }, options,
            );
            return { ok: true, locations, remoteTargets, size };
        } catch (err) {
            return { ok: false, reason: 'transfer-failed', error: err.message };
        } finally {
            await fsp.rm(tempPath, { force: true }).catch(() => {});
        }
    }

    // Protocol options a copy/move forwards verbatim to a remote `putStream`.
    #transferOptions(options = {}) {
        const out = { mtime: options.mtime };
        for (const k of ['ifMatch', 'ifNoneMatch', 'origin', 'conflictOf', 'conflictMode', 'baseSha256', 'deviceName']) {
            if (options[k] != null) out[k] = options[k];
        }
        return out;
    }

    // Typed driver failures → the `{ ok:false, reason }` vocabulary the
    // keyed-write API already speaks (412 → `precondition-failed` + `current`).
    #remoteFailure(err, backendName, key) {
        const code = err?.code || null;
        const base = { ok: false, code, backend: backendName, key, error: err?.message, status: err?.status ?? null };
        if (code === 'PRECONDITION_FAILED') return { ...base, reason: 'precondition-failed', current: err.current ?? null };
        if (code === 'TARGET_EXISTS') return { ...base, reason: 'target-exists' };
        if (code === 'NOT_FOUND') return { ...base, reason: 'not-found' };
        if (code === 'OFFLINE') return { ...base, reason: 'target-offline', detail: 'offline' };
        if (code === 'UNAUTHORIZED') return { ...base, reason: 'target-offline', detail: 'unauthorized' };
        return { ...base, reason: 'transfer-failed' };
    }

    async #streamToRemote(meta, sourceBackend, sourceLocation, target, destKey, options = {}) {
        const targetKey = target.key || destKey;
        const source = await sourceBackend.get(sourceLocation.key, { stream: true });
        if (!source) return { ok: false, reason: 'source-unreadable', backend: sourceLocation.backend, key: sourceLocation.key };
        const sha256 = meta.checksums?.sha256 ?? null;
        try {
            const res = await target.backend.putStream(targetKey, source, {
                ...options,
                sha256,
                mtime: options.mtime ?? sourceLocation.mtime ?? null,
                mimeType: meta.mimeType || undefined,
                size: sourceLocation.size ?? meta.size ?? null,
            });
            if (res?.conflict) {
                // Inbox mode places nothing at the key; rename mode wrote an
                // ordinary object at the conflict key.
                const locations = options.conflictMode === 'rename'
                    ? [this.#buildLocation(target.name, targetKey, true, {
                        size: sourceLocation.size ?? meta.size, ...(sourceLocation.mtime != null ? { mtime: sourceLocation.mtime } : {}),
                        ...(sha256 ? { ino: sha256, dev: target.backend.dev ?? null } : {}),
                    })]
                    : [];
                return { ok: true, locations, remoteTargets: [], size: meta.size, conflict: res };
            }
            if (sha256 && res?.sha256 && res.sha256 !== sha256) {
                return { ok: false, reason: 'checksum-mismatch', expected: meta.id, actual: `sha256:${res.sha256}` };
            }
            const location = this.#buildLocation(target.name, targetKey, true, {
                size: res?.size ?? sourceLocation.size ?? meta.size,
                ...(res?.mtime != null ? { mtime: res.mtime } : (sourceLocation.mtime != null ? { mtime: sourceLocation.mtime } : {})),
                ...(sha256 ? { ino: sha256, dev: target.backend.dev ?? null } : {}),
            });
            return { ok: true, locations: [location], remoteTargets: [], size: location.size, result: res };
        } catch (err) {
            source.destroy?.();
            debug(`Remote transfer to ${target.name}:${targetKey} failed: ${err.code || ''} ${err.message}`);
            return this.#remoteFailure(err, target.name, targetKey);
        }
    }

    // Server-side rename on a remote driver; the location keeps its identity.
    async #tryRemoteRename(backend, sourceLocation, targetKey, options = {}) {
        try {
            const r = await backend.rename(sourceLocation.key, targetKey, { ifMatch: options.ifMatch, origin: options.origin });
            const location = this.#buildLocation(backend.name, targetKey, true, {
                size: r?.size ?? sourceLocation.size,
                ...((r?.modified ?? sourceLocation.mtime) != null ? { mtime: r?.modified ?? sourceLocation.mtime } : {}),
                ...(r?.rev != null ? { rev: r.rev } : {}),
                ...(sourceLocation.ino != null ? { ino: sourceLocation.ino, dev: sourceLocation.dev } : {}),
            });
            return { ok: true, location, result: r };
        } catch (err) {
            return this.#remoteFailure(err, backend.name, sourceLocation.key);
        }
    }

    /**
     * Same-filesystem shortcut: one `rename(2)` instead of reading and rewriting
     * the whole object. Returns the destination stat on success, or null when
     * the shortcut does not apply (different filesystems, non-file drivers) so
     * the caller falls back to a stream copy. No re-hash — the inode is carried
     * over intact, so the bytes are the same bytes by construction.
     */
    async #tryRename(sourceBackend, sourceKey, targetBackend, destKey) {
        if (typeof sourceBackend?.resolveKeyPath !== 'function') return null;
        if (typeof targetBackend?.renameFrom !== 'function' || !targetBackend.root) return null;

        const sourcePath = sourceBackend.resolveKeyPath(sourceKey);
        const [sourceStat, targetStat] = await Promise.all([
            fsp.stat(sourcePath).catch(() => null),
            fsp.stat(targetBackend.root).catch(() => null),
        ]);
        if (!sourceStat || !targetStat || sourceStat.dev !== targetStat.dev) return null;

        try {
            return await targetBackend.renameFrom(destKey, sourcePath);
        } catch (err) {
            if (err.code === 'EXDEV') return null;   // mount table lied; copy instead
            throw err;
        }
    }

    /**
     * Complete a move: drop the source bytes (unless a rename already relocated
     * them), swap the location in the index, emit `object:move`.
     *
     * A failed source delete is reported as `source-delete-failed` with
     * `degradedToCopy` — the content is safely at the destination, there is just
     * a stale second copy left behind. That is a cleanup problem, never data
     * loss, and the caller must be able to tell the two apart.
     */
    async #finalizeMove(id, sourceLocation, newLocation, { removeSourceBytes, origin = null, previous = null }) {
        const release = this.#holdKeys([`${sourceLocation.backend}:${sourceLocation.key}`]);
        try {
            if (removeSourceBytes) {
                const sourceBackend = this.#backends.get(sourceLocation.backend);
                const targetBackend = this.#backends.get(newLocation.backend);
                if (!sourceBackend || !targetBackend) return { ok: false, reason: 'backend-offline' };
                const bytes = await targetBackend.get(newLocation.key, { stream: true });
                if (!bytes || `sha256:${(await checksumStream(Buffer.isBuffer(bytes) ? Readable.from([bytes]) : bytes)).sha256}` !== id) return { ok: false, reason: 'target-changed' };
                const sourceStat = await sourceBackend.stat(sourceLocation.key);
                if (sourceStat) {
                    const source = await sourceBackend.get(sourceLocation.key, { stream: true });
                    if (!source || `sha256:${(await checksumStream(Buffer.isBuffer(source) ? Readable.from([source]) : source)).sha256}` !== id) return { ok: false, reason: 'source-changed' };
                    this.#replicas.moveIngress(sourceLocation.backend, sourceLocation.key, newLocation.backend, newLocation.key);
                    const result = sourceBackend.config.driver === 'cas'
                        ? await this.deleteByUrl(`stored://${sourceLocation.backend}/${sourceLocation.key}`)
                        : (this.#retention && sourceBackend.config.driver === 'file')
                            ? await this.removeObject(sourceLocation.backend, sourceLocation.key, { ifMatch: id.slice(7), origin, [MOVE_SOURCE]: true })
                            : { ok: false, reason: 'recovery-unavailable' };
                    if (!result.ok) return { ...result, degradedToCopy: true };
                }
            }

            // Re-read: a pending move completes on the sync callback, long after
            // the plan was made, and the entry may have gained locations since.
            const current = this.#index.get(id);
            if (!current) return { ok: false, reason: 'not-found' };
            const locations = this.#mergeLocations(current, [newLocation])
                .filter(l => !(l.backend === sourceLocation.backend && l.key === sourceLocation.key));
            // Same backend, new key = a rename for the change log (one entry,
            // `from` carried), not a delete + put pair.
            const rename = sourceLocation.backend === newLocation.backend
                ? { backend: newLocation.backend, from: sourceLocation.key, to: newLocation.key }
                : null;
            const saved = this.#index.put(id, { ...current, locations }, { origin, rename });
            this.#replicas.moveIngress(sourceLocation.backend, sourceLocation.key, newLocation.backend, newLocation.key);

            this.#emitObject('move', {
                id,
                checksums: saved.checksums,
                from: this.#endpoint(sourceLocation),
                to: this.#endpoint(newLocation),
                location: this.#describeLocation(newLocation),
                locations: saved.locations.map(l => this.#describeLocation(l)),
                ...(previous ? { previous } : {}),
                ...(origin ? { origin } : {}),
            });

            return {
                ok: true,
                id,
                state: 'complete',
                from: this.#endpoint(sourceLocation),
                to: this.#endpoint(newLocation),
                locations: saved.locations.map(l => this.#describeLocation(l)),
            };
        } finally {
            release();
        }
    }

    /** Finish moves that were waiting on a remote destination write. */
    async resumePendingMoves() {
        // Snapshot keys only; each record is re-read under the mutation lock.
        // Holding the lock over the whole backlog delayed interactive byte
        // operations behind every remote verification. Awaiting resolved
        // promises also never lets HTTP/timer callbacks run.
        let processed = 0;
        for (const id of [...this.#pendingMoves.getKeys()]) {
            if (this.#closing) break;
            await this.withStorageMutation(async () => {
                const pending = this.#pendingMoves.get(id);
                if (!pending) return;
                const remaining = [];
                for (const entry of pending) {
                    try {
                        const meta = this.#index.get(id);
                        const location = meta?.locations?.find(l => l.backend === entry.target && l.key === entry.destKey && l.synced !== false);
                        if (!location) { remaining.push(entry); continue; }
                        const result = await this.#finalizeMove(id, entry.sourceLocation, location, { removeSourceBytes: true });
                        if (!result.ok) remaining.push({ ...entry, error: result.reason });
                    } catch (error) { remaining.push({ ...entry, error: error.message }); }
                }
                // Disabled/offline destinations can leave thousands of moves
                // pending. Rewriting identical records on every retry caused
                // one synchronous LMDB commit per item, twice each queue tick.
                if (!remaining.length) this.#pendingMoves.removeSync(id);
                else if (!isDeepStrictEqual(pending, remaining)) this.#pendingMoves.putSync(id, remaining);
            });
            if (++processed % 32 === 0) await yieldToIO();
        }
    }

    /**
     * After an `onConflict:'overwrite'` transfer landed, reconcile the content
     * that used to own each overwritten key: strip the stale location from
     * the displaced entry (drop the entry when that was its last home) and
     * tell consumers with the same succession vocabulary a watcher-observed
     * edit uses — `object:unlink` carrying `successor` — so the document
     * behind the old bytes is re-pointed or orphaned, never left claiming a
     * path it lost. Returns the first displaced `{ id, checksums }` (for the
     * `previous` hint on the follow-up add) or null.
     */
    #displaceTargets(targets, destKey, newId, options = {}) {
        let previous = null;
        for (const t of targets) {
            if (!t.overwrite) continue;
            const displaced = this.#displace(t.name, t.key || destKey, newId, options);
            if (displaced && !previous) previous = displaced;
        }
        return previous;
    }

    #displace(backendName, key, newId, { origin = null } = {}) {
        const prev = this.#index.get(`${backendName}:${key}`);
        if (!prev || prev.id === newId) return null;
        const remaining = (prev.locations || []).filter(l => !(l.backend === backendName && l.key === key));
        if (remaining.length === 0) this.#index.delete(prev.id, { origin });
        else this.#index.put(prev.id, { ...prev, locations: remaining }, { origin });
        this.#emitObject('unlink', {
            backend: backendName,
            key,
            id: prev.id,
            checksums: prev.checksums,
            locations: remaining,
            successor: { id: newId },
            reason: 'overwritten',
            ...(origin ? { origin } : {}),
        });
        debug(`Displaced ${prev.id.slice(0, 19)}... from ${backendName}:${key}`);
        return { id: prev.id, checksums: prev.checksums };
    }

    /** Upsert locations by (backend, key), preserving order. */
    #mergeLocations(meta, added = []) {
        const out = [...(meta.locations || [])];
        for (const loc of added) {
            const at = out.findIndex(l => l.backend === loc.backend && l.key === loc.key);
            if (at >= 0) out[at] = loc;
            else out.push(loc);
        }
        return out;
    }

    #endpoint(location) {
        return {
            backend: location.backend,
            key: location.key,
            url: `stored://${location.backend}/${location.key}`,
        };
    }

    #emitLocationEvent(suffix, meta, location, extra = {}) {
        this.#emitObject(suffix, {
            id: meta.id,
            checksums: meta.checksums,
            backend: location.backend,
            key: location.key,
            location: this.#describeLocation(location),
            locations: (meta.locations || []).map(l => this.#describeLocation(l)),
            ...extra,
        });
    }

    /**
     * Suppress watcher events for keys we are about to write or delete
     * ourselves. Refcounted (concurrent transfers may overlap) and released on a
     * delay, because the events arrive well after the syscall returns.
     */
    #holdKeys(allKeys) {
        // Drivers that already filter their own echoes (a canvas hub feed
        // stamped with our origin) need no hold — and holding would swallow
        // a genuine remote change that lands right after our write.
        const keys = allKeys.filter((pathKey) => {
            const name = this.#backends.list().filter((n) => pathKey.startsWith(`${n}:`)).sort((a, b) => b.length - a.length)[0];
            const backend = name ? this.#backends.get(name) : null;
            return !(backend && backend.suppressEchoes === false);
        });
        for (const key of keys) this.#suppressedKeys.set(key, (this.#suppressedKeys.get(key) || 0) + 1);
        let released = false;
        return () => {
            if (released) return;
            released = true;
            const timer = setTimeout(() => {
                for (const key of keys) {
                    const next = (this.#suppressedKeys.get(key) || 1) - 1;
                    if (next <= 0) this.#suppressedKeys.delete(key);
                    else this.#suppressedKeys.set(key, next);
                }
            }, MOVE_SUPPRESS_MS);
            timer.unref?.();
        };
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private — reads
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Synced locations whose backend is registered and readable, cheapest first:
     * local disk, then network mounts, then `type:'remote'` protocol backends
     * (S3/HTTP — a real request, not just a slower filesystem).
     */
    #readableLocations(meta) {
        const cost = (backend) => (backend.type === 'remote' ? 2 : (backend.remote ? 1 : 0));
        return (meta?.locations || [])
            .filter(l => l.synced)
            .map(l => ({ l, backend: this.#backends.get(l.backend) }))
            .filter(({ backend }) => backend && backend.canRead)
            .sort((a, b) => cost(a.backend) - cost(b.backend))
            .map(({ l }) => l);
    }

    async #read(idOrKey, stream) {
        const meta = this.#index.get(idOrKey);
        if (!meta) return null;

        // 1. Cache by content id.
        if (stream) {
            const info = await this.#cache.getInfo(meta.id).catch(() => null);
            if (info) return this.#cache.getStream(meta.id);
        } else {
            try { return (await this.#cache.get(meta.id)).data; } catch { /* miss */ }
        }

        // 2. Best available backend location — local before remote (see
        //    #readableLocations); a LAN round-trip must never win over a copy
        //    sitting on local disk just because it was indexed first.
        const location = this.#readableLocations(meta)[0];
        const backend = location && this.#backends.get(location.backend);
        if (!backend) return null;

        const data = await backend.get(location.key, { stream });
        if (!stream && Buffer.isBuffer(data)) this.#cache.put(meta.id, data).catch(() => {});
        return data;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private — ingest (streaming + in-memory)
    // ─────────────────────────────────────────────────────────────────────────

    // Best-effort extraction hook — bytes are in hand at ingest (works even for
    // remote/S3-destined blobs, which still pass through the server here). Never
    // throws; returns {} when disabled/unsupported/failed.
    async #maybeExtract(source, mimeType, key) {
        if (!this.#extract) { return {}; }
        try { return (await this.#extract(source, { mimeType, key })) || {}; }
        catch (e) { debug(`extract hook failed (${mimeType}): ${e.message}`); return {}; }
    }

    // Buffer / string: already resident, write directly (no temp file).
    async #ingestMemory(blob, targets, key, mimeHint, options = {}) {
        const data = isBuffer(blob) ? blob : Buffer.from(blob);
        const checksums = checksumBuffer(data, this.#config.checksums);
        const id = formatId(checksums, this.#config.primaryChecksum);
        const finalKey = this.#keyFor(targets, key, checksums);
        const mimeType = mimeHint || await detectMimeType(data);

        const extracted = await this.#maybeExtract({ data }, mimeType, finalKey);
        const { locations, remoteTargets } = await this.#commit(targets, finalKey, id, { data }, { checksums, size: data.length, mimeType }, options);
        return { id, finalKey, checksums, size: data.length, mimeType, locations, remoteTargets, extracted };
    }

    // Path / stream: stream through a hash pass into a temp file on the primary
    // local backend's filesystem, then commit (hardlink/rename) to targets.
    async #ingestStream(blob, targets, key, mimeHint, options = {}) {
        const source = isStream(blob) ? blob : createReadStream(blob);
        const blobTarget = targets.find(t => typeof t.backend.ingestStream === 'function');
        if (blobTarget || targets.every(t => t.backend.type !== 'local')) {
            return this.#ingestBlobStream(source, targets, blobTarget, key, mimeHint, options);
        }
        const firstLocal = targets.find(t => t.backend.type === 'local')?.backend;
        const tempDir = firstLocal ? firstLocal.tempDir : path.join(this.#paths.cache, '.tmp');
        const tempPath = path.join(tempDir, `${Date.now()}-${crypto.randomUUID()}`);
        await fsp.mkdir(tempDir, { recursive: true });

        let result;
        try {
            const { checksums, size, head } = await this.#hashToFile(source, tempPath);
            const id = formatId(checksums, this.#config.primaryChecksum);
            const finalKey = this.#keyFor(targets, key, checksums);
            const mimeType = mimeHint || await detectMimeFromHead(head, finalKey);

            // Extract from the whole temp file (head=4KB is too small for EXIF),
            // before the finally-block deletes it.
            const extracted = await this.#maybeExtract({ file: tempPath }, mimeType, finalKey);
            const { locations, remoteTargets } = await this.#commit(targets, finalKey, id, { file: tempPath }, { checksums, size, mimeType }, options);
            result = { id, finalKey, checksums, size, mimeType, locations, remoteTargets, extracted };
        } finally {
            await fsp.rm(tempPath, { force: true }).catch(() => {});
        }
        return result;
    }

    // Upload directly to the managed blob store. Hash and sniff in-flight;
    // extraction and additional destinations read the completed immutable blob.
    // The store owns the only temporary payload and publishes it by rename.
    async #ingestBlobStream(source, targets, target, key, mimeHint, options) {
        const hashes = this.#config.checksums.map(algo => ({ algo, hash: crypto.createHash(algo) }));
        const checksums = {};
        const headChunks = [];
        let headLen = 0;
        async function* measured() {
            for await (const chunk of source) {
                const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
                for (const { hash } of hashes) hash.update(buf);
                if (headLen < HEAD_BYTES) {
                    const slice = buf.subarray(0, HEAD_BYTES - headLen);
                    headChunks.push(Buffer.from(slice));
                    headLen += slice.length;
                }
                yield buf;
            }
            for (const { algo, hash } of hashes) checksums[algo] = hash.digest('hex');
        }
        let id, finalKey, mimeType, extracted;
        const sink = target?.backend || this.#cache;
        const { file, size } = await sink.ingestStream(measured(), async content => {
            id = formatId(checksums, this.#config.primaryChecksum);
            finalKey = this.#keyFor(targets, key, checksums);
            mimeType = mimeHint || await detectMimeFromHead(Buffer.concat(headChunks), finalKey);
            extracted = await this.#maybeExtract({ file: content.file }, mimeType, finalKey);
            return target ? this.#generateKey(checksums) : { key: id, metadata: { key: finalKey, checksums, size: content.size, mimeType } };
        });
        const rest = targets.filter(t => t !== target);
        const { locations, remoteTargets } = await this.#commit(rest, finalKey, id, { file, cached: !target }, { checksums, size, mimeType }, options);
        if (target) {
            const blob = this.#generateKey(checksums);
            const stat = await target.backend.stat(blob);
            const location = this.#buildLocation(target.name, blob, true, { size, mtime: stat.modified });
            locations.splice(targets.indexOf(target), 0, location);
        }
        return { id, finalKey, checksums, size, mimeType, locations, remoteTargets, extracted };
    }

    // A file handed over by the caller: moved into the blob store when a
    // target can adopt it (one rename, no copy); otherwise ingested as a
    // stream and removed. Hashing reads the file only without caller checksums.
    async #ingestAdopted(file, targets, key, mimeHint, options) {
        const target = targets.find(t => typeof t.backend.adoptFile === 'function');
        if (!target) {
            try { return await this.#ingestStream(file, targets, key, mimeHint, options); }
            finally { await fsp.rm(file, { force: true }); }
        }
        const known = options.checksums && this.#config.checksums.every(algo => /^[0-9a-f]+$/.test(options.checksums[algo] || ''));
        const { checksums, size, head } = known
            ? { checksums: Object.fromEntries(this.#config.checksums.map(algo => [algo, options.checksums[algo]])), size: (await fsp.stat(file)).size, head: await readHead(file) }
            : await this.#hashFile(file);
        const id = formatId(checksums, this.#config.primaryChecksum);
        const finalKey = this.#keyFor(targets, key, checksums);
        const mimeType = mimeHint || await detectMimeFromHead(head, finalKey);
        let extracted;
        const adopted = await target.backend.adoptFile(file, { sha256: checksums.sha256, size }, async content => {
            extracted = await this.#maybeExtract({ file: content.file }, mimeType, finalKey);
            return this.#generateKey(checksums);
        });
        const rest = targets.filter(t => t !== target);
        const { locations, remoteTargets } = await this.#commit(rest, finalKey, id, { file: adopted.file, cached: false }, { checksums, size, mimeType }, options);
        const blob = this.#generateKey(checksums);
        const stat = await target.backend.stat(blob);
        locations.splice(targets.indexOf(target), 0, this.#buildLocation(target.name, blob, true, { size, mtime: stat.modified }));
        return { id, finalKey, checksums, size, mimeType, locations, remoteTargets, extracted };
    }

    // One read pass over a file: checksums (all algorithms), size and head.
    async #hashFile(file) {
        const hashes = this.#config.checksums.map(algo => ({ algo, hash: crypto.createHash(algo) }));
        let size = 0;
        const headChunks = [];
        let headLen = 0;
        for await (const chunk of createReadStream(file)) {
            for (const { hash } of hashes) hash.update(chunk);
            size += chunk.length;
            if (headLen < HEAD_BYTES) {
                const slice = chunk.subarray(0, HEAD_BYTES - headLen);
                headChunks.push(slice);
                headLen += slice.length;
            }
        }
        const checksums = {};
        for (const { algo, hash } of hashes) checksums[algo] = hash.digest('hex');
        return { checksums, size, head: Buffer.concat(headChunks) };
    }

    // Single streaming pass: hash (all algorithms), measure size, peek the head
    // for mime sniffing, and write to `tempPath`. Never buffers the whole blob.
    async #hashToFile(source, tempPath) {
        const hashes = this.#config.checksums.map(algo => ({ algo, hash: crypto.createHash(algo) }));
        const ws = createWriteStream(tempPath);
        let size = 0;
        const headChunks = [];
        let headLen = 0;

        try {
            for await (const chunk of source) {
                const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
                for (const { hash } of hashes) hash.update(buf);
                size += buf.length;
                if (headLen < HEAD_BYTES) {
                    const slice = buf.subarray(0, HEAD_BYTES - headLen);
                    headChunks.push(slice);
                    headLen += slice.length;
                }
                if (!ws.write(buf)) await once(ws, 'drain');
            }
            ws.end();
            await once(ws, 'finish');
            const handle = await fsp.open(tempPath, 'r');
            try { await handle.sync(); } finally { await handle.close(); }
        } catch (err) {
            ws.destroy();
            throw err;
        }

        const checksums = {};
        for (const { algo, hash } of hashes) checksums[algo] = hash.digest('hex');
        return { checksums, size, head: Buffer.concat(headChunks) };
    }

    // Place ingested bytes on every target: local backends get the bytes now
    // (buffer write or hardlink/copy from temp); remote targets get a cache
    // entry + a SyncQueue placeholder. Returns { locations, remoteTargets }.
    async #commit(targets, finalKey, id, source, meta, options = {}) {
        const locations = [];
        const remoteTargets = [];

        for (const { name, backend, key, overwrite } of targets) {
            // A target may carry its own key: conflict resolution can rename per
            // backend (`photo.jpg` is free on one, taken on another). `put()`
            // targets never do, so they all land on `finalKey`.
            const targetKey = backend.contentAddressed ? this.#generateKey(meta.checksums) : key || finalKey;
            if (backend.type === 'local') {
                if (overwrite) await this.#retain(name, targetKey, this.#index.get(`${name}:${targetKey}`));
                if (source.data) await backend.put(targetKey, source.data);
                else await backend.commit(targetKey, source.file);
                if (options.mtime != null && typeof backend.utimes === 'function') {
                    await backend.utimes(targetKey, options.mtime).catch(() => {});
                }
                // Record the on-disk identity (mtime + inode) the way the
                // watcher/scan paths do, so a later rename of this file pairs
                // as a move and a rescan can skip the rehash.
                const st = typeof backend.stat === 'function' ? await backend.stat(targetKey).catch(() => null) : null;
                locations.push(this.#buildLocation(name, targetKey, true, {
                    size: st?.size ?? meta.size,
                    ...(st?.modified != null ? { mtime: st.modified } : {}),
                    ...(st?.ino != null ? { ino: st.ino, dev: st.dev } : {}),
                }));
            } else {
                // The same content is already verified at this key.
                const held = this.#index.get(id)?.locations?.find(l => l.backend === name && l.key === targetKey && l.synced);
                if (held) { locations.push(held); continue; }
                locations.push(this.#buildLocation(name, targetKey, false, { size: meta.size }));
                remoteTargets.push({ name, driver: backend.config.driver, root: backend.config.root, key: targetKey });
            }
        }

        if (remoteTargets.length && !source.cached) {
            const cacheMeta = { key: finalKey, checksums: meta.checksums, size: meta.size, mimeType: meta.mimeType };
            if (source.data) await this.#cache.put(id, source.data, cacheMeta);
            else await pipeline(createReadStream(source.file), this.#cache.putStream(id, cacheMeta));
        }

        return { locations, remoteTargets };
    }

    // Skip-hash predicate for scan: returns the cached descriptor when a file's
    // size+mtime match an existing indexed location, else null. A backend that
    // names the revision at a key (`stat.rev`, an S3 ETag) is matched on that
    // instead of the time: the same bytes written again are still known, and
    // other bytes are not, whatever the clock says.
    #knownIfUnchanged(backendName, key, stat) {
        const meta = this.#index.get(`${backendName}:${key}`);
        const loc = meta?.locations?.find(l => l.backend === backendName && l.key === key);
        if (!loc || loc.size !== stat.size) return null;
        if (stat.rev != null ? loc.rev !== stat.rev : loc.mtime !== stat.mtime) return null;
        return { checksums: meta.checksums, mimeType: meta.mimeType };
    }

    /**
     * The SHA-256 recorded for `backend:key` while the file there is still
     * the one that was hashed: same size, time and, where the backend reports
     * them, inode and device. Null otherwise, and the caller reads the bytes.
     */
    recordedChecksum(backendName, key, stat) {
        const meta = this.#index.get(`${backendName}:${key}`);
        const loc = meta?.locations?.find(l => l.backend === backendName && l.key === key);
        if (!loc || loc.synced === false || loc.size !== stat.size || loc.mtime !== stat.modified) return null;
        if (stat.ino != null && (loc.ino !== stat.ino || loc.dev !== stat.dev)) return null;
        return meta.checksums?.sha256 || null;
    }

    // One-shot snapshot of a backend's indexed locations keyed by inode
    // identity, built per scan (the index is LMDB — a per-file reverse lookup
    // would be O(N²)).
    async #buildInodeMap(backendName) {
        const map = new Map();
        let visited = 0;
        for (const [, meta] of this.#index.entries()) {
            if (++visited % 128 === 0) await yieldToIO();
            for (const loc of meta.locations || []) {
                if (loc.backend !== backendName || loc.ino == null) continue;
                map.set(`${loc.dev}:${loc.ino}`, {
                    key: loc.key,
                    size: loc.size,
                    mtime: loc.mtime,
                    checksums: meta.checksums,
                    mimeType: meta.mimeType,
                });
            }
        }
        return map;
    }

    // Rename-match skip-hash: the path is new, but the inode is one we already
    // indexed and size+mtime are untouched — trust the prior checksums. (Also
    // covers hardlink twins: same inode ⇒ same bytes by definition.)
    #knownByInode(inodeMap, key, stat) {
        if (stat?.ino == null) return null;
        const prior = inodeMap.get(`${stat.dev}:${stat.ino}`);
        if (!prior || prior.key === key) return null;
        if (prior.size !== stat.size || prior.mtime !== stat.mtime) return null;
        return { checksums: prior.checksums, mimeType: prior.mimeType };
    }

    #generateKey(checksums) { return blobKey(checksums[this.#config.primaryChecksum]); }

    // The key a write is known by. A content store names every object by its
    // checksum, so a write that only goes to content stores has that key; a
    // chosen name applies to the targets that keep names.
    #keyFor(targets, key, checksums) {
        const named = targets.some(({ backend }) => !backend.contentAddressed && !backend.capabilities.blobs);
        return key && named ? key : this.#generateKey(checksums);
    }

    #buildLocation(backendName, key, synced, extra = {}) {
        const backend = this.#backends.get(backendName);
        const config = backend?.config || {};

        return {
            backend: backendName,
            driver: config.driver || null,
            key,
            synced,
            ...extra,
            source: this.#buildSourceDescriptor(backendName, key, config),
        };
    }

    #buildSourceDescriptor(backendName, key, config = {}) {
        const backend = this.#backends.get(backendName);
        const [providerHint, ...accountHintParts] = String(backendName || '').split(':').filter(Boolean);
        const provider = config.provider || providerHint || config.driver || 'unknown';
        const account = config.account
            || (accountHintParts.length > 0 ? accountHintParts.join(':') : (providerHint || backendName || 'default'));
        const container = config.container
            || config.bucket
            || config.share
            || config.folder
            || (config.root ? path.basename(path.resolve(config.root)) : 'root');

        // `remote`/`transport` are recorded on the location itself, not just read
        // off the live backend: a location must stay self-describing after its
        // backend is unmounted or dropped from config (the offline case is
        // exactly when a consumer needs to know "this lived on the NAS").
        // Sparse on purpose — local locations are the overwhelming majority and
        // carry no extra bytes.
        const remote = backend ? backend.remote : (config.remote === true);
        const transport = backend ? backend.transport : (config.transport ?? null);

        return {
            provider,
            account,
            container,
            path: key,
            ...(remote ? { remote: true } : {}),
            ...(remote && transport ? { transport } : {}),
        };
    }

    // `erroredPrefixes`: subtrees the scan could not read (EACCES etc.) — their
    // prior entries are carried forward, never treated as deleted. Key presence
    // is compared NFC-normalized: macOS reports NFD, so without this every
    // accented filename would diff as a perpetual delete+add pair.
    #removeMissingLocations(backendName, presentKeys, erroredPrefixes = []) {
        const nfc = (k) => String(k).normalize('NFC');
        const present = new Set([...presentKeys].map(nfc));
        const underErroredPrefix = (key) => erroredPrefixes.some((prefix) =>
            key === prefix || key.startsWith(`${prefix}/`) || key.startsWith(`${prefix}\\`));
        const backend = this.#backends.get(backendName);
        for (const [id, meta] of this.#index.entries()) {
            const nextLocations = (meta.locations || []).filter(location =>
                location.backend !== backendName
                || present.has(nfc(location.key))
                || backend?.listed(location.key) === false
                || underErroredPrefix(location.key)
            );

            if (nextLocations.length === (meta.locations || []).length) continue;

            if (nextLocations.length === 0) {
                this.#index.delete(id);
                continue;
            }

            this.#index.put(id, { ...meta, locations: nextLocations });
        }
    }

    // Emit a file event under both its typed name (`file:<suffix>`) and the
    // generic `object:<suffix>` (kind:'file') so consumers can bind either.
    #emitObject(suffix, payload) {
        this.detachedStorageWork(() => {
            this.emit(`file:${suffix}`, payload);
            this.emit(`object:${suffix}`, { kind: 'file', ...payload });
        });
    }

    // `options.force` bypasses the echo suppression — used when stored itself
    // wrote the bytes (writeObject) and feeds the resulting stat through the
    // very same path a watcher-observed change takes.
    #handleFileEvent(event, data, options = {}) {
        // A watcher hashes a file before it reports it, so its event can
        // arrive after the store was stopped and the index closed. The scan
        // at the next start finds the file.
        if (this.#closing && !options.force) return;
        const pathKey = `${data.backend}:${data.key}`;
        // Our own copy/move touching a watched root — the index was already
        // updated by the operation itself. Re-processing the echo would emit a
        // spurious add (or, worse, an unlink that drops the location we just
        // moved the object to).
        if (!options.force && this.#suppressedKeys.has(pathKey)) {
            // Our own echo carries exactly the bytes we just indexed under the
            // key; anything else arriving inside the hold is a genuine change
            // made underneath the transfer and must not be lost. Unlink echoes
            // (the source of a move) are always ours.
            const indexed = data.checksums ? this.#index.get(pathKey) : null;
            const sameBytes = !!indexed && formatId(data.checksums, this.#config.primaryChecksum) === indexed.id;
            if (event === 'file:unlink') {
                // Ours (the source of a move, a remove-before-link) — or a
                // genuine delete landing inside the window. Decide once the
                // hold is over, from what is actually on disk.
                debug(`Deferred unlink under in-flight transfer ${pathKey}`);
                this.#recheckUnlink(data);
                return;
            }
            if (!data.checksums || sameBytes) {
                debug(`Suppressed ${event} for in-flight transfer ${pathKey}`);
                return;
            }
            debug(`Held key ${pathKey} changed underneath the transfer — processing ${event}`);
        }
        const origin = data.origin || null;
        const location = this.#buildLocation(data.backend, data.key, true, {
            ...(data.size != null ? { size: data.size } : {}),
            ...(data.modified != null ? { mtime: data.modified } : {}),
            ...(data.rev != null ? { rev: data.rev } : {}),
            ...(data.ino != null ? { ino: data.ino, dev: data.dev } : {}),
        });
        // Refresh an already-indexed location in place (size/mtime/inode may
        // have been unknown — a `put()`-created location learns its inode from
        // the first watcher event it gets) or append a new one.
        const upsertLocation = (locations) => {
            const at = locations.findIndex(l => l.backend === data.backend && l.key === data.key);
            if (at >= 0) locations[at] = { ...locations[at], ...location };
            else locations.push(location);
            return locations;
        };

        if (event === 'file:add' && data.checksums) {
            const id = formatId(data.checksums, this.#config.primaryChecksum);
            // An `add` on a path the index already attributes to other bytes
            // (chokidar coalesces a write that follows a rename into one add)
            // is a succession: take the change path so the previous owner is
            // displaced and never re-claims the key.
            const occupant = this.#index.get(pathKey);
            if (occupant && occupant.id !== id) {
                this.#handleFileEvent('file:change', data, { ...options, force: true });
                return;
            }

            // Rename pairing: an add whose inode matches a held unlink is the
            // second half of a move. Same content → silently drop the old-path
            // location (no unlink emission, no identity churn) and let the add
            // land the new path on the same id, as ONE index write so the
            // change log records a rename. Content changed mid-move → release
            // the held unlink first; the succession flow handles it.
            let renamedFrom = null;
            if (data.ino != null) {
                const pendingKey = `${data.backend}|${data.dev}:${data.ino}`;
                const pending = this.#pendingUnlinks.get(pendingKey);
                if (pending) {
                    clearTimeout(pending.timer);
                    this.#pendingUnlinks.delete(pendingKey);
                    const oldMeta = this.#index.get(`${pending.data.backend}:${pending.data.key}`);
                    if (oldMeta && oldMeta.id === id && pending.data.backend === data.backend) {
                        renamedFrom = pending.data.key;
                    } else {
                        this.#processUnlink(pending.data);
                    }
                }
            }

            const existing = this.#index.get(id);
            const locations = upsertLocation((existing?.locations || []).filter(l =>
                !(renamedFrom && l.backend === data.backend && l.key === renamedFrom)
            ));

            this.#index.put(id, {
                checksums: data.checksums,
                size: data.size,
                mimeType: data.mimeType,
                locations,
            }, {
                origin,
                rename: renamedFrom ? { backend: data.backend, from: renamedFrom, to: data.key } : null,
            });
            this.#emitObject('add', { ...data, id, locations, ...(renamedFrom ? { renamedFrom } : {}) });

        } else if (event === 'file:change' && data.checksums) {
            const newId = formatId(data.checksums, this.#config.primaryChecksum);
            const oldMeta = this.#index.get(pathKey);
            // Same path, new bytes = a successor under content identity. Carry
            // the predecessor's identity on the add event so consumers can
            // migrate curated placements instead of orphaning them. The two
            // index writes share one transaction: the change log then holds a
            // single `put` for the key, never a transient delete.
            let previous = null;
            const locations = this.#index.transaction(() => {
                if (oldMeta && oldMeta.id !== newId) {
                    previous = { id: oldMeta.id, checksums: oldMeta.checksums };
                    oldMeta.locations = oldMeta.locations.filter(l =>
                        !(l.backend === data.backend && l.key === data.key)
                    );
                    if (oldMeta.locations.length === 0) {
                        this.#index.delete(oldMeta.id, { origin });
                    } else {
                        this.#index.put(oldMeta.id, oldMeta, { origin });
                    }
                }

                const existing = this.#index.get(newId);
                const next = upsertLocation(existing?.locations || []);
                this.#index.put(newId, {
                    checksums: data.checksums,
                    size: data.size,
                    mimeType: data.mimeType,
                    locations: next,
                }, { origin });
                return next;
            });
            if (previous) {
                this.#emitObject('unlink', { ...data, id: previous.id, checksums: previous.checksums, successor: { id: newId, checksums: data.checksums } });
            }
            this.#emitObject('add', { ...data, id: newId, locations, previous });

        } else if (event === 'file:unlink') {
            // Hold the unlink briefly when we know the file's inode — if a
            // same-inode add arrives inside the window this was a move, not a
            // deletion, and consumers never see the transient absence.
            const meta = this.#index.get(pathKey);
            const loc = meta?.locations?.find(l => l.backend === data.backend && l.key === data.key);
            // A driver that names the inode in the event (the canvas driver:
            // the content digest) is believed over the indexed location, which
            // a put() created without one.
            const ino = data.ino ?? loc?.ino ?? null;
            const dev = data.ino != null ? data.dev : loc?.dev;
            if (loc && ino != null) {
                const pendingKey = `${data.backend}|${dev}:${ino}`;
                // A second unlink for the same inode (hardlink twin) processes
                // the held one immediately — one hold per inode.
                const prior = this.#pendingUnlinks.get(pendingKey);
                if (prior) {
                    clearTimeout(prior.timer);
                    this.#pendingUnlinks.delete(pendingKey);
                    this.#processUnlink(prior.data);
                }
                const timer = setTimeout(() => {
                    this.#pendingUnlinks.delete(pendingKey);
                    this.#processUnlink(data);
                }, RENAME_WINDOW_MS);
                timer.unref?.();
                this.#pendingUnlinks.set(pendingKey, { data, timer });
                return;
            }
            this.#processUnlink(data);
        }
    }

    // An unlink observed while its key was held: once the hold expires, a key
    // the index still claims but the backend no longer has was a real delete
    // (the user removed the file right after we wrote it) and is processed
    // through the normal path; the echo of our own remove/rename is a no-op
    // (the transfer already rewrote the index, or the file is back).
    #recheckUnlink(data) {
        const pathKey = `${data.backend}:${data.key}`;
        const timer = setTimeout(async () => {
            if (this.#closing) return;
            if (this.#suppressedKeys.has(pathKey)) { this.#recheckUnlink(data); return; }
            const meta = this.#index.get(pathKey);
            if (!meta) return;
            const backend = this.#backends.get(data.backend);
            if (!backend) return;
            const present = await backend.stat(data.key).catch(() => null);
            if (present) return;
            debug(`Deferred unlink confirmed for ${pathKey}`);
            this.#handleFileEvent('file:unlink', data);
        }, MOVE_SUPPRESS_MS + 100);
        timer.unref?.();
    }

    // The genuine-deletion path for a file:unlink (immediate when the inode is
    // unknown, deferred through #pendingUnlinks otherwise).
    #processUnlink(data) {
        const pathKey = `${data.backend}:${data.key}`;
        const meta = this.#index.get(pathKey);
        const origin = data.origin || null;
        if (meta) {
            meta.locations = meta.locations.filter(l =>
                !(l.backend === data.backend && l.key === data.key)
            );
            if (meta.locations.length === 0) {
                this.#index.delete(meta.id, { origin });
            } else {
                this.#index.put(meta.id, meta, { origin });
            }
            this.#emitObject('unlink', { ...data, id: meta.id, checksums: meta.checksums, locations: meta.locations });
        } else {
            this.#emitObject('unlink', data);
        }
    }
}

export { Mirror, JobQueue, Ledger, BackendManager, Index };
export { default as ShareSource, filesystemIdentity } from './backends/share/source.js';
export { default as Cache } from './cache/index.js';
export { blobKey, blobHash } from './utils/blob-key.js';
