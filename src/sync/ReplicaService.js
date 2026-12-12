import { EventEmitter } from 'node:events';
import { createHash, randomUUID } from 'node:crypto';
import { pipeline } from 'node:stream/promises';
import { Readable, Transform } from 'node:stream';
import { openSync, closeSync, createReadStream } from 'node:fs';
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import { setImmediate as yieldToIO } from 'node:timers/promises';
import { backoffMs } from './JobQueue.js';

const clone = value => structuredClone(value);
const canonical = value => Array.isArray(value) ? value.map(canonical)
    : value && typeof value === 'object' ? Object.fromEntries(Object.keys(value).sort().map(k => [k, canonical(value[k])])) : value;
const digest = value => createHash('sha256').update(JSON.stringify(canonical(value))).digest('hex');
const address = value => JSON.stringify([value.backend, value.key]);
const terminal = state => state === 'complete' || state === 'cancelled';
const failure = (code, message, retryable = false) => Object.assign(new Error(message), { code, retryable });
const transient = error => error.retryable || ['ECONNRESET', 'ECONNREFUSED', 'ETIMEDOUT', 'ENETUNREACH', 'EAI_AGAIN', 'target-offline'].includes(error.code)
    || [429, 502, 503, 504].includes(error.status ?? error.statusCode);
// Remote transfers that run side by side, across all backends.
const TRANSFERS = 8;
// How long a remote backend that just answered counts as reachable.
const ALIVE_MS = 10_000;
const safeKey = key => typeof key === 'string' && key.length > 0 && !key.includes('\0')
    && !key.includes('\\') && !key.startsWith('/') && !/^[A-Za-z]:/.test(key)
    && key.split('/').every(part => part && part !== '.' && part !== '..');

/**
 * Physical replica execution. No documents, virtual trees, or rule evaluation.
 * A caller supplies the complete ordered destination set for one opaque owner.
 * The journal, owner ledger and receipts share Stored's LMDB environment.
 * Accepted plans are immutable; retries reuse their resolved keys and outcomes.
 *
 * A transfer (an upload or copy queued through the SyncQueue) to remote
 * backends takes a shorter road than the phases below: it is copy-only, its
 * source is pinned in the cache and it fails on a name conflict, so there is
 * nothing to stage, resolve or retire. Up to `TRANSFERS` run at once, each
 * backend within its own `uploadConcurrency`, and only their bookkeeping takes
 * the storage mutation lock.
 */
export default class ReplicaService extends EventEmitter {
    #stored; #ops; #owners; #meta; #running = null; #timer = null; #stopped = false; #requested = false;
    #lease = { pid: process.pid, token: randomUUID() };
    #lockFd = null;
    #ingress;
    #captureAll;
    #ownerGuard = null;
    #ownerEndpoints = null;
    #latestOperations = null;
    // id -> seq of every operation the executor still has work for, in seq
    // order. Finished receipts stay in LMDB and out of every pass.
    #live = new Map();
    #alive = new Map();
    // What every unfinished operation holds, kept current by #track so that a
    // question about one endpoint never walks the operations:
    // endpoint -> ids that will write or read it (plan replicas and source),
    #claimed = new Map();
    // endpoint -> ids that touch it at all (also outcomes and prior replicas),
    #touched = new Map();
    // staged cache key -> ids that still read from it,
    #sourced = new Map();
    // and per id what was entered above, to take it out again.
    #entered = new Map();
    // How many unfinished operations are in each state.
    #counts = { pending: 0, running: 0, blocked: 0 };

    #track(op) {
        const settled = terminal(op.state) && (op.cleaned || !(op.state === 'complete' || op.supersededBy));
        if (settled) this.#live.delete(op.id); else this.#live.set(op.id, op.seq);
        const drop = (index, key) => { const ids = index.get(key); if (ids?.delete(op.id) && !ids.size) index.delete(key); };
        const add = (index, key) => { let ids = index.get(key); if (!ids) index.set(key, ids = new Set()); ids.add(op.id); };
        const prior = this.#entered.get(op.id);
        if (prior) {
            for (const key of prior.claimed) drop(this.#claimed, key);
            for (const key of prior.touched) drop(this.#touched, key);
            if (prior.source) drop(this.#sourced, prior.source);
            this.#counts[prior.state]--;
            this.#entered.delete(op.id);
        }
        if (terminal(op.state)) return;
        this.#counts[op.state]++;
        const claimed = [...op.plan.replicas, ...(op.plan.source ? [op.plan.source] : [])].map(address);
        const touched = [...new Set([...claimed, ...(op.outcomes || []).map(address), ...(op.base?.replicas || []).map(address)])];
        const source = op.plan.sourceCacheKey || null;
        for (const key of claimed) add(this.#claimed, key);
        for (const key of touched) add(this.#touched, key);
        if (source) add(this.#sourced, source);
        this.#entered.set(op.id, { claimed, touched, source, state: op.state });
    }
    /** Whether an unfinished operation other than `except` reads `cacheKey`. */
    #stillSourced(cacheKey, except = null) {
        for (const id of this.#sourced.get(cacheKey) || []) if (id !== except) return true;
        return false;
    }
    *#unfinished() {
        for (const id of this.#live.keys()) {
            const value = this.#ops.get(id);
            if (value && !terminal(value.state)) yield value;
        }
    }
    // Derived, process-local lookups. The durable ledgers remain authoritative.
    // #putOwner and #removeOwner keep them current; a transaction that rolls
    // back leaves them describing writes that never happened, so they are
    // dropped and rebuilt from the ledgers on the next question.
    #updateOwners(action) {
        try { return this.#stored.index.transaction(action); }
        catch (error) {
            this.#ownerEndpoints = null;
            this.#latestOperations = null;
            throw error;
        }
    }
    #putOwner(record) {
        const prior = this.#ownerEndpoints ? this.#owners.get(record.owner) : null;
        this.#owners.putSync(record.owner, record);
        this.#reindexOwner(record.owner, prior, record);
    }
    #removeOwner(id) {
        const prior = this.#ownerEndpoints ? this.#owners.get(id) : null;
        this.#owners.removeSync(id);
        this.#reindexOwner(id, prior, null);
    }
    #reindexOwner(id, prior, next) {
        const endpoints = this.#ownerEndpoints;
        if (!endpoints) return;
        for (const replica of prior?.replicas || []) {
            const owners = endpoints.get(address(replica));
            if (owners?.delete(id) && !owners.size) endpoints.delete(address(replica));
        }
        for (const replica of next?.replicas || []) {
            const endpoint = address(replica);
            if (!endpoints.has(endpoint)) endpoints.set(endpoint, new Set());
            endpoints.get(endpoint).add(id);
        }
    }
    ownersAt(backend, key, prefix = '') {
        if (!this.#ownerEndpoints) {
            const endpoints = new Map();
            for (const { value } of this.#owners.getRange()) for (const replica of value.replicas) {
                const endpoint = address(replica);
                if (!endpoints.has(endpoint)) endpoints.set(endpoint, new Set());
                endpoints.get(endpoint).add(value.owner);
            }
            this.#ownerEndpoints = endpoints;
        }
        return [...(this.#ownerEndpoints.get(address({ backend, key })) || [])]
            .filter(owner => owner.startsWith(prefix)).map(owner => this.owner(owner)).filter(Boolean);
    }
    latest(owner) {
        if (!this.#latestOperations) {
            const latest = new Map();
            for (const { value } of this.#ops.getRange()) {
                if ((latest.get(value.owner)?.seq ?? -1) < value.seq) latest.set(value.owner, { id: value.id, seq: value.seq });
            }
            this.#latestOperations = latest;
        }
        const id = this.#latestOperations.get(owner)?.id;
        return id ? this.get(id) : null;
    }
    setOwnerGuard(guard) { this.#ownerGuard = guard; }
    #assertOwnerActive(op) {
        if (this.#ownerGuard?.(op.owner) === false) throw failure('OWNER_HELD', 'The owner is awaiting a removal decision', true);
    }
    // Retire metadata only after the workspace explicitly purges a locationless
    // document. History keeps its receipts under a non-reusable owner identity.
    async retireOwner(owner) {
        return this.#stored.withStorageMutation(() => {
            const rows = [...this.#ops.getRange()].map(r => r.value).filter(op => op.owner === owner);
            if (rows.some(op => !terminal(op.state))) throw failure('OWNER_BUSY', 'Finish or resolve pending storage operations before purging this item');
            const archived = `retired:${owner}:${randomUUID()}`;
            this.#updateOwners(() => {
                for (const op of rows) this.#ops.putSync(op.id, { ...op, owner: archived });
                this.#removeOwner(owner);
            });
            this.#latestOperations?.delete(owner);
        });
    }
    constructor(stored, { retryIntervalMs = 1000, autoStart = true, captureAllWrites = false, ownerGuard = null } = {}) {
        super();
        this.#stored = stored;
        this.#captureAll = captureAllWrites;
        this.#ownerGuard = ownerGuard;
        this.#ops = stored.index.openDB('replica.operations.v1');
        this.#owners = stored.index.openDB('replica.owners.v1');
        this.#meta = stored.index.openDB('replica.meta.v1');
        this.#ingress = stored.index.openDB('replica.ingress.v1');
        if (process.platform === 'linux') {
            // flock is attached to the shared open-file description. The
            // helper acquires it on fd 3; our descriptor keeps it alive after
            // the helper exits. Kernel release on death survives PID reuse
            // and container namespaces without stale-lock deletion races.
            const fd = openSync(path.join(stored.paths.index, '.executor.lock'), 'a', 0o600);
            const result = spawnSync('flock', ['--nonblock', '3'], { stdio: ['ignore', 'ignore', 'pipe', fd] });
            if (result.status !== 0) {
                closeSync(fd);
                throw failure(result.status === 1 ? 'EXECUTOR_ACTIVE' : 'EXECUTOR_LOCK_UNAVAILABLE',
                    result.status === 1 ? 'Stored already has an active executor' : 'Stored requires util-linux flock for its executor lock');
            }
            this.#lockFd = fd;
        }
        stored.index.transaction(() => {
            const held = this.#meta.get('executor');
            if (held && this.#lockFd == null) {
                let alive = true;
                try { process.kill(held.pid, 0); } catch (error) { if (error.code === 'ESRCH') alive = false; }
                if (alive) throw failure('EXECUTOR_ACTIVE', `Stored already has an active executor (PID ${held.pid})`);
            }
            this.#meta.putSync('executor', this.#lease);
        });
        const unsettled = [];
        for (const { key, value } of this.#ops.getRange()) {
            if (value.state === 'running') this.#ops.putSync(key, { ...value, state: 'pending' });
            unsettled.push(value);
        }
        for (const value of unsettled.sort((a, b) => a.seq - b.seq)) this.#track(value);
        if (autoStart) {
            this.#timer = setInterval(() => { this.drain().catch(error => this.emit('fault', error)); }, retryIntervalMs);
            this.#timer.unref?.();
        }
    }

    capabilities(backendName) {
        const backend = this.#stored.getBackend(backendName);
        const driver = backend?.config?.driver;
        // Removing or replacing a copy without being asked needs a way back:
        // the retained versions of a file backend, or a remote that moves
        // what it removes into a trash of its own (`recoverable`).
        const recoverable = Boolean(this.#stored.retention && (driver === 'file' || backend?.recoverable === true));
        return {
            available: Boolean(backend),
            create: Boolean(backend?.canWrite && (driver === 'cas' || typeof backend.createFrom === 'function')),
            retire: Boolean(recoverable && backend.canDelete),
            directories: Boolean(driver === 'file' && backend?.canWrite),
            // A remote replaces a copy by trashing the old one first.
            overwrite: Boolean(recoverable && backend.canWrite && (driver === 'file' || backend.canDelete)),
        };
    }

    validate(input) {
        if (!input || typeof input !== 'object') throw failure('INVALID_PLAN', 'A replica plan is required');
        for (const key of ['id', 'owner']) {
            if (typeof input[key] !== 'string' || !input[key] || input[key].length > 512) throw failure('INVALID_PLAN', `${key} is required`);
        }
        if (!Array.isArray(input.replicas)) throw failure('INVALID_PLAN', 'replicas must be an array');
        const plan = clone(input);
        const replicas = new Map();
        for (const r of plan.replicas) {
            if (!r.backend || !safeKey(r.key)) throw failure('INVALID_KEY', 'Invalid replica destination');
            const cap = this.capabilities(r.backend);
            if (!cap.available) throw failure('BACKEND_UNAVAILABLE', `Backend ${r.backend} is unavailable`, true);
            if (r.kind === 'directory' ? !cap.directories : !cap.create) throw failure('UNSUPPORTED_BACKEND', `Backend ${r.backend} cannot safely place this replica`);
            if (r.onConflict === 'overwrite' && !cap.overwrite) throw failure('UNSUPPORTED_OVERWRITE', `Backend ${r.backend} cannot safely overwrite replicas`);
            if (r.mirror !== false && r.kind !== 'directory' && !cap.retire) throw failure('UNSUPPORTED_RETIRE', `Backend ${r.backend} supports copies but not recoverable automatic removal`);
            if (r.onConflict && !['error', 'rename', 'overwrite'].includes(r.onConflict)) throw failure('INVALID_PLAN', 'Invalid conflict behavior');
            const prior = replicas.get(address(r));
            if (prior && (prior.kind !== r.kind || prior.onConflict !== r.onConflict || prior.mirror !== r.mirror)) throw failure('CONFLICTING_TARGETS', 'Two targets request incompatible behavior at the same key');
            replicas.set(address(r), r);
        }
        plan.replicas = [...replicas.values()];
        for (const endpoint of plan.preserve || []) if (!endpoint.backend || !safeKey(endpoint.key)) throw failure('INVALID_KEY', 'Invalid preserved endpoint');
        if (plan.source && (!plan.source.backend || !safeKey(plan.source.key))) throw failure('INVALID_KEY', 'Invalid source');
        if (plan.replicas.some(r => r.kind !== 'directory') && !/^sha256:[a-f0-9]{64}$/.test(plan.contentId || '')) throw failure('INVALID_PLAN', 'File replicas require a SHA-256 content identity');
        for (const r of plan.release || []) {
            if (!r.backend || !safeKey(r.key) || this.#stored.getBackend(r.backend)?.config.driver !== 'cas') throw failure('INVALID_PLAN', 'Only managed blob staging can be released');
            if (r.contentId && !/^sha256:[a-f0-9]{64}$/.test(r.contentId)) throw failure('INVALID_PLAN', 'Invalid staging content identity');
        }
        return plan;
    }

    submit(input) {
        if (this.#stopped) throw failure('STOPPED', 'Storage is stopping');
        // Validate identical retries against the receipt before consulting live
        // backend config: an offline backend cannot erase an accepted result.
        const prior = this.#ops.get(input?.id);
        if (prior) {
            if (prior.requestHash !== digest(input)) throw failure('IDEMPOTENCY_CONFLICT', 'Operation ID was reused with different input');
            return clone(prior);
        }
        const plan = this.validate(input);
        let op;
        try {
            op = this.#stored.index.transaction(() => {
                const seq = Number(this.#meta.get('head') || 0) + 1;
                const entry = { id: plan.id, owner: plan.owner, seq, requestHash: digest(input), plan,
                    state: 'pending', phase: 'prepare', attempts: 0, nextAt: 0,
                    createdAt: Date.now(), updatedAt: Date.now(), outcomes: [] };
                this.#ops.putSync(entry.id, entry);
                this.#meta.putSync('head', seq);
                return entry;
            });
        } catch (error) {
            // A callback inside the transaction may have warmed a speculative
            // lookup. Never retain it when the transaction rolls back.
            this.#latestOperations = null;
            throw error;
        }
        // Receipt state is always read from LMDB. Only membership/order lives
        // in this lookup: completing an operation or adding one new receipt
        // must not force another full-ledger decode during reconciliation.
        this.#latestOperations?.set(op.owner, { id: op.id, seq: op.seq });
        this.#track(op);
        this.emit('changed', clone(op));
        this.#requested = true;
        queueMicrotask(() => this.#stored.detachedStorageWork(() => { if (!this.#stopped) this.drain().catch(error => this.emit('fault', error)); }));
        return clone(op);
    }

    get(id) { const op = this.#ops.get(id); return op ? clone(op) : null; }
    owner(id) { const owner = this.#owners.get(id); return owner ? clone(owner) : null; }
    async captureIngress(backend, key, contentId, file) {
        const owners = this.ownersAt(backend, key).filter(o => o.replicas.some(r => r.mirror !== false && r.kind !== 'directory' && r.backend === backend && r.key === key));
        if (!owners.length && !this.#captureAll) return null;
        if (owners.length > 1) throw failure('SHARED_REPLICA', 'An edit cannot choose between multiple logical owners of this file');
        const entry = this.#stored.index.transaction(() => {
            const seq = Number(this.#meta.get('ingress-head') || 0) + 1;
            const value = { cacheKey: `replica-ingress:${randomUUID()}`, owner: owners[0]?.owner || null, contentId,
                backend, key, seq, state: 'preparing', createdAt: Date.now() };
            this.#meta.putSync('ingress-head', seq); this.#ingress.putSync(value.cacheKey, value);
            return value;
        });
        try { await pipeline(createReadStream(file), this.#stored.cache.putStream(entry.cacheKey, { owner: entry.owner, contentId })); }
        catch (error) { await this.discardIngress(entry); throw error; }
        return entry;
    }
    commitIngress(entry) { if (entry) this.#ingress.putSync(entry.cacheKey, { ...entry, state: 'committed' }); }
    async discardIngress(entry) {
        if (!entry) return;
        if (this.#stillSourced(entry.cacheKey)) return;
        await this.#stored.cache.delete(entry.cacheKey);
        this.#ingress.removeSync(entry.cacheKey);
    }
    get hasIngress() { return this.#ingress.getKeysCount() > 0; }
    #pending(id, backend, key) {
        const op = this.get(id);
        return Object.assign(failure('OPERATION_PENDING', `Finish storage operation ${id} before changing this path`),
            { statusCode: 409, operationId: id, backend, key, state: op?.state });
    }
    assertIdleEndpoint(backend, key, { directory = false, except = null } = {}) {
        if (!directory) {
            for (const id of this.#touched.get(address({ backend, key })) || []) {
                if (id !== except) throw this.#pending(id, backend, key);
            }
            return;
        }
        const matches = r => r.backend === backend && (r.key === key || r.key.startsWith(`${key}/`));
        for (const value of this.#unfinished()) {
            if (value.id === except) continue;
            if ([...value.plan.replicas, ...value.outcomes, ...(value.base?.replicas || []), ...(value.plan.source ? [value.plan.source] : [])].some(matches)) {
                throw this.#pending(value.id, backend, key);
            }
        }
    }
    moveIngress(backend, from, toBackend, to, { directory = false } = {}) {
        for (const { key, value } of this.#ingress.getRange()) {
            if (value.backend === backend && (value.key === from || (directory && value.key.startsWith(`${from}/`)))) {
                this.#ingress.putSync(key, { ...value, backend: toBackend, key: to + value.key.slice(from.length) });
            }
        }
    }
    async abandonUnownedIngress(backend, key, { directory = false } = {}) {
        for (const { value } of this.#ingress.getRange()) {
            if (value.owner == null && value.backend === backend && (value.key === key || (directory && value.key.startsWith(`${key}/`)))) await this.discardIngress(value);
        }
    }
    sourceFor(owner, contentId, endpoints = []) {
        return [...this.#ingress.getRange()].map(r => r.value).filter(r => r.contentId === contentId
            && (r.owner === owner || (r.owner == null && endpoints.some(e => address(e) === address(r))))).sort((a, b) => b.seq - a.seq)[0] || null;
    }
    async finishUnmirroredIngress(entry) {
        return this.#stored.withStorageMutation(async () => {
            if ((await this.#inspect(entry))?.id !== entry.contentId) throw failure('SOURCE_CHANGED', 'The primary write has not been verified');
            for (const { value } of this.#ingress.getRange()) {
                if (value.owner == null && address(value) === address(entry) && value.seq <= entry.seq) await this.discardIngress(value);
            }
        });
    }
    async supersede(id, input) {
        const plan = this.validate(input);
        return this.#stored.withStorageMutation(async () => {
            const previous = this.get(id);
            if (!previous || previous.owner !== plan.owner || previous.plan.contentId === plan.contentId) throw failure('INVALID_SUPERSESSION', 'Only a newer content version of the same owner may supersede unfinished work');
            if (previous.state === 'complete') return this.submit(plan);
            if (previous.state === 'cancelled') {
                if (previous.supersededBy !== plan.id) throw failure('INVALID_SUPERSESSION', 'Operation already has a successor');
                return this.submit(plan);
            }
            const base = this.owner(plan.owner) || previous.base || { owner: plan.owner, replicas: [] };
            // Preserve exact ownership of any partial effects. Never assume a
            // pending outcome landed, or claim bytes changed by another writer.
            const replicas = new Map(base.replicas.map(r => [address(r), r]));
            for (const outcome of previous.outcomes) {
                const actual = await this.#inspect(outcome);
                if (actual && (outcome.kind === 'directory' || actual.id === outcome.contentId)) replicas.set(address(outcome), { ...outcome, state: 'verified' });
            }
            let accepted;
            this.#updateOwners(() => {
                this.#putOwner({ ...base, replicas: [...replicas.values()] });
                this.#save(previous, { state: 'cancelled', supersededBy: plan.id });
                accepted = this.submit(plan);
            });
            return accepted;
        });
    }
    async adopt(ownerId, endpoint) {
        return this.#stored.withStorageMutation(async () => {
            const owner = this.owner(ownerId);
            const replica = owner?.replicas.find(r => address(r) === address(endpoint));
            if (!replica || (await this.#inspect(replica))?.id !== replica.contentId) throw failure('TARGET_CHANGED', 'Cannot adopt an unknown or changed replica');
            replica.managed = true;
            this.#updateOwners(() => this.#putOwner(owner));
        });
    }
    async audit(id) {
        const owner = this.owner(id);
        const differences = [];
        for (const replica of owner?.replicas || []) {
            // Copy-only targets no longer in the current plan are historical
            // exports, not a continuing promise to overwrite external edits.
            // A content store has no external edits: a blob gone from it is
            // always a difference.
            if (replica.mirror === false && !this.#stored.getBackend(replica.backend)?.contentAddressed) continue;
            const current = await this.#observed(replica);
            if (!current || (replica.kind !== 'directory' && current.id !== replica.contentId)) {
                differences.push({ backend: replica.backend, key: replica.key, reason: current ? 'changed' : 'missing' });
            }
        }
        return differences;
    }
    owners(prefix = '') { return [...this.#owners.getRange()].map(r => clone(r.value)).filter(r => r.owner.startsWith(prefix)); }
    /** The ids of the owners under `prefix`, without reading their records. */
    ownerIds(prefix = '') {
        const ids = [];
        for (const key of this.#owners.getKeys(prefix ? { start: prefix } : {})) {
            if (!String(key).startsWith(prefix)) break;
            ids.push(key);
        }
        return ids;
    }
    /** Every ingress pin: bytes written through the API that no finished
     * operation has accounted for yet (`owner` is null for a file no owner
     * claimed when it was written). */
    ingress() { return [...this.#ingress.getRange()].map(r => clone(r.value)); }
    async recordRelocation(backend, from, to, { directory = false } = {}) {
        return this.#stored.withStorageMutation(async () => {
            const affected = r => r.backend === backend && (r.key === from || (directory && r.key.startsWith(`${from}/`)));
            const updates = [];
            for (const owner of this.owners()) {
                if (!owner.replicas.some(affected)) continue;
                if (this.list({ owner: owner.owner, active: true, limit: 1 }).operations.length) throw failure('OPERATION_PENDING', 'Finish the current replica operation before relocating its ownership');
                for (const replica of owner.replicas.filter(affected)) {
                    const key = to + replica.key.slice(from.length);
                    const current = await this.#inspect({ ...replica, key });
                    if (!current || (replica.kind !== 'directory' && current.id !== replica.contentId)) throw failure('TARGET_CHANGED', 'Relocation cannot be verified against the recorded byte version');
                    replica.key = key; replica.requestedKey = key;
                }
                updates.push(owner);
            }
            this.#updateOwners(() => { for (const owner of updates) this.#putOwner(owner); });
            this.moveIngress(backend, from, backend, to, { directory });
        });
    }
    list({ owner, limit = 100, after = 0, active = false } = {}) {
        const most = Math.min(1000, Math.max(1, limit));
        const wanted = r => (!owner || r.owner === owner) && r.seq > after;
        const head = this.#meta.get('head') || 0;
        if (!active) {
            const all = [...this.#ops.getRange()].map(r => r.value).filter(wanted).sort((a, b) => a.seq - b.seq);
            const operations = all.slice(0, most).map(clone);
            return { operations, next: all.length > operations.length ? operations.at(-1).seq : null, head };
        }
        // Unfinished work is tracked in seq order: read one page of it, and
        // one more row to know whether another page follows.
        const operations = [];
        let more = false;
        for (const [id, seq] of this.#live) {
            if (seq <= after) continue;
            const value = this.#ops.get(id);
            if (!value || terminal(value.state) || !wanted(value)) continue;
            if (operations.length === most) { more = true; break; }
            operations.push(clone(value));
        }
        return { operations, next: more ? operations.at(-1).seq : null, head };
    }
    // A placement saves its pending outcome before trying to write the key.
    // Read the live occupant under the same lock used to approve recovery.
    async #reviewConflict(op) {
        if (op.state !== 'blocked' || op.error?.code !== 'TARGET_CONFLICT') return null;
        const pending = op.outcomes.filter(r => r?.state === 'pending' && r.kind !== 'directory');
        if (pending.length !== 1) return { blockedBy: 'UNVERIFIED_TARGET' };
        const target = pending[0];
        const recorded = op.error.conflict;
        if (recorded && address(recorded) !== address(target)) return { blockedBy: 'TARGET_CHANGED' };
        const { backend, key } = target;
        const expected = recorded?.contentId ?? target.expected;
        const current = await this.#inspect(target);
        if (!expected || current?.id !== expected || expected === op.plan.contentId) {
            return { backend, key, blockedBy: 'TARGET_CHANGED' };
        }
        const conflict = { backend, key, contentId: current.id };
        if (this.#otherClaims(op, target)) conflict.blockedBy = 'SHARED_REPLICA';
        return conflict;
    }
    async inspectConflict(id) {
        return this.#stored.withStorageMutation(async () => {
            const op = this.get(id);
            return op ? this.#reviewConflict(op) : null;
        });
    }
    /** Approve setting aside exactly the reviewed file. The worker checks its
     * digest again while holding the storage mutation lock before moving it. */
    async keepBoth(id, { backend, key, contentId }) {
        const receipt = await this.#stored.withStorageMutation(async () => {
            const op = this.get(id);
            if (!op) throw failure('NOT_FOUND', 'Operation not found');
            if (op.setAside?.some(r => r.backend === backend && r.from === key && r.contentId === contentId)) return op;
            const conflict = await this.#reviewConflict(op);
            if (!conflict || conflict.blockedBy
                || conflict.backend !== backend || conflict.key !== key || conflict.contentId !== contentId) {
                throw failure('CONFLICT_CHANGED', 'Inspect the blocked operation again before keeping both files');
            }
            this.#save(op, { keepBoth: conflict, state: 'pending', nextAt: 0, error: null });
            return null;
        });
        if (receipt) return receipt;
        this.#requested = true;
        await this.drain();
        return this.get(id);
    }
    retry(id) {
        const op = this.get(id);
        if (!op) throw failure('NOT_FOUND', 'Operation not found');
        if (!terminal(op.state)) this.#save(op, { state: 'pending', nextAt: 0, error: null });
        this.#requested = true;
        return this.drain().then(() => this.get(id));
    }
    /** How many unfinished operations are in each state. */
    counts() { return { ...this.#counts }; }
    /** Run now the operations that are waiting out a retry delay and read or
     * write `backend`, for a caller that has just seen it answer. Returns how many. */
    retryBackend(backend) {
        let count = 0;
        for (const value of [...this.#unfinished()]) {
            if (value.state !== 'pending' || !(value.nextAt > Date.now())) continue;
            const plan = value.plan || {};
            if (plan.source?.backend !== backend && ![...(plan.replicas || []), ...(plan.release || [])].some(r => r.backend === backend)) continue;
            this.#save(clone(value), { nextAt: 0 });
            count++;
        }
        if (count) { this.#requested = true; this.drain().catch(error => this.emit('fault', error)); }
        return count;
    }
    /** Put every blocked operation back on the queue. Returns how many. */
    retryBlocked() {
        let count = 0;
        for (const value of [...this.#unfinished()]) {
            if (value.state !== 'blocked') continue;
            this.#save(clone(value), { state: 'pending', nextAt: 0, error: null });
            count++;
        }
        if (count) { this.#requested = true; this.drain().catch(error => this.emit('fault', error)); }
        return count;
    }
    /** Give up an unfinished copy. Only copy-only work can be given up: it
     * retires and releases nothing, so stopping it leaves every existing copy
     * where it is. A destination that never received the bytes loses its
     * placeholder location; the staged bytes go once another copy is known. */
    async cancel(id) {
        return this.#stored.withStorageMutation(async () => {
            const op = this.get(id);
            if (!op) throw failure('NOT_FOUND', 'Operation not found');
            if (terminal(op.state)) return op;
            if (op.plan.release?.length || op.plan.replicas.some(r => r.mirror !== false)) throw failure('UNSUPPORTED_CANCEL', 'Only copies can be cancelled; change the storage policy instead');
            await this.#abandon(op);
            return op;
        });
    }
    async #abandon(op) {
        this.#save(op, { state: 'cancelled', phase: 'cancelled' });
        const pending = op.plan.replicas.filter((r, i) => op.outcomes[i]?.state !== 'verified');
        const kept = this.#stored.forgetPendingReplicas(op.plan.contentId, pending);
        if (op.stageKey) await this.#stored.cache.delete(op.stageKey);
        if (op.plan.sourceCacheKey && kept && !this.#stillSourced(op.plan.sourceCacheKey)) await this.#stored.cache.delete(op.plan.sourceCacheKey);
    }
    /** A backend was removed for good. Unfinished work that reads from it or
     * writes to it is cancelled and owners stop claiming replicas on it, so
     * nothing keeps asking for a backend that will not come back. Returns how
     * many owners changed. */
    async forgetBackend(name) {
        return this.#stored.withStorageMutation(async () => {
            for (const value of [...this.#unfinished()]) {
                if ([...value.plan.replicas, ...(value.plan.source ? [value.plan.source] : [])].some(r => r.backend === name)) await this.#abandon(clone(value));
            }
            const changed = this.owners().filter(owner => owner.replicas.some(r => r.backend === name));
            this.#updateOwners(() => {
                for (const owner of changed) this.#putOwner({ ...owner, replicas: owner.replicas.filter(r => r.backend !== name) });
            });
            return changed.length;
        });
    }
    /** Cancel every blocked copy. Returns how many. */
    async cancelBlocked() {
        let count = 0;
        for (const value of [...this.#unfinished()]) {
            if (value.state !== 'blocked' || value.plan.release?.length || value.plan.replicas.some(r => r.mirror !== false)) continue;
            await this.cancel(value.id);
            if (++count % 32 === 0) await yieldToIO();
        }
        return count;
    }
    async stop() {
        this.#stopped = true;
        clearInterval(this.#timer);
        await this.#running;
    }
    releaseExecutor() {
        this.#stored.index.transaction(() => {
            if (this.#meta.get('executor')?.token === this.#lease.token) this.#meta.removeSync('executor');
        });
        if (this.#lockFd != null) { closeSync(this.#lockFd); this.#lockFd = null; }
    }
    async drain() {
        if (this.#stopped) return;
        if (this.#running) return this.#running;
        this.#running = (async () => {
            do { this.#requested = false; await this.#drain(); } while (this.#requested && !this.#stopped);
        })();
        try { await this.#running; } finally { this.#running = null; }
    }
    async #drain() {
        if (this.#stopped) return;
        // A crash before a physical write may leave an unacknowledged ingress
        // pin. Retain uncertainty while the backend is unavailable; otherwise
        // reclaim only an old preparation that did not become the live file.
        await this.#stored.withStorageMutation(async () => {
            for (const { value } of this.#ingress.getRange()) {
                if (value.state !== 'preparing' || Date.now() - value.createdAt < 3600_000) continue;
                try {
                    if ((await this.#inspect(value))?.id === value.contentId) this.commitIngress(value);
                    else await this.discardIngress(value);
                } catch { /* An unavailable or changing source is not proof of absence. */ }
            }
        });
        if (!this.#stopped) await this.#stored.resumePendingMoves();
        const blockedOwners = new Set();
        const transfers = new Set(), busy = new Map();
        const held = op => op.plan.replicas.flatMap(r => [`backend:${r.backend}`, address(r)]);
        const room = op => op.plan.replicas.every(r => (busy.get(`backend:${r.backend}`) || 0) < (this.#stored.getBackend(r.backend)?.uploadConcurrency || 1)
            && !busy.get(address(r)));
        let visited = 0;
        for (const id of [...this.#live.keys()]) {
            // Awaiting an already-resolved promise only drains microtasks. A
            // large backoff backlog must still let sockets and timers run.
            if (++visited % 32 === 0) await yieldToIO();
            if (this.#stopped) break;
            const op = this.get(id);
            if (!op) { this.#live.delete(id); continue; }
            if (terminal(op.state)) { await this.#cleanup(op); continue; }
            if (blockedOwners.has(op.owner)) continue;
            blockedOwners.add(op.owner);
            if (op.state === 'blocked' || op.nextAt > Date.now()) continue;
            const failed = error => {
                const attempts = op.attempts + 1;
                this.#save(op, { state: transient(error) ? 'pending' : 'blocked', attempts,
                    nextAt: transient(error) ? Date.now() + backoffMs(attempts) : 0,
                    keepBoth: null, error: { code: error.code || 'IO_ERROR', message: error.message, ...(error.conflict && { conflict: error.conflict }) } });
            };
            this.#save(op, { state: 'running', error: null });
            if (this.#transfers(op)) {
                // One transfer per destination key at a time, and no more per
                // backend than it asks for.
                while (transfers.size >= TRANSFERS || !room(op)) await Promise.race(transfers);
                for (const key of held(op)) busy.set(key, (busy.get(key) || 0) + 1);
                const transfer = this.#transfer(op).catch(failed).finally(() => {
                    transfers.delete(transfer);
                    for (const key of held(op)) busy.set(key, busy.get(key) - 1);
                });
                transfers.add(transfer);
                continue;
            }
            try { await this.#stored.withStorageMutation(() => this.#apply(op)); }
            catch (error) { failed(error); }
        }
        await Promise.all(transfers);
        if (!this.#stopped) await this.#stored.resumePendingMoves();
    }
    #save(op, patch) {
        Object.assign(op, patch, { updatedAt: Date.now() });
        this.#ops.putSync(op.id, op);
        this.#track(op);
        this.emit('changed', clone(op));
    }
    #transfers(op) {
        const { plan } = op;
        const remote = name => {
            const backend = this.#stored.getBackend(name);
            return backend?.type === 'remote' && backend.canWrite && typeof backend.createFrom === 'function';
        };
        return Boolean(plan.transportJob && plan.sourceCacheKey && plan.replicas.length && !plan.release?.length
            && plan.replicas.every(r => r.mirror === false && r.kind !== 'directory' && (r.onConflict || 'error') === 'error' && remote(r.backend)));
    }
    /** Copy pinned cache content to remote backends without holding a lock.
     * A key that already holds these bytes is the copy; one that holds other
     * bytes is a conflict. A new object counts once the row the backend
     * answers with carries the expected checksum. */
    async #transfer(op) {
        this.#assertOwnerActive(op);
        const sha256 = op.plan.contentId.slice(7);
        const info = await this.#stored.cache.getInfo(op.plan.sourceCacheKey);
        if (!info) throw failure('NO_SOURCE', 'The staged content of this copy is gone');
        const placed = [];
        for (const target of op.plan.replicas) {
            const backend = this.#backend(target.backend);
            // A content store answers for its own keys: same key, same bytes.
            const existing = backend.capabilities.blobs ? null : await this.#inspect(target);
            if (existing && existing.id !== op.plan.contentId) throw failure('TARGET_CONFLICT', `Destination ${target.backend}:${target.key} contains different bytes`);
            const row = existing?.stat || await backend.createFrom(target.key, info.path, { sha256 });
            // A backend that vouches for no checksum is read back.
            const created = existing ? null : this.#checked(backend, row) || (await this.#inspect(target))?.id.slice(7);
            if (!existing && created !== sha256) throw failure('VERIFY_FAILED', 'Destination verification failed');
            placed.push({ row, created: !existing });
        }
        await this.#stored.withStorageMutation(async () => {
            if (terminal(this.#ops.get(op.id)?.state)) return;
            this.#assertOwnerActive(op);
            const origin = `replica:${op.id}`;
            const outcomes = [];
            for (const [i, target] of op.plan.replicas.entries()) {
                await this.#stored.acknowledgeReplica(target.backend, target.key, op.plan.contentId, origin, placed[i].row);
                outcomes.push({ ...target, requestedKey: target.key, contentId: op.plan.contentId, state: 'verified', managed: placed[i].created, expected: null, replaces: null });
            }
            const base = this.owner(op.owner) || { owner: op.owner, replicas: [] };
            const kept = base.replicas.filter(r => !outcomes.some(n => address(n) === address(r))).map(r => ({ ...r, mirror: false }));
            this.#updateOwners(() => {
                this.#putOwner({ owner: op.owner, operationId: op.id, contentId: op.plan.contentId, replicas: [...kept, ...outcomes], updatedAt: Date.now() });
                Object.assign(op, { base, outcomes, state: 'complete', phase: 'complete', updatedAt: Date.now() });
                this.#ops.putSync(op.id, op);
            });
            this.#track(op);
            this.emit('changed', clone(op));
            await this.#cleanup(op);
        });
    }
    async #cleanup(op) {
        if (op.state === 'complete' && op.plan.ingressSeq) {
            const source = op.plan.ingressSource;
            for (const { value } of this.#ingress.getRange()) {
                if ((value.owner === op.owner || (value.owner == null && source && address(value) === address(source))) && value.seq <= op.plan.ingressSeq) await this.discardIngress(value);
            }
        }
        if (op.cleaned) return;
        let successor = op;
        const visited = new Set();
        while (successor?.state === 'cancelled' && successor.supersededBy && !visited.has(successor.id)) {
            visited.add(successor.id); successor = this.get(successor.supersededBy);
        }
        if (successor?.state !== 'complete') return;
        if (op.stageKey) await this.#stored.cache.delete(op.stageKey);
        if (op.plan.sourceCacheKey) {
            if (this.#stillSourced(op.plan.sourceCacheKey)) return;
            await this.#stored.cache.delete(op.plan.sourceCacheKey);
        }
        Object.assign(op, { cleaned: true });
        this.#ops.putSync(op.id, op);
        this.#track(op);
    }
    #backend(name) {
        const backend = this.#stored.getBackend(name);
        if (!backend) throw failure('BACKEND_UNAVAILABLE', `Backend ${name} is unavailable`, true);
        return backend;
    }
    /** The SHA-256 a remote itself vouches for in a row: recorded with an
     * upload it checked (S3) or computed by the service from the bytes it
     * holds (Drive). */
    #checked(backend, row) {
        return backend.type === 'remote' ? (row?.sha256 || row?.checksums?.sha256 || null) : null;
    }
    /** What a finished replica holds, without a request per object: a remote
     * answers from the index its listings and change feed keep, a local file
     * from its recorded checksum while it is unchanged on disk. */
    async #observed(replica) {
        const backend = this.#backend(replica.backend);
        if (backend.type !== 'remote' || replica.kind === 'directory') return this.#inspect(replica);
        const meta = await this.#stored.stat(`${replica.backend}:${replica.key}`);
        const held = meta?.locations?.some(l => l.backend === replica.backend && l.key === replica.key && l.synced !== false);
        return held && meta.checksums?.sha256 ? { id: `sha256:${meta.checksums.sha256}` } : null;
    }
    async #reachable(backend) {
        if (typeof backend.verifyRoot !== 'function') return;
        // A local mount must be checked before every read: an unmounted share
        // looks like an empty folder. A remote that is down fails the request
        // itself, so its last answer is good for a moment.
        const remote = backend.type === 'remote';
        if (remote && Date.now() - (this.#alive.get(backend.name) || 0) < ALIVE_MS) return;
        if (!(await backend.verifyRoot()).ok) { this.#alive.delete(backend.name); throw failure('BACKEND_UNAVAILABLE', `Backend ${backend.name} is offline`, true); }
        if (remote) this.#alive.set(backend.name, Date.now());
    }
    async #inspect(endpoint) {
        const backend = this.#backend(endpoint.backend);
        await this.#reachable(backend);
        const stat = endpoint.kind === 'directory' ? await backend.statContainer(endpoint.key) : await backend.stat(endpoint.key);
        if (!stat) return null;
        if (endpoint.kind === 'directory') return { kind: 'directory' };
        // A remote vouches for its row, a content store for its address, and
        // a local file that is still the one that was hashed (same size, time
        // and inode) for its recorded checksum. Anything else is read.
        const checked = this.#checked(backend, stat)
            || (await backend.contentFile?.(endpoint.key))?.sha256
            || this.#stored.recordedChecksum(endpoint.backend, endpoint.key, stat);
        if (checked) return { id: `sha256:${checked}`, stat };
        const input = await backend.get(endpoint.key, { stream: true });
        if (!input) throw failure('SOURCE_CHANGED', `Cannot read ${endpoint.backend}:${endpoint.key}`, true);
        const hash = createHash('sha256');
        for await (const chunk of Buffer.isBuffer(input) ? Readable.from([input]) : input) hash.update(chunk);
        const after = await backend.stat(endpoint.key);
        if (!after || ['size', 'modified', 'ino', 'dev', 'id'].some(k => stat[k] !== after[k])) throw failure('SOURCE_CHANGED', `File changed while reading ${endpoint.key}`, true);
        return { id: `sha256:${hash.digest('hex')}`, stat: after };
    }
    /** Hold the bytes of this operation under its own cache key until it is
     * finished. Content the workspace already keeps by its digest (an ingress
     * pin, a blob of the content store) is entered without copying it; a
     * file anywhere else is copied in and hashed on the way. */
    async #stage(op) {
        const stageKey = `replica-operation:${op.id}`;
        const expected = (op.plan.contentId || op.base?.contentId)?.slice(7);
        const cache = this.#stored.cache;
        // The hash the cache computed as the bytes came in.
        const digest = info => info?.sha256;
        let info = await cache.getInfo(stageKey);
        if (info) {
            if (digest(info) !== expected) throw failure('STAGING_CORRUPT', 'Recovery content failed verification');
            this.#save(op, { stageKey });
            return info;
        }
        const entered = async wrong => {
            info = await cache.getInfo(stageKey);
            if (digest(info) !== expected) { await cache.delete(stageKey); throw wrong; }
            this.#save(op, { stageKey, phase: 'place' });
            return info;
        };
        if (op.plan.sourceCacheKey) {
            if (!await cache.alias(stageKey, op.plan.sourceCacheKey, { operation: op.id })) throw failure('NO_SOURCE', 'The staged content of this operation is gone');
            return entered(failure('STAGING_CORRUPT', 'Transfer source failed checksum verification'));
        }
        const planned = op.plan.source || op.base?.replicas?.find(r => r.kind !== 'directory');
        if (!planned) throw failure('NO_SOURCE', 'No recoverable byte source was supplied');
        // The planned source may be a copy this operation has already given a
        // new key. The bytes are then read from a destination it has verified;
        // they are hashed on the way in like any other source.
        let source = planned, backend, before;
        for (const candidate of [planned, ...op.outcomes.filter(o => o?.state === 'verified' && o.kind !== 'directory')]) {
            backend = this.#backend(candidate.backend);
            if (typeof backend.verifyRoot === 'function' && !(await backend.verifyRoot()).ok) {
                if (candidate === planned) throw failure('BACKEND_UNAVAILABLE', `Backend ${candidate.backend} is offline`, true);
                continue;
            }
            before = await backend.stat(candidate.key);
            if (before) { source = candidate; break; }
        }
        if (!before) throw failure('SOURCE_MISSING', `Source ${planned.backend}:${planned.key} is missing`);
        const changed = failure('SOURCE_CHANGED', 'Source no longer contains the accepted content version');
        const blob = await backend.contentFile?.(source.key);
        if (blob) {
            if (blob.sha256 !== expected) throw changed;
            if (await cache.link(stageKey, blob.file, blob, { operation: op.id })) return entered(changed);
        }
        const input = await backend.get(source.key, { stream: true });
        if (!input) throw failure('SOURCE_MISSING', 'Source is unreadable');
        const hash = createHash('sha256');
        const tap = new Transform({ transform(chunk, encoding, done) { hash.update(chunk); done(null, chunk); } });
        await pipeline(Buffer.isBuffer(input) ? Readable.from([input]) : input, tap, cache.putStream(stageKey, { operation: op.id }));
        const after = await backend.stat(source.key);
        if (hash.digest('hex') !== expected || !after || ['size', 'modified', 'ino', 'dev', 'id'].some(k => before[k] !== after[k])) {
            await cache.delete(stageKey);
            throw changed;
        }
        info = await cache.getInfo(stageKey);
        this.#save(op, { stageKey, phase: 'place' });
        return info;
    }
    /** A copy this owner manages on the same backend, with these bytes, under
     * a key the plan no longer asks for, is given the new key instead of
     * being written again and then removed: a rename on a disk, a copy inside
     * the bucket or a reparent on a remote. Returns `{ row }` for the copy
     * that was moved (`row` is what a remote answered with), null when none
     * was; `left` collects the addresses that are empty now. */
    async #relocate(op, outcome, origin, left) {
        const kept = r => [...op.plan.replicas, ...(op.plan.preserve || [])].some(p => address(p) === address(r));
        const remote = this.#backend(outcome.backend).type === 'remote';
        for (const old of op.base.replicas) {
            if (old.backend !== outcome.backend || old.kind === 'directory' || old.mirror === false || !old.managed) continue;
            if (old.contentId !== op.plan.contentId || kept(old) || this.#otherClaims(op, old)) continue;
            // A remote checks the bytes at the old key as part of its rename.
            if (!remote && (await this.#inspect(old))?.id !== op.plan.contentId) continue;
            const moved = await this.#stored.renameObject(old.backend, old.key, outcome.key, { ifMatch: op.plan.contentId.slice(7), origin });
            if (!moved.ok) continue;
            left.add(address(old));
            return { row: moved.row || null };
        }
        return null;
    }
    /** A managed copy that holds neither the version this owner last wrote
     * there nor the one being written was edited there while the owner changed
     * elsewhere. Both versions are kept: the one found moves beside itself as
     * `name (conflict <date>).ext`, where it is indexed as a file of its own,
     * and the key is free for the version being written. */
    async #setAside(op, target, current) {
        const backend = this.#backend(target.backend);
        const dot = target.key.lastIndexOf('.');
        const split = dot > target.key.lastIndexOf('/') + 1 ? dot : target.key.length;
        const stamp = new Date().toISOString().slice(0, 10);
        let key, n = 1;
        do { key = `${target.key.slice(0, split)} (conflict ${stamp}${n > 1 ? ` ${n}` : ''})${target.key.slice(split)}`; n++; } while (await backend.stat(key) || this.#touched.has(address({ backend: target.backend, key })));
        const moved = await this.#stored.renameObject(target.backend, target.key, key, { ifMatch: current.id.slice(7), origin: `replica:${op.id}` });
        if (!moved.ok) throw failure('TARGET_CHANGED', `A managed replica changed since its last verified version and could not be set aside (${moved.reason})`);
        const entry = { backend: target.backend, from: target.key, key, contentId: current.id };
        this.#save(op, { setAside: [...(op.setAside || []), entry] });
        this.emit('conflict', { owner: op.owner, operation: op.id, ...entry });
    }
    /** Put the staged file at a key of a remote. `found` is an older version
     * this owner may replace: it goes to the backend's trash first, so the
     * upload itself only ever creates. */
    async #upload(backend, outcome, source, found, op) {
        if (found) {
            const gone = await this.#stored.removeObject(outcome.backend, outcome.key, { ifMatch: found.id.slice(7), origin: `replica:${op.id}` });
            if (!gone.ok) return gone;
        }
        try { return { ok: true, row: await backend.createFrom(outcome.key, source, { sha256: op.plan.contentId.slice(7) }) }; }
        catch (error) {
            if (error.code === 'EEXIST') return { ok: false, reason: 'precondition-failed' };
            throw error;
        }
    }
    #otherClaims(op, endpoint) {
        const wanted = address(endpoint);
        for (const value of this.ownersAt(endpoint.backend, endpoint.key)) {
            if (value.owner !== op.owner && value.replicas.some(r => address(r) === wanted)) return true;
        }
        for (const id of this.#claimed.get(wanted) || []) if (id !== op.id) return true;
        return false;
    }
    async #apply(op) {
        this.#assertOwnerActive(op);
        if (!op.base) this.#save(op, { base: this.owner(op.owner) || { owner: op.owner, replicas: [] } });
        // The bytes are staged when the first destination needs them, and the
        // pin then stays for the rest of the operation, also after
        // workspace:data is released or the original is moved externally. A
        // pass that finds every destination in place stages nothing.
        let info = null;
        const staged = async () => info ??= await this.#stage(op);
        // Addresses whose copy this pass moved to another key.
        const left = new Set();
        for (let i = 0; i < op.plan.replicas.length; i++) {
            this.#assertOwnerActive(op);
            const target = op.plan.replicas[i];
            let outcome = op.outcomes[i];
            const backend = this.#backend(target.backend);
            // What the destination holds, when this pass has just looked, and
            // the row a remote answered an upload with.
            let seen, row = null;
            if (!outcome) {
                const previous = op.base.replicas.find(r => r.backend === target.backend && (r.requestedKey || r.key) === target.key);
                const resolved = previous && target.onConflict === 'rename' ? { ...target, key: previous.key } : target;
                let current = await this.#inspect(resolved);
                if (previous?.managed && current?.id && current.id !== previous.contentId && current.id !== op.plan.contentId) {
                    await this.#setAside(op, resolved, current);
                    current = null;
                }
                outcome = { ...resolved, requestedKey: target.key, contentId: op.plan.contentId || null, state: 'pending',
                    managed: Boolean(previous?.managed || !current || target.adopt === true
                        || this.ownersAt(target.backend, target.key).some(owner => owner.replicas.some(r => r.managed && address(r) === address(target)))),
                    expected: current?.id || null,
                    // An owned, verified old version is an update, not a name
                    // collision. Persist its version before any replacement.
                    replaces: previous?.managed && previous.mirror !== false && this.capabilities(target.backend).overwrite
                        ? previous.contentId : null };
                if (current?.id && current.id !== op.plan.contentId && current.id !== outcome.replaces && target.onConflict === 'rename') {
                    let n = 1;
                    const dot = target.key.lastIndexOf('.');
                    const split = dot > target.key.lastIndexOf('/') ? dot : target.key.length;
                    do { outcome.key = `${target.key.slice(0, split)}-${n++}${target.key.slice(split)}`; } while (await backend.stat(outcome.key));
                    outcome.expected = null;
                    outcome.managed = true;
                    seen = null;
                } else seen = current;
                op.outcomes[i] = outcome;
                this.#save(op, { outcomes: op.outcomes });
            }
            if (target.kind === 'directory') {
                this.#assertOwnerActive(op);
                await this.#stored.ensureDirectory(target.backend, outcome.key);
            } else {
                let found = seen !== undefined ? seen : await this.#inspect(outcome);
                if (found?.id !== op.plan.contentId) {
                    if (found && found.id !== outcome.replaces && target.onConflict !== 'overwrite') {
                        const conflict = { backend: outcome.backend, key: outcome.key, contentId: found.id };
                        if (!op.keepBoth || address(op.keepBoth) !== address(outcome) || op.keepBoth.contentId !== found.id) {
                            throw Object.assign(failure('TARGET_CONFLICT', `Destination ${outcome.backend}:${outcome.key} contains different bytes`), { conflict });
                        }
                        if (this.#otherClaims(op, outcome)) throw failure('SHARED_REPLICA', 'Another owner still needs the existing file');
                        await staged();
                        await this.#setAside(op, outcome, found);
                        this.#save(op, { keepBoth: null });
                        found = null;
                    }
                    if (found && this.#otherClaims(op, outcome) && found.id !== op.plan.contentId) throw failure('SHARED_REPLICA', 'Another owner or pending operation still needs this byte version');
                    if (found && found.id !== outcome.expected) throw failure('TARGET_CHANGED', 'Destination changed after the plan was accepted');
                    if (!found && outcome.expected && outcome.state !== 'pending') throw failure('TARGET_CHANGED', 'A previously completed destination disappeared');
                    this.#assertOwnerActive(op);
                    const origin = `replica:${op.id}`;
                    const relocated = found ? null : await this.#relocate(op, outcome, origin, left);
                    if (relocated) row = relocated.row;
                    else {
                        const { path: source } = await staged();
                        const res = backend.config.driver === 'cas'
                            ? await this.#stored.put(source, { backends: [outcome.backend], key: outcome.key, origin })
                            : backend.type === 'remote' ? await this.#upload(backend, outcome, source, found, op)
                                : await this.#stored.writeObject(outcome.backend, outcome.key, source, {
                                    sha256: op.plan.contentId.slice(7),
                                    ...(found ? { ifMatch: found.id.slice(7) } : { ifNoneMatch: '*' }),
                                    origin,
                                });
                        if (!res?.ok) throw failure(res?.reason || 'WRITE_FAILED', `Replica write failed: ${res?.reason || 'unknown'}`);
                        row = res.row || null;
                    }
                    const verified = (row && this.#checked(backend, row)) || (await this.#inspect(outcome))?.id.slice(7);
                    if (verified !== op.plan.contentId.slice(7)) throw failure('VERIFY_FAILED', 'Destination verification failed');
                }
            }
            if (target.kind !== 'directory') await this.#stored.acknowledgeReplica(outcome.backend, outcome.key, op.plan.contentId, `replica:${op.id}`, row);
            outcome.state = 'verified';
            this.#save(op, { outcomes: op.outcomes });
        }
        this.#save(op, { phase: 'retire' });
        let retired = false;
        for (const old of op.base.replicas) {
            this.#assertOwnerActive(op);
            if (op.outcomes.some(r => address(r) === address(old)) || (op.plan.preserve || []).some(r => address(r) === address(old)) || old.mirror === false || !old.managed || this.#otherClaims(op, old)) continue;
            if (old.kind === 'directory') {
                // Only empty owned directories may be retired. Unknown children
                // are never swept into a policy's recursive deletion.
                await this.#stored.removeEmptyDirectory(old.backend, old.key);
                continue;
            }
            // A copy this pass moved to its new key left nothing behind.
            if (left.has(address(old))) continue;
            const found = await this.#inspect(old);
            if (!found) continue;
            if (found.id !== old.contentId) throw failure('TARGET_CHANGED', 'The replica to remove has been edited');
            if (!this.capabilities(old.backend).retire) throw failure('RECOVERY_UNAVAILABLE', 'Recoverable removal is unavailable');
            const res = await this.#stored.removeObject(old.backend, old.key, { ifMatch: old.contentId.slice(7), origin: `replica:${op.id}` });
            if (!res?.ok) throw failure(res?.reason || 'REMOVE_FAILED', 'Replica retirement failed');
            retired = true;
        }
        // Verify ALL destinations again before releasing a single staging
        // location. Presence in the index, or a queued upload, is insufficient.
        // With nothing retired and nothing to release, each destination was
        // verified when it was placed and no other copy depends on it.
        const fileOutcomes = op.outcomes.filter(r => r.kind !== 'directory');
        if (retired || op.plan.release?.length) for (const target of fileOutcomes) {
            if ((await this.#inspect(target))?.id !== op.plan.contentId) throw failure('VERIFY_FAILED', 'A destination changed before completion');
        }
        if (fileOutcomes.length) for (const loc of op.plan.release || []) {
            this.#assertOwnerActive(op);
            if (this.#otherClaims(op, loc)) continue;
            const current = await this.#stored.stat(`${loc.backend}:${loc.key}`);
            if (current && current.id !== (loc.contentId || op.plan.contentId)) throw failure('SOURCE_CHANGED', 'Staging identity changed');
            if (current) {
                const result = await this.#stored.deleteByUrl(`stored://${loc.backend}/${loc.key}`);
                if (!result.ok) throw failure('RELEASE_FAILED', 'Staging release failed', true);
            }
        }
        const preserved = op.base.replicas.filter(r => (r.mirror === false || (op.plan.preserve || []).some(p => address(p) === address(r)))
            && !op.outcomes.some(n => address(n) === address(r)) && !(op.plan.release || []).some(n => address(n) === address(r))).map(r => ({ ...r, mirror: false }));
        const owner = { owner: op.owner, operationId: op.id, contentId: op.plan.contentId || op.base.contentId,
            replicas: [...preserved, ...op.outcomes], updatedAt: Date.now() };
        this.#updateOwners(() => {
            this.#putOwner(owner);
            Object.assign(op, { state: 'complete', phase: 'complete', updatedAt: Date.now() });
            this.#ops.putSync(op.id, op);
        });
        this.#track(op);
        this.emit('changed', clone(op));
        await this.#cleanup(op);
    }
}
