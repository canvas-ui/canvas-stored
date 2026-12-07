import fs from 'fs-extra';
import { promises as fsp } from 'fs';
import path from 'path';
import { pathToFileURL } from 'url';
import chokidar from 'chokidar';
import picomatch from 'picomatch';
import Debug from 'debug';
import StorageBackend from '../StorageBackend.js';
import { checksumFile } from '../../utils/checksum.js';
import { detectMimeType } from '../../utils/mime.js';
import { detectMountSync } from '../../utils/mount.js';

const debug = Debug('stored:backend:file');

// Per-backend staging dir for streaming puts. Lives inside the backend root so
// temp files share a filesystem with their final destination (cheap rename /
// hardlink), and is always excluded from the watcher. `config.tempDir`
// (relative to the root, or absolute) relocates it — a mirror keeps all of
// its state under one hidden directory.
const TMP_DIR = '.stored-tmp';
// The staging dir, and the `.stored-tmp-<rand>` siblings placement falls back
// to when the staging dir is on another mount (see #finish).
const TMP_IGNORE = /(^|[/\\])\.stored-tmp(-[^/\\]*)?([/\\]|$)/;

export default class FileBackend extends StorageBackend {
    #root;
    #tempDir;
    #tempRel = null;
    #watcher = null;
    #watchEpoch = 0;
    #rootReady;
    #ignored;
    #ignoreMatcher = null;
    #defaultAlgorithms = ['sha256'];
    #remote = false;
    #transport = null;
    #mountSource = null;

    constructor(name, config = {}) {
        super(name, config);
        if (!config.root) throw new Error('FileBackend requires root path');
        this.#root = path.resolve(config.root);
        this.#tempDir = config.tempDir ? path.resolve(this.#root, String(config.tempDir)) : path.join(this.#root, TMP_DIR);
        const tempRel = path.relative(this.#root, this.#tempDir).split(path.sep).join('/');
        this.#tempRel = tempRel && !tempRel.startsWith('..') && !path.isAbsolute(tempRel) ? tempRel : null;
        this.#ignored = config.ignored || null;
        this.#ignoreMatcher = this.#buildIgnoreMatcher(this.#ignored);
        this.#defaultAlgorithms = config.algorithms || ['sha256'];
        this.type = 'local';
        // Managed stores (workspace:home/data) own their directory and may
        // create it. External mounts (createRoot:false) must NOT: silently
        // creating an empty dir at an unmounted mountpoint makes an absent
        // drive indistinguishable from an empty one — verifyRoot() + the
        // resync liveness gate rely on the root being genuinely missing.
        // A stat/mkdir on an unresponsive NAS can block the whole Node thread.
        // Registration stays synchronous; filesystem users await readiness.
        this.#rootReady = config.createRoot !== false ? fs.ensureDir(this.#root) : Promise.resolve();
        // Keep registration fire-and-forget safe. ready()/operations still
        // observe and propagate the original failure.
        this.#rootReady.catch(() => {});

        // Network mount detection. A CIFS/NFS share reached through a POSIX path
        // is indistinguishable from local disk to every fs call we make, so the
        // kernel mount table is the only honest source. Explicit config always
        // wins — detection only fills the gaps (and is a no-op off Linux).
        const detected = detectMountSync(this.#root);
        this.#remote = config.remote ?? detected.remote;
        this.#transport = config.transport ?? detected.transport;
        this.#mountSource = config.mountSource ?? detected.source;

        debug(`FileBackend "${name}" initialized at ${this.#root}${this.#remote ? ` (remote, ${this.#transport || 'unknown transport'})` : ''}`);
    }

    get root() { return this.#root; }
    get tempDir() { return this.#tempDir; }
    get watching() { return !!this.#watcher; }
    static getCapabilities(config = {}) {
        return { ...super.getCapabilities(config), canEnumerate: true, paths: true, mutableContainers: config.readOnly !== true, upload: config.readOnly !== true, trash: config.readOnly !== true };
    }
    get remote() { return this.#remote; }
    get transport() { return this.#transport; }
    get mountSource() { return this.#mountSource; }
    ready() { return this.#rootReady; }

    /**
     * Absolute on-disk path for `key`. Public because cross-backend copy/move
     * needs it to detect a shared filesystem (same `dev` ⇒ rename instead of a
     * byte-for-byte stream copy) — callers outside stored should still address
     * bytes via `stored://<backend>/<key>`.
     */
    resolveKeyPath(key) { return this.#resolvePath(key); }

    // One matcher shared by watch(), list() and (via list) scan(), so exclusion
    // patterns behave identically live and on resync. Accepts glob strings,
    // RegExps and predicate functions (rel-path based, '/'-separated). Chokidar
    // v4+ dropped glob support in `ignored`, hence the picomatch bridge.
    #buildIgnoreMatcher(patterns) {
        if (!patterns) return null;
        const list = (Array.isArray(patterns) ? patterns : [patterns]).filter(Boolean);
        if (list.length === 0) return null;

        const globs = [];
        const regexes = [];
        const fns = [];
        for (const pattern of list) {
            if (typeof pattern === 'string') {
                globs.push(pattern);
                // "**/node_modules/**" should also prune the directory itself so
                // enumeration/watch never descends into it.
                if (pattern.endsWith('/**')) globs.push(pattern.slice(0, -3));
            } else if (pattern instanceof RegExp) {
                regexes.push(pattern);
            } else if (typeof pattern === 'function') {
                fns.push(pattern);
            }
        }
        const globMatch = globs.length > 0 ? picomatch(globs, { dot: true }) : null;
        return (relPath) => {
            const rel = String(relPath).split(path.sep).join('/');
            if (rel === '' || rel === '.') return false;
            if (globMatch && globMatch(rel)) return true;
            if (regexes.some((re) => re.test(rel))) return true;
            if (fns.some((fn) => fn(rel))) return true;
            return false;
        };
    }

    #isIgnored(relPath) {
        if (this.#isTempPath(relPath)) return true;
        return this.#ignoreMatcher ? this.#ignoreMatcher(relPath) : false;
    }

    /**
     * Would this relative key be excluded from watch/list/scan? Public so a
     * write API can refuse a key the index would never see (a dotfile pushed
     * by a device would otherwise land on disk invisibly).
     */
    isIgnored(relPath) { return this.#isIgnored(relPath); }

    // The staging dir (default or configured) never counts as content.
    #isTempPath(relPath) {
        const rel = String(relPath).split(path.sep).join('/');
        if (TMP_IGNORE.test(rel)) return true;
        return !!this.#tempRel && (rel === this.#tempRel || rel.startsWith(`${this.#tempRel}/`));
    }

    // Truthful server-side location. Consumers decide whether to surface a local
    // path to clients (it leaks the server fs layout); stored:// is the address.
    nativeUrl(key) { return pathToFileURL(this.#resolvePath(key)).href; }

    /**
     * Liveness gate for resync: is the root present, a directory, and the same
     * filesystem it was when the mount was configured? `expected` is the fsid
     * snapshot ({ dev, ino }) recorded at mount creation (falls back to
     * config.fsid). An absent mountpoint or a dev mismatch means the backend
     * must go offline — a scan would read "empty", not "deleted".
     * @returns {Promise<{ok: boolean, reason?: string, fsid: {dev:number, ino:number}|null}>}
     */
    async verifyRoot(expected = null) {
        const snapshot = expected || this.config.fsid || null;
        let stats;
        try {
            await this.ready();
            stats = await fs.stat(this.#root);
        } catch {
            return { ok: false, reason: 'root-missing', fsid: null };
        }
        if (!stats.isDirectory()) return { ok: false, reason: 'root-not-directory', fsid: null };
        const fsid = { dev: stats.dev, ino: stats.ino };
        if (snapshot?.dev != null && Number(snapshot.dev) !== stats.dev) {
            return { ok: false, reason: 'filesystem-changed', fsid };
        }
        if (snapshot?.ino != null && Number(snapshot.ino) !== stats.ino) {
            return { ok: false, reason: 'root-replaced', fsid };
        }
        // `config.marker` ({ file, id }) binds the folder to whoever keeps
        // history about it: an empty directory standing in for an unmounted
        // drive, or another folder at the same path, does not carry the id.
        const marker = this.config.marker;
        if (marker?.file) {
            let found = null;
            try { found = (await fs.readFile(path.join(this.#root, marker.file), 'utf8')).trim(); } catch { /* absent */ }
            if (found !== String(marker.id)) return { ok: false, reason: found == null ? 'marker-missing' : 'marker-mismatch', fsid };
        }
        return { ok: true, fsid };
    }

    // ─────────────────────────────────────────────────────────────────────────
    // CRUD Operations
    // ─────────────────────────────────────────────────────────────────────────

    #resolvePath(key) { return path.join(this.#root, key); }

    // Resolve a key to an absolute path, refusing anything that escapes the
    // backend root (path traversal) or targets the root itself. Used by the
    // container (directory) mutation ops.
    #safeResolve(key) {
        const target = path.resolve(this.#root, String(key || ''));
        const rel = path.relative(this.#root, target);
        if (rel === '' || rel.startsWith('..') || path.isAbsolute(rel)) {
            throw new Error(`Path escapes backend root: ${key}`);
        }
        return target;
    }

    // ── Container (directory) ops — only meaningful for a real filesystem, so
    // they live on the file driver (StorageBackend throws by default). Watched
    // backends reflect the byte changes; empty directories are surfaced by the
    // caller (Workspace) inserting a tree node.
    async createContainer(key) {
        await this.ready();
        const dir = this.#safeResolve(key);
        await fs.ensureDir(dir);
        debug(`MKDIR ${key}`);
        return { key };
    }

    async deleteContainer(key) {
        await this.ready();
        const dir = this.#safeResolve(key);
        if (!await fs.pathExists(dir)) return false;
        await fs.remove(dir);
        debug(`RMDIR ${key}`);
        return true;
    }

    async removeEmptyContainer(key) {
        await this.ready();
        const dir = await this.#trashTarget(key);
        try { await fs.rmdir(dir); return { removed: true }; }
        catch (error) {
            if (error.code === 'ENOENT') return { removed: false };
            // Preserve unindexed and independently owned children.
            if (error.code === 'ENOTEMPTY' || error.code === 'EEXIST') return { removed: false, reason: 'not-empty' };
            throw error;
        }
    }

    async statContainer(key) {
        await this.ready();
        const target = await this.#trashTarget(key);
        try { const stat = await fs.lstat(target); return stat.isDirectory() ? { kind: 'directory', dev: stat.dev, ino: stat.ino } : null; }
        catch (error) { if (error.code === 'ENOENT') return null; throw error; }
    }

    #trashPath(id) {
        if (!/^[a-f0-9-]{36}$/.test(id)) throw new Error('Invalid trash item id');
        return path.join(this.#tempDir, 'trash', id);
    }

    async #trashTarget(key) {
        const target = this.#safeResolve(key);
        // Never traverse a symlink when deleting or restoring an original path.
        let current = this.#root;
        for (const part of path.relative(this.#root, target).split(path.sep)) {
            current = path.join(current, part);
            const stat = await fs.lstat(current).catch(error => {
                if (error.code === 'ENOENT') return null;
                throw error;
            });
            if (stat?.isSymbolicLink()) throw new Error('Trash paths cannot traverse symbolic links');
        }
        return target;
    }

    async trashContainer(key, id) {
        await this.ready();
        const source = await this.#trashTarget(key);
        if (!(await fs.lstat(source)).isDirectory()) throw new Error('Trash source is not a directory');
        const destination = this.#trashPath(id);
        await fs.ensureDir(path.dirname(destination));
        // EXDEV fails safely with the source intact (a custom staging directory
        // on another volume must not trigger copy-and-delete of a live tree).
        await fs.rename(source, destination);
        await this.#syncDirectory(path.dirname(source));
        await this.#syncDirectory(path.dirname(destination));
    }

    async trashFile(key, id) {
        await this.ready();
        const source = await this.#trashTarget(key);
        if (!(await fs.lstat(source)).isFile()) throw new Error('Trash source is not a regular file');
        const destination = this.#trashPath(id);
        await fs.ensureDir(path.dirname(destination));
        await fs.rename(source, destination);
        await this.#syncDirectory(path.dirname(source));
        await this.#syncDirectory(path.dirname(destination));
        return { checksums: await checksumFile(destination, ['sha256']) };
    }

    async validateTrashTarget(key) { await this.#trashTarget(key); }

    async hasTrashedDirectory(id) { return fs.pathExists(this.#trashPath(id)); }
    async dropTrashedDirectory(id) { await fs.remove(this.#trashPath(id)); }

    async restoreTrashedDirectory(id, key) {
        await this.ready();
        const destination = await this.#trashTarget(key);
        if (await fs.pathExists(destination)) return { ok: false, reason: 'target-exists' };
        if (!await this.hasTrashedDirectory(id)) return { ok: false, reason: 'not-found' };
        await fs.ensureDir(path.dirname(destination));
        await fs.move(this.#trashPath(id), destination, { overwrite: false });
        return { ok: true };
    }

    async renameContainer(fromKey, toKey) {
        await this.ready();
        const from = this.#safeResolve(fromKey);
        const to = this.#safeResolve(toKey);
        if (!await fs.pathExists(from)) throw new Error(`Container not found: ${fromKey}`);
        await fs.ensureDir(path.dirname(to));
        await fs.move(from, to, { overwrite: false });
        debug(`MV ${fromKey} -> ${toKey}`);
        return { from: fromKey, to: toKey };
    }

    // A fresh staging path inside the backend root (same filesystem as every
    // destination, so the final step is always one rename(2)).
    async #stagingPath() {
        await fs.ensureDir(this.#tempDir);
        return path.join(this.#tempDir, `${Date.now()}-${process.pid}-${Math.random().toString(16).slice(2)}`);
    }

    async #syncDirectory(directory) {
        for (let current = directory;; current = path.dirname(current)) {
            const handle = await fsp.open(current, 'r');
            try { await handle.sync(); } finally { await handle.close(); }
            if (current === this.#root || !current.startsWith(`${this.#root}${path.sep}`)) break;
        }
    }

    // Every placement ends with rename(2) over the destination: a reader sees
    // either the previous bytes or the complete new ones, never a partial
    // file. Retention uses independent inodes because external writers may
    // keep modifying a displaced inode through an open handle.
    //
    // The staging dir normally shares the destination's filesystem, but a
    // configured `tempDir` can sit on another mount (a container's /state next
    // to /data; bind mounts of one disk still refuse rename across them). Then
    // the bytes take one more hop: a `.stored-tmp-<rand>` sibling of the
    // destination — same directory, same mount by construction — and the
    // rename from there. Siblings are ignored by the watcher/scan like the dir.
    async #finish(tmp, dest) {
        const handle = await fsp.open(tmp, 'r');
        try { await handle.sync(); } finally { await handle.close(); }
        try {
            await fs.rename(tmp, dest);
            await this.#syncDirectory(path.dirname(dest));
            return;
        } catch (err) {
            if (err.code !== 'EXDEV') throw err;
        }
        const sibling = path.join(path.dirname(dest), `${TMP_DIR}-${process.pid}-${Math.random().toString(16).slice(2)}`);
        try {
            await fs.copyFile(tmp, sibling);
            const handle = await fsp.open(sibling, 'r');
            try { await handle.sync(); } finally { await handle.close(); }
            await fs.rename(sibling, dest);
            await this.#syncDirectory(path.dirname(dest));
        } finally {
            await fs.remove(sibling).catch(() => {});
        }
    }

    async put(key, data) {
        await this.ready();
        const filePath = this.#resolvePath(key);
        await fs.ensureDir(path.dirname(filePath));
        const tmp = await this.#stagingPath();
        try {
            const fh = await fsp.open(tmp, 'w');
            try { await fh.writeFile(data); await fh.sync(); } finally { await fh.close(); }
            await this.#finish(tmp, filePath);
        } finally {
            await fs.remove(tmp).catch(() => {});
        }
        const stats = await fs.stat(filePath);
        debug(`PUT ${key} (${stats.size} bytes)`);
        return { key, size: stats.size };
    }

    // Clone to a separate inode before publishing. The input may be an
    // immutable cache pin; writable files must never share its inode.
    async commit(key, srcPath) {
        await this.ready();
        const dest = this.#resolvePath(key);
        await fs.ensureDir(path.dirname(dest));
        const tmp = await this.#stagingPath();
        try {
            await fs.copyFile(srcPath, tmp, fs.constants.COPYFILE_FICLONE);
            await this.#finish(tmp, dest);
        } finally {
            await fs.remove(tmp).catch(() => {});
        }
        const stats = await fs.stat(dest);
        debug(`COMMIT ${key} (${stats.size} bytes)`);
        return { key, size: stats.size };
    }

    // Create-only placement: link(2) fails with EEXIST even for an unindexed
    // file, directory or dangling symlink. Never use rename-over for this path.
    // `owned`: srcPath is the caller's private file, removed after this call,
    // so it is linked into place itself; otherwise (or across filesystems) a
    // copy gets its own inode first.
    async createFrom(key, srcPath, { owned = false } = {}) {
        await this.ready();
        const dest = this.#resolvePath(key);
        await fs.ensureDir(path.dirname(dest));
        if (owned) {
            const handle = await fsp.open(srcPath, 'r');
            try { await handle.sync(); } finally { await handle.close(); }
            try {
                await fs.link(srcPath, dest);
                await this.#syncDirectory(path.dirname(dest));
                const stat = await this.stat(key);
                if (!stat) throw new Error(`Upload destination disappeared: ${key}`);
                return stat;
            } catch (error) {
                if (error.code !== 'EXDEV') throw error;
            }
        }
        const sibling = path.join(path.dirname(dest), `${TMP_DIR}-${process.pid}-${Math.random().toString(16).slice(2)}`);
        try {
            await fs.copyFile(srcPath, sibling, fs.constants.COPYFILE_FICLONE);
            const handle = await fsp.open(sibling, 'r');
            try { await handle.sync(); } finally { await handle.close(); }
            await fs.link(sibling, dest);
            await this.#syncDirectory(path.dirname(dest));
        } finally {
            await fs.remove(sibling).catch(() => {});
        }
        const stat = await this.stat(key);
        if (!stat) throw new Error(`Upload destination disappeared: ${key}`);
        return stat;
    }

    // ── Retention ─────────────────────────────────────────────────────────
    //
    // Bytes an overwrite or delete is about to displace are kept for a while
    // under `<tempDir>/retained/<sha256>` (Stored decides when; the window is
    // its config). Reflink or copy gives each version an independent inode.

    get retainDir() { return path.join(this.#tempDir, 'retained'); }
    retainedPath(sha256) { return path.join(this.retainDir, String(sha256).toLowerCase()); }

    async retain(key, sha256) {
        const src = this.#resolvePath(key);
        if (!sha256 || !await fs.pathExists(src)) return null;
        const dest = this.retainedPath(sha256);
        const existing = await fs.stat(dest).catch(() => null);
        if (existing) {
            if ((await checksumFile(dest, ['sha256'])).sha256 !== sha256) throw new Error('Retained content failed verification');
            return { path: dest, size: existing.size, existing: true };
        }
        await fs.ensureDir(this.retainDir);
        // A network-share writer can keep an inode open and modify it in
        // place. A hardlink is therefore not a recoverable version.
        const tmp = await this.#stagingPath();
        try {
            await fs.copyFile(src, tmp, fs.constants.COPYFILE_FICLONE);
            const checksums = await checksumFile(tmp, ['sha256']);
            if (checksums.sha256 !== sha256) throw Object.assign(new Error('File changed before retention'), { code: 'SOURCE_CHANGED' });
            const handle = await fsp.open(tmp, 'r');
            try { await handle.sync(); } finally { await handle.close(); }
            await fs.rename(tmp, dest);
            await this.#syncDirectory(path.dirname(dest));
        } finally { await fs.remove(tmp).catch(() => {}); }
        const stats = await fs.stat(dest);
        debug(`RETAIN ${key} → ${sha256.slice(0, 12)} (${stats.size} bytes)`);
        return { path: dest, size: stats.size, existing: false };
    }

    async dropRetained(sha256) {
        const dest = this.retainedPath(sha256);
        if (!await fs.pathExists(dest)) return false;
        await fs.remove(dest);
        return true;
    }

    /**
     * Move an already-existing file at `srcPath` to `key` on this backend via a
     * single `rename(2)` — no bytes cross userspace, so a 10GB file moves in
     * microseconds instead of minutes. Only valid within one filesystem: throws
     * EXDEV otherwise, which callers treat as "fall back to a stream copy".
     */
    async renameFrom(key, srcPath) {
        await this.ready();
        const dest = this.#resolvePath(key);
        await fs.ensureDir(path.dirname(dest));
        await fs.rename(srcPath, dest);
        const stats = await fs.stat(dest);
        debug(`RENAME ${srcPath} -> ${key} (${stats.size} bytes)`);
        return { key, size: stats.size, modified: stats.mtimeMs, dev: stats.dev, ino: stats.ino };
    }

    async get(key, options = {}) {
        await this.ready();
        const filePath = this.#resolvePath(key);
        if (!await fs.pathExists(filePath)) return null;
        return options.stream ? fs.createReadStream(filePath) : fs.readFile(filePath);
    }

    // Ranged read for HTTP Range/streaming. `end` is inclusive (matches HTTP
    // Range and createReadStream). Null on miss → caller falls back to full read.
    async getRange(key, { start, end }) {
        await this.ready();
        const filePath = this.#resolvePath(key);
        if (!await fs.pathExists(filePath)) return null;
        return fs.createReadStream(filePath, { start, end });
    }

    async delete(key) {
        await this.ready();
        const filePath = this.#resolvePath(key);
        if (!await fs.pathExists(filePath)) return false;
        await fs.remove(filePath);
        debug(`DELETE ${key}`);
        await this.pruneEmptyParents(key);
        return true;
    }

    /**
     * Remove the now-empty directories above `key`, stopping at the first one
     * that still has entries and never touching the root or the staging dir.
     * Directories are not objects — a mirror deletes a folder file by file —
     * so without this a hub keeps every emptied folder as a shell forever.
     * `rmdir(2)` refuses a non-empty dir, so a concurrent write is safe.
     */
    async pruneEmptyParents(key) {
        let rel = path.posix.dirname(String(key).split(path.sep).join('/'));
        while (rel && rel !== '.' && rel !== '/') {
            if (this.isDirectoryProtected?.(rel)) return;
            if (this.#isTempPath(rel) || (this.#tempRel && this.#tempRel.startsWith(`${rel}/`))) return;
            const dir = this.#resolvePath(rel);
            if (dir === this.#root) return;
            try { await fs.rmdir(dir); } catch { return; }
            debug(`RMDIR (empty) ${rel}`);
            rel = path.posix.dirname(rel);
        }
    }

    /**
     * Set the modification time of `key` (ms since epoch, Date, or ISO
     * string). A mirror pulls a file with the hub's mtime so both sides agree
     * on "when" without a second hash.
     */
    async utimes(key, mtime) {
        await this.ready();
        const filePath = this.#resolvePath(key);
        const when = mtime instanceof Date ? mtime : new Date(typeof mtime === 'string' ? Date.parse(mtime) : Number(mtime));
        if (Number.isNaN(when.getTime())) throw new Error(`Invalid mtime: ${mtime}`);
        await fs.utimes(filePath, when, when);
        return { key, modified: when.getTime() };
    }

    async stat(key) {
        await this.ready();
        const filePath = this.#resolvePath(key);
        let stats;
        try { stats = await fs.stat(filePath); } catch (error) {
            if (error.code === 'ENOENT' || error.code === 'ENOTDIR') return null;
            throw error;
        }
        if (!stats.isFile()) return null;
        // dev/ino feed rename matching (same inode at a new path) and the
        // liveness checks — stored keeps them in location metadata.
        return { key, size: stats.size, modified: stats.mtimeMs, created: stats.birthtimeMs, dev: stats.dev, ino: stats.ino };
    }

    // `onError(relPath, err)` (optional): an unreadable directory (EACCES, I/O)
    // is reported and skipped instead of aborting the walk — one denied subtree
    // must not kill (or worse, truncate) a whole-mount enumeration.
    async *list(options = {}) {
        await this.ready();
        const { prefix = '', recursive = true, onError = null } = options;
        const searchPath = this.#resolvePath(prefix);

        let entries;
        try {
            entries = await fs.readdir(searchPath, { withFileTypes: true });
        } catch (err) {
            if (typeof onError === 'function') { onError(prefix, err); return; }
            throw err;
        }
        for (const entry of entries) {
            const relativePath = path.join(prefix, entry.name);
            if (this.#isIgnored(relativePath)) continue;
            if (entry.isFile()) {
                try {
                    const stat = await this.stat(relativePath);
                    if (stat) yield stat;
                } catch (error) {
                    if (typeof onError !== 'function') throw error;
                    onError(relativePath, error);
                }
            } else if (entry.isDirectory() && recursive) {
                yield* this.list({ ...options, prefix: relativePath });
            }
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Watch & Scan
    // ─────────────────────────────────────────────────────────────────────────

    async watch() {
        if (this.#watcher) return true;

        // inotify does not cross the wire: on cifs/nfs the kernel only reports
        // changes made through THIS client, so a watched share silently misses
        // everything another machine writes — worse than not watching, because
        // it looks live. Polling is the only correct option and it is expensive
        // on a large share, so it must be asked for explicitly.
        if (this.#remote && this.config.usePolling !== true) {
            debug(`Refusing to watch remote backend "${this.name}" (${this.#transport || 'unknown transport'}) without usePolling — use scan()/resync instead`);
            this.emit('backend:state', {
                backend: this.name,
                watching: false,
                remote: true,
                transport: this.#transport,
                reason: 'remote-watch-requires-polling',
            });
            return false;
        }

        const epoch = this.#watchEpoch;
        await this.ready();
        if (epoch !== this.#watchEpoch) return false;
        if (this.#watcher) return true;

        // `stabilityThreshold`: how long a file must stop growing before it is
        // hashed (a mirror bumps it — a multi-GB copy from a USB stick must
        // not be hashed mid-write). `followSymlinks`: chokidar's default is
        // true; a mirror turns it off so a symlink into /etc is never synced.
        const stabilityMs = Number(this.config.stabilityThreshold) > 0 ? Number(this.config.stabilityThreshold) : 200;
        const watchOpts = {
            persistent: true,
            ignoreInitial: true,
            awaitWriteFinish: {
                stabilityThreshold: stabilityMs,
                pollInterval: 50,
            },
            ...(this.config.followSymlinks != null ? { followSymlinks: this.config.followSymlinks !== false } : {}),
        };
        // Opt-in polling (the only way to see other clients' writes on a network
        // mount). Deliberately slow by default: each tick stats every watched
        // file, which on a NAS is real traffic.
        if (this.config.usePolling === true) {
            watchOpts.usePolling = true;
            watchOpts.interval = this.config.pollInterval ?? 30000;
            watchOpts.binaryInterval = this.config.pollInterval ?? 30000;
        }
        // Chokidar hands us absolute paths; route them through the shared
        // rel-path matcher so watch and list/scan agree on exclusions.
        watchOpts.ignored = (p) => {
            if (TMP_IGNORE.test(p)) return true;
            const rel = path.relative(this.#root, p);
            if (!rel || rel.startsWith('..')) return false;
            return this.#isIgnored(rel);
        };

        this.#watcher = chokidar.watch(this.#root, watchOpts);

        const toKey = p => path.relative(this.#root, p);

        this.#watcher
            .on('add', p => this.#emitFileEvent('file:add', p))
            .on('change', p => this.#emitFileEvent('file:change', p))
            .on('unlink', p => {
                this.emit('file:unlink', { backend: this.name, key: toKey(p), path: p });
            })
            // chokidar (v4 and v5) with followSymlinks:false loses a directory
            // that is created and populated before its own watch is set up
            // (`cp -r`, unzip, a clone): no add for the files, no watch on the
            // dir, so later edits and deletes in it are invisible too. Every
            // addDir schedules a walk that adopts what chokidar missed.
            .on('addDir', p => this.#scheduleHeal(p, stabilityMs))
            .on('error', err => this.emit('error', err));

        debug(`Watching ${this.#root}`);
        return true;
    }

    async #emitFileEvent(event, p) {
        const key = path.relative(this.#root, p);
        const [checksums, mimeType, stats] = await Promise.all([
            checksumFile(p, this.#defaultAlgorithms).catch(() => null),
            detectMimeType(p).catch(() => null),
            fs.stat(p).catch(() => null),
        ]);
        if (!stats) return;   // gone again before we could hash it; unlink follows
        this.emit(event, { backend: this.name, key, path: p, checksums, mimeType, size: stats.size, modified: stats.mtimeMs, dev: stats.dev, ino: stats.ino });
    }

    // Walk `dir` once the burst that created it has settled and compare the
    // disk against what chokidar tracks: an untracked subdirectory is handed
    // to the watcher (it then watches it, silently — ignoreInitial), an
    // untracked file is announced as if the watcher had seen it. A file still
    // being written (mtime inside the stability window) defers one more round.
    #scheduleHeal(dir, stabilityMs, attempt = 0) {
        const timer = setTimeout(() => {
            this.#healSubtree(dir, stabilityMs, attempt).catch((err) => debug(`heal ${dir} failed: ${err.message}`));
        }, stabilityMs + 250);
        timer.unref?.();
    }

    async #healSubtree(dir, stabilityMs, attempt) {
        const watcher = this.#watcher;
        if (!watcher) return;
        const watched = watcher.getWatched();
        const tracked = (parent, name) => Array.isArray(watched[parent]) && watched[parent].includes(name);
        let unsettled = false;
        const walk = async (d) => {
            let entries;
            try { entries = await fs.readdir(d, { withFileTypes: true }); } catch { return; }
            for (const entry of entries) {
                const full = path.join(d, entry.name);
                const rel = path.relative(this.#root, full);
                if (this.#isIgnored(rel)) continue;
                if (entry.isDirectory()) {
                    if (!tracked(d, entry.name)) { debug(`heal: adopting directory ${rel}`); watcher.add(full); }
                    await walk(full);
                } else if (entry.isFile() && !tracked(d, entry.name)) {
                    const stats = await fs.stat(full).catch(() => null);
                    if (!stats) continue;
                    if (Date.now() - stats.mtimeMs < stabilityMs) { unsettled = true; continue; }
                    debug(`heal: adopting file ${rel}`);
                    await this.#emitFileEvent('file:add', full);
                }
            }
        };
        await walk(dir);
        if (unsettled && attempt < 5) this.#scheduleHeal(dir, stabilityMs, attempt + 1);
    }

    /**
     * Full-snapshot scan. Returns { files, complete, errors } — a diff against
     * the previous state may only run on a completed snapshot:
     *   - root liveness is verified first; a missing/replaced root yields
     *     complete:false and NO rows (absent mount ≠ empty mount)
     *   - unreadable directories are recorded in errors.dirs and skipped; their
     *     prior entries must be carried forward by the differ, not deleted
     *   - files that fail to hash keep a row (checksums:null) and are recorded
     *     in errors.files: present-but-unverified, never "deleted"
     */
    async scan(options = {}) {
        const algorithms = options.algorithms || this.#defaultAlgorithms;
        // Optional skip-hash predicate: (key, { size, mtime }) => { checksums, mimeType } | null.
        // When it returns a cached descriptor the (expensive) file read is skipped.
        const known = typeof options.knownChecksums === 'function' ? options.knownChecksums : null;
        // Optional streaming consumer: awaited per file as soon as its checksums
        // are ready, so large scans (a whole photo archive on a network mount)
        // surface results incrementally instead of after the full walk.
        const onFile = typeof options.onFile === 'function' ? options.onFile : null;
        const results = [];
        const errors = { root: null, dirs: [], files: [] };
        debug(`Scanning ${this.#root}...`);
        this.emit('scan:start', { backend: this.name });

        const liveness = await this.verifyRoot(options.fsid || null);
        if (!liveness.ok) {
            errors.root = liveness.reason;
            debug(`Scan aborted: root ${liveness.reason}`);
            this.emit('scan:complete', { backend: this.name, count: 0, complete: false, errors });
            return { files: [], complete: false, errors, fsid: liveness.fsid };
        }

        const listOptions = {
            ...options,
            onError: (relPath, err) => errors.dirs.push({ prefix: relPath, code: err?.code || 'EUNKNOWN' }),
        };
        for await (const entry of this.list(listOptions)) {
            const cached = known ? known(entry.key, { size: entry.size, mtime: entry.modified, dev: entry.dev, ino: entry.ino }) : null;
            let checksums, mimeType;
            if (cached) {
                checksums = cached.checksums;
                mimeType = cached.mimeType ?? null;
            } else {
                const filePath = this.#resolvePath(entry.key);
                [checksums, mimeType] = await Promise.all([
                    checksumFile(filePath, algorithms).catch(() => null),
                    detectMimeType(filePath).catch(() => null),
                ]);
                if (!checksums) errors.files.push({ key: entry.key });
            }
            const row = { ...entry, checksums, mimeType, backend: this.name };
            results.push(row);
            if (onFile) await onFile(row);
        }

        const complete = errors.dirs.length === 0;
        this.emit('scan:complete', { backend: this.name, count: results.length, complete, errors });
        debug(`Scan complete: ${results.length} files (${complete ? 'full' : `partial — ${errors.dirs.length} unreadable dirs`})`);
        return { files: results, complete, errors, fsid: liveness.fsid };
    }

    /**
     * Cheap structural walk: directory keys + file count, honoring the shared
     * ignore matcher — readdir only, no stat/hash. Lets callers mirror the
     * folder skeleton (and size a progress bar) before the expensive scan.
     */
    async shape(prefix = '') {
        await this.ready();
        const dirs = [];
        let files = 0;
        const walk = async (rel) => {
            const entries = await fs.readdir(this.#resolvePath(rel), { withFileTypes: true }).catch(() => []);
            for (const entry of entries) {
                const relativePath = path.join(rel, entry.name);
                if (this.#isIgnored(relativePath)) continue;
                if (entry.isDirectory()) {
                    dirs.push(relativePath.split(path.sep).join('/'));
                    await walk(relativePath);
                } else if (entry.isFile()) {
                    files += 1;
                }
            }
        };
        await walk(prefix);
        return { dirs, files };
    }

    async stop() {
        this.#watchEpoch++;
        if (this.#watcher) {
            await this.#watcher.close();
            this.#watcher = null;
            debug(`Stopped watching ${this.#root}`);
        }
    }
}
