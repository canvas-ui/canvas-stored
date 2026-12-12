<p align="center">
  <img src="https://raw.githubusercontent.com/canvas-ai/.github/main/banners/canvas-banner_1200x480.jpg" alt="Canvas" width="100%" />
</p>

# StoreD

## Content store and working cache

Two stores keep bytes on local disk. Neither has an index beside its files, and
neither depends on a storage library: both are plain directories that `ls`,
`rsync` and a backup tool read as they are.

### Content store (`cas` driver)

```
<root>/
  aa/bb/<sha256>     one blob per file, named by the SHA-256 of its bytes
  manifest/          written by the workspace runtime (which document is which blob)
  .tmp/              writes in progress
```

The key of a blob is `aa/bb/<sha256>`, the same key an S3 bucket in `cas` mode
uses, so a local store and a bucket are copies of one another. A write goes to
`.tmp/`, is flushed, and is renamed into place: a file under `aa/bb/` is always
complete, and the same bytes written twice are one file. Deleting a key
unlinks its file. Reading a blob opens the file; it is not hashed again.

A stream or path given to `put()` with a content store among its targets is
written once: checksums and MIME sniffing run on the way in, extraction reads
the finished file, and the file is then renamed to its key. A finished file
handed over with `adopt: true` is moved in by rename. Other targets get their
own copies. A write that only reaches content stores is known by the content's
key, whatever `key` was passed; beside a target that keeps names, the name
applies to that target and the content store still gets the content's key.

Maintenance, all on request and never on a timer:

- `collectGarbage()` removes partial writes that have not been touched for a day.
- `verify()` reads every blob and compares it with its name. A blob that does
  not match is reported and left where it is.

The driver does not know which documents use a blob, so the caller decides
what leaves the store, and takes it out with
`stored.discardBlob(backend, key, { reason, keep })`:

- `reason: 'unreferenced'` for a blob no document names. It is deleted: the
  index is the authority on what the store holds, and bytes nothing names
  only accumulate.
- `reason: 'damaged'` for one that failed `verify()`. It is deleted too, unless
  `keep` is set and there is a retention window: the bytes then go to the
  backend's trash (`listTrash`) and expire with the window. They cannot be
  restored, since they are not the content the key names.
- An indexed blob emits `object:unlink` with origin `maintenance:<reason>`.
- `{ ok: false, reason: 'busy' }` when a transfer is using the blob.

### Working cache (`stored.cache`)

Bytes kept under a key the caller chooses: content waiting for an upload, the
staged content of a replica operation, thumbnails.

```
<root>/
  entries/<h[0:2]>/<h>.json       { key, file, sha256, size, time, metadata }   (h = SHA-256 of the key)
  entries/<h[0:2]>/<h>.<random>   the bytes `file` names
  .tmp/                           writes in progress
```

The record is the entry. It is replaced by one rename after its bytes are in
place, so a reader sees the old entry or the new one. Two keys with the same
bytes (`alias()`, `link()`) are hard links to one file, and the filesystem frees
the bytes when the last key is removed. `link()` shares a content store's file
the same way, without reading it.

- `collectGarbage()` removes bytes no record names and old partial writes.
- `verify()` reads every entry and removes those whose bytes are gone or differ.

Both `verify()` methods return `{ verifiedCount, verifiedSize, damaged: [keys] }`,
and both `collectGarbage()` methods `{ reclaimedCount, reclaimedSize }`.

### Stores written through cacache

A store that is still a [cacache](https://www.npmjs.com/package/cacache)
directory (`content-v2/`, `index-v5/`, `refs-v1/`) is converted when it is
opened: content files are renamed to their blob keys (the
keys themselves do not change), cache entries are re-entered by hard link, and
the old directories are removed. No bytes are copied, and the conversion can
be interrupted and run again.

## File backend readiness

`addBackend()` returns the backend immediately. Since 1.13, managed file roots
are prepared asynchronously so a slow NAS `mkdir`/`stat` cannot block Node's
event loop. Backend operations await this preparation. Code that accesses a
new root directly through `fs` must first `await backend.ready()`. Initialization
errors reject that promise. `createRoot: false` never creates a missing mount.

`mutationDiagnostics` reports the active physical operation and queue length.
An optional `onStall(report)` callback receives reports while an operation is
still pending; it never releases a lock or abandons a write. Cancellation of
`scan(name, { isCancelled })` throws `RESYNC_CANCELLED` before absence cleanup,
including scans that return no files.

## Backend Trash

With `retention: { days: 30 }`, deletions on a backend that keeps a trash
(`capabilities.trash`: a file backend, an S3 bucket connected as folders and
files, a Google Drive folder) record each original path in durable Trash
metadata. A file backend keeps the bytes in the local cache; a remote keeps
them on the service, out of every listing: S3 under
`<prefix>/.canvas-trash/<trash id>/<key>`, Drive in its own trash. `listTrash(backend, { cursor, limit })` returns
`{ items, cursor, retention }`; `restoreTrash(backend, id)` restores the recorded
path without overwriting an occupied destination. Identical bytes can back
multiple independent trash items, and overwritten versions are not listed as
new deletions. Legacy retained entries with missing original paths are imported
when listing Trash; recovery is limited to the path metadata still available.

`trashDirectory(backend, key)` moves an entire folder to the backend staging
directory's `trash/<id>`, preserving hidden/unindexed files and empty folders.
After folder restoration, callers must scan and project that backend into their
index (canvas-server does this automatically). Retention expiry removes Trash
records and their recovery data. Retention errors stop destructive mutations.

`discardTrash(backend, id)` permanently removes one Trash item without touching
its original live path. Directory contents are removed from private trash;
file blobs are released only after their last Trash/retained-version reference.
Deletion intent is durable, retries are idempotent, and discard serializes with
restore. A failed discard remains listed for retry and cannot be restored after
deletion has started.

## Overview

Cache-first blob storage with a content-addressable local cache, LMDB metadata index and pluggable backends. Local backends write immediately; remote backends are fed from the cache by a sync queue (disk copies on a worker thread, network drivers such as Google Drive committed in-process).

Used with canvas-server/synapsd to build virtual context trees over indexed data: checksum-based identity, multi-location replication, and `stored://` URLs as the canonical fetch form.

```
put(blob)  → stream hash → local backends (hardlink/rename) + remote (working cache → SyncQueue → backend.commit)
get(id)    → working cache → synced backend location → cache on read (buffers only)
```

Paths and streams are ingested without buffering the whole blob in memory (safe for 10GB+ files). Local-only puts never touch the cache; the cache + sync queue are used only when a remote backend is targeted.

## Index recovery

`Stored.open()` verifies an existing LMDB index before opening it. An unreadable
index or a native verifier crash quarantines the complete environment in a unique
sibling directory, `<index>.quarantine-<timestamp>-<suffix>/index`. The sibling
also contains `recovery.json` recording the original path, time and failure.
Startup logs the quarantine location and creates a fresh index. No quarantined
files are deleted automatically. Backend files and the separate cache stay in place.

Rescan each backend to rebuild byte metadata and location mappings. Verification
timeouts, permission errors and verifier-launch failures do not trigger quarantine.
If preserving the original environment fails, startup fails instead of replacing it.

The environment also holds operational sub-databases (pending moves, replica
ownership, sync state and trash records). These remain in quarantine; scanning
reconstructs the byte inventory, not pending operations or their history. Retain
the quarantined directory for recovery. Do not merge or replay its operations
against the fresh index automatically.

## Quick start

### Simple example
```js
import Stored from './src/index.js';

const stored = await Stored.open({ root: './.stored' });
stored.addBackend('fs:data', { driver: 'file', root: stored.dataPath });
```

### Backend configuration
```js
const stored = await Stored.open({
  root: './.stored',                    // → ./.stored/{index,cache,data}
  checksums: ['sha256'],                // sha256 is the default and the id/cache algorithm
  primaryChecksum: 'sha256',
});

stored.addBackend('fs:home', {
  driver: 'file',
  root: './home',                       // any path - not tied to .stored/data
  watch: true,
  ignored: /node_modules/,
});

stored.on('object:add', ({ kind, id, key }) => { /* index in synapsd */ });
stored.on('synced', ({ id, results }) => { /* remote write finished */ });

// `backends` is required - there is no implicit fan-out.
const res = await stored.put(Buffer.from('hello'), { key: 'docs/hello.txt', backends: ['fs:home'] });
const data = await stored.get(res.id);
await stored.getByUrl('stored://fs:home/docs/hello.txt');

await stored.stop();
```

### Drivers

| driver | type | notes |
|---|---|---|
| `file` | local | Any directory; chokidar watch, inode-based rename matching, container (folder) ops |
| `cas` | local | Content store: one plain file per blob at `aa/bb/<sha256>` |
| `gdrive` | remote | Google Drive folder subtree over OAuth refresh token — see below |
| `canvas` | remote | One backend of a workspace on a canvas hub, over the objects/sync protocol — see *Sync engine* below |
| `s3` | remote | S3-compatible bucket/prefix: reads, indexing, polling, conditional uploads, mirror target when connected as folders and files, content-addressed blobs in CAS mode |
| `http` | remote | Read-only `get` / `stat` |

Register additional drivers at runtime with `BackendManager.register(name, Class)` (`import BackendManager from 'canvas-stored/src/backends/BackendManager.js'`).

Drivers declare their features through `static getCapabilities(config)`. Use
`getBackendCapabilities(config)` (a named export from `canvas-stored`) to inspect
a stopped/unconfigured backend without opening it, or
`stored.getBackendCapabilities(name)` for the live instance, including runtime
mount detection. Unknown drivers report no supported operations.

`paths` means objects can keep a chosen folder/filename, including sub-folder
paths: file, Google Drive, S3 key prefixes and Canvas hub backends support it;
the content-addressed blob store and HTTP source do not. `mutableContainers`
separately reports real folder creation/rename/deletion, including empty folders
(file and Google Drive). `upload` reports create-only keyed uploads. Write
features honor `readOnly`. These are driver features; safe replication/retirement
capabilities remain available through `stored.replicas.capabilities(name)`.

### Google Drive backend

```js
stored.addBackend('gdrive:work', {
  driver: 'gdrive',
  clientId: '…apps.googleusercontent.com',   // OAuth client (Desktop/Web app) with the drive scope
  clientSecret: '…',
  refreshToken: '1//…',                      // offline-access grant (access_type=offline, prompt=consent)
  folderId: 'root',                          // subtree root; default = My Drive
  watch: true,                               // poll changes.list (pollInterval, default 60000 ms)
  permanentDelete: false,                    // default: removed files go to Drive's trash; true deletes them for good
});
```

- Keys are `/`-joined Drive *names* below the root folder. Duplicate siblings get a ` (<id-prefix>)` suffix, `/` in a name becomes `∕`. Native Google Docs/Sheets/Slides (no bytes) are skipped.
- `scan()` takes sha256/sha1/md5 straight from file metadata — no downloads unless you ask for an algorithm Drive doesn't serve.
- Writes go cache → SyncQueue → `commit(key, path)` (resumable upload, 8 MiB chunks, in-place update when the key exists). `commit` and `createFrom` declare the content type found in the file's first bytes, or the one of the key's extension. Reads (`get`, `getRange`) stream from the API.
- `watch()` emits `file:add|change|unlink` from the changes feed; renames/moves carry `ino = fileId`, so Stored's rename window rewrites the location in place instead of orphaning the document. The feed does not report what the driver itself uploaded, renamed, trashed or restored.
- `verifyRoot()` → `{ ok, reason: 'unauthorized' | 'root-missing' | 'unreachable' }` is the liveness gate (credentials + root folder).

A writable Drive backend without `permanentDelete` reports `recoverable` and
the `trash` capability. With a retention window, `stored.replicas.capabilities(name)`
then grants `retire` and `overwrite`, so a storage policy can keep a folder
mirrored in Drive.

- `rename(from, to, { ifMatch })` is one `files.update`: a new name, and a new
  parent folder when the folder changes. The file keeps its id, no bytes are
  transferred and missing folders are created. An occupied `to` fails with
  `TARGET_EXISTS`, a `from` whose SHA-256 is not `ifMatch` with
  `PRECONDITION_FAILED`, a missing `from` with `NOT_FOUND`, and the file
  stays where it was. Drive has no conditional update, so the bytes and the
  destination are checked with a request right before the update. The
  update's answer names the bytes the file holds afterwards; when they are
  not the ones that were checked, the file is moved back and the rename fails
  with `PRECONDITION_FAILED`. The returned row is the file as the update
  answered it (`size`, `modified`, `sha256`).
- `trashFile(key, id)` moves the file into Drive's own trash and writes the
  trash entry id into its `canvasTrashId` app property. A file in the trash
  appears in no listing, scan or lookup.
- `hasTrashedDirectory(id)`, `restoreTrashedDirectory(id, key)` and
  `dropTrashedDirectory(id)` find the file again by that property. A restore
  takes it out of the trash, clears the property and gives it the name and
  folder of `key`; a folder that no longer exists is created. It is refused
  while something else has that name. A drop deletes the file permanently.
- A file someone takes out of the trash in Drive itself is an ordinary file
  again. The change feed reports it as a new file, and the feed or the next
  listing removes the property, so the trash entry no longer finds it, even
  when it is trashed again later.
- Drive empties its trash after 30 days, whatever the retention window says.
  App properties belong to the OAuth client that wrote them: a backend
  reconnected with another client id does not find files trashed before.
- Without a retention window, or with `permanentDelete`, the backend takes
  copies only. `delete()` still trashes unless `permanentDelete` is set.

### S3-compatible backend

```js
stored.addBackend('s3:accounting', {
  driver: 's3',
  bucket: 'accounting',                       // an existing bucket, unless createBucket is set
  prefix: 'Augmentd/Accounting',               // optional scope within the bucket
  endpoint: 'https://s3.example.com',          // omit for Amazon S3
  region: 'us-east-1',                        // use the region configured by your provider
  forcePathStyle: true,                       // default true with a custom endpoint
  accessKeyId: process.env.S3_ACCESS_KEY_ID,
  secretAccessKey: process.env.S3_SECRET_ACCESS_KEY,
  // sessionToken: process.env.S3_SESSION_TOKEN, // optional temporary credentials
  readOnly: false,
  // createBucket: true,                      // create the bucket when it does not exist
  watch: false,                              // opt in to full-list polling
  pollInterval: 60000,                        // milliseconds, minimum 5000
});
```

Uses the AWS SDK v3 with Signature V4. Amazon S3 uses its regional endpoint;
MinIO, Garage, RustFS and Ceph RGW use their HTTP(S) endpoint, configured region
and usually path-style addressing. The driver requires explicit credentials;
it never falls back to the server's ambient IAM credentials. Canvas workspace
settings expose the same connection fields and redact stored secrets. Rotating
credentials is supported; changing a workspace backend's bucket, prefix or
endpoint requires a new backend to preserve existing locations and pending plans.

`verifyRoot()` lists one key under the prefix to learn whether the bucket
answers. With `createBucket: true` a bucket that does not exist is created by
that check: `CreateBucket` in the configured `region`, with a
`LocationConstraint` for every region other than `us-east-1`. A bucket this
account already owns counts as created. Without the option a missing bucket is
reported as `{ ok: false, reason: 'NoSuchBucket' }`. An upload to a CAS backend
does not run the check first, so call `verifyRoot()` once before the first
write to a bucket that may not exist.

- `get`, streaming/ranged reads, `stat`, paginated `list`, `shape`, `scan`, and
  optional `watch`/`poll` are implemented. Directory nodes come from object keys;
  empty directory markers and folder mutations are not supported.
- `put` and streaming `createFrom`/`commit` use conditional `If-None-Match: *`
  writes with a content MD5. Existing keys are never overwritten. Single PUT
  uploads to a chosen key are limited to **5 GiB**; larger uploads fail before
  publication.
- `mode` is `'path'` (default) or `'cas'` and is fixed for a backend. A path
  backend holds objects under chosen keys and behaves as described above. A CAS
  backend holds content-addressed blobs only: `stored.put(blob, { backends:
  ['data', 's3:name'] })` without a `key` writes the blob to the local store
  and queues an upload to `<prefix>/<aa>/<bb>/<sha256>`: the configured
  prefix is the blob root. `stored.copy(id, { to: 's3:name' })` lands on the
  same key whatever `key` was asked for. The same key always holds the same bytes, so these
  writes are unconditional, an existing object recorded with that checksum is
  reused, and blobs above 64 MiB are sent as a multipart upload with a content
  MD5 per part (no 5 GiB limit). A key that does not end in the file's SHA-256
  is refused. A new blob costs one HEAD and one PUT. A CAS backend lists nothing (`canEnumerate`, `paths` and
  `upload` are false, `blobs` is true) and a scan never removes its index
  locations.
- `usage({ onProgress })` returns `{ bytes, objects }` for every current object
  under the prefix, in both modes (manifest files included), at one LIST request per
  1000 objects. Noncurrent versions and unfinished multipart uploads are billed
  by the provider and are in no object listing, so they are not counted.
- Each driver instance probes once whether the endpoint checks
  `x-amz-checksum-sha256`: it must refuse a wrong value and report the right
  one back (`verifyWrites()` returns this as `sha256`). If so, an upload sends
  the file's SHA-256 for the endpoint to check, reusing the checksum the caller
  passes (`createFrom(key, file, { sha256 })`, which `Stored` does), so the
  file is not hashed again. Otherwise the file is read once for a Content-MD5
  and its SHA-256, which must equal the expected one. Multipart
  parts always carry an MD5, because a multipart SHA-256 is not the file's.
  Either way the object's SHA-256 is recorded as user metadata
  (`x-amz-meta-sha256`). `stat()` returns it as `sha256`, and the replica executor accepts it as the verified content
  identity, so an upload is not downloaded again to verify it. A scan does
  not read this metadata: another tool can carry it onto other bytes.
- File uploads (`createFrom`) run on a worker thread owned by the backend
  (`src/backends/s3/upload-worker.js`), started on the first upload and stopped
  with the backend: hashing, request signing, TLS and the file stream stay off
  the calling thread. Uploads and copies to either mode are placed by the
  replica executor six at a time, without the storage mutation lock, so other
  writes are not queued behind a transfer. A new object costs one HEAD and one
  PUT in both modes.
- A CAS backend keeps files beside its blobs under `<prefix>/manifest/`: the
  manifest that says what each blob is called and where it is filed, and the
  script that restores from it. `putManifestFile(name, file)` replaces a file
  of that name, `listManifestFiles()`, `getManifestFile(name)` and
  `deleteManifestFile(name)` do the rest. The owner of the index writes them;
  the driver only stores them.
- A path-mode backend that may delete (`permanentDelete` not false) reports
  `recoverable` and the `trash` capability. With a retention window,
  `stored.replicas.capabilities(name)` then grants `retire` and `overwrite`, so
  a storage policy can keep a folder mirrored in the bucket:
  - `rename(from, to, { ifMatch })` is a CopyObject with `CopySourceIfMatch`
    followed by a delete of the source, so no bytes pass through the driver.
    An occupied `to` fails with `TARGET_EXISTS`, a `from` whose SHA-256 is not
    `ifMatch` with `PRECONDITION_FAILED`, a missing `from` with `NOT_FOUND`;
    none of them changes anything. Through `stored.renameObject` a rename costs
    two HEADs, the copy and the delete.
  - `trashFile(key, id)` moves the object to `.canvas-trash/<id>/<key>` under
    the prefix. Keys under `.canvas-trash/` are refused by every other call
    and left out of listings and scans. `restoreTrashedDirectory(id, key)`
    copies it back unless the key is taken, `dropTrashedDirectory(id)` deletes
    it for good, and the retention sweep drops entries whose window ended.
  - A copy inside the bucket is one request and therefore limited to 5 GiB,
    like a path-mode upload. Larger objects cannot be renamed or trashed by
    the service and block the operation that needs it.
  - A CAS backend and a bucket without delete rights take copies only.
- Before allowing writes, each new driver instance tests conditional creation
  on a random key under `<prefix>/.canvas-probe/`, checks the original bytes,
  and deletes its probe. The key needs ListBucket scoped to the prefix, GetObject
  and PutObject, plus DeleteObject on the probe prefix (DeleteObjectVersion on
  versioned buckets). An endpoint that ignores preconditions is rejected before
  writing user keys. Read-only connections do not probe writes. Under Object
  Lock a probe version cannot be removed before its retention ends; it is
  hidden behind a delete marker and the connection still verifies.
- ETags are observation tokens, **never content checksums or rename identity**.
  A scan row carries the ETag as `rev`, `Stored` records it on the index
  location, and a later scan or poll reuses the indexed checksums of a key whose
  ETag and size are unchanged, in the same process or after a restart
  (`knownChecksums`, which `Stored` sets on every backend it adds). An unchanged
  prefix therefore costs its listing and nothing else: one LIST per 1000
  objects.
- An object `Stored` placed itself is indexed with the ETag of its upload, so
  the next scan already knows it. Any other new or changed object costs one
  HEAD when the endpoint has its own SHA-256 of the whole object: the
  `x-amz-checksum-sha256` of an upload that sent one (requested with
  `x-amz-checksum-mode`, dropped for the life of the instance if the endpoint
  answers 400 or 501 to that header). A multipart `x-amz-checksum-sha256` is a
  checksum of part checksums and is not used. Without one the object is
  downloaded once and hashed, six objects at a time, with the ETag held as a
  precondition on the read. An object stored as `application/octet-stream` has
  its first 4 KiB read to detect its type. Budget one full download of
  whatever another tool uploaded without a SHA-256 checksum.
- Failed/incomplete scans never infer deletions. A changed object that cannot
  be read leaves the scan incomplete; an unchanged one is not requested at all.
  Remote renames are not inferred as user move intents.
- Workspace `kind: "filing"` policies support automated copies with `error` or
  `rename` conflicts. The existing durable replica executor verifies each exact
  destination before releasing staging. Full mirrors, overwrite and automated
  removal are refused.
- `delete()` works unless the backend is configured with `permanentDelete:
  false`; it does not enable mirror capabilities. Bucket versioning and Object Lock retention are not
  managed: a delete on a versioned bucket adds a delete marker like any other
  S3 client's would.

`tests/s3.test.js` covers collision protection, incompatible endpoints, failed
enumeration, mid-read changes and replica recovery. Run the live test against an
isolated service with test credentials and permission to create/delete buckets:

```sh
CANVAS_S3_TEST_ENDPOINT=http://127.0.0.1:32768 node --test tests/s3-live.test.js
```

It creates and removes only a uniquely named test bucket. Optional variables are
`CANVAS_S3_TEST_REGION`, `CANVAS_S3_TEST_ACCESS_KEY`, and
`CANVAS_S3_TEST_SECRET_KEY`; the default test keys are `canvas-test` and
`canvas-test-password`. Host port 32768 is an example, not a required port.
Live validation used RustFS image digest
`sha256:1803faef57627e2d9c2e7d89d655d712ddded5389040054987163043fecb6a3c`;
other providers/versions still need qualification. See [TODO.md](TODO.md).

Protocol references: [AWS conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
and [SDK checksum behavior](https://docs.aws.amazon.com/sdk-for-javascript/v3/developer-guide/s3-checksums.html).

### Share backend

`driver: 'share'` is a folder on another machine. The machine runs a
`ShareSource` over the folder (canvas-edge's share unit): it hashes and
optionally watches the folder into its own Stored index and answers the
backend's requests. The source dials in, so the backend holds no address and
no credentials. Whoever hosts the backend carries two calls for it:

```js
import Stored, { ShareSource } from 'canvas-stored';

// On the machine that has the folder. Nothing is written into it.
const source = new ShareSource({ root: '/mnt/mywd', stateDir: '/var/lib/canvas/wd1t', watch: true, ignored: ['**/.*'] });
await source.start();

// Where the catalog lives.
const backend = stored.addBackend('wd1t.home', { driver: 'share', share: 'wd1t.home', watch: true });

// The transport between them, in a loop on the source's side:
const { requests } = await backend.poll(source.describe(), { wait: 25000 });
for (const request of requests) backend.respond(request.id, await source.handle(request));
```

`poll()` hands out queued requests (`list`, `changes`, `shape`, `stat`,
`read`, `rescan`) and doubles as the heartbeat. A source is offline when it
called `leave()`, when no next poll arrived within 10 s of the previous one
being answered, or when the connection of a poll broke (`signal`) and no
other poll followed within 3 s. Requests in flight fail with `OFFLINE` at
that moment. `respond()` takes `{ body }`, `{ stream }` (at
most `READ_WINDOW`, 4 MiB; larger reads are fetched window by window) or
`{ error, code }`.

The backend is read-only and enumerable. `scan()` lists the source's index;
it reports `errors.root` while the source is offline and `complete: false`
while the source is still hashing for the first time, so neither removes
anything. With `watch: true` it tails the source's change log between scans
and emits `file:add` / `file:unlink`, a moved file as a pair with one inode
(its content digest). `rescanSource()` asks the source to walk its folder again; every pass
the source finishes (`walks` in what it reports) raises `backend:state` with
`rescan: true`, the cue to call `scan()`. `verifyRoot(fsid)` checks the source is online and
still the filesystem the share was bound to. `nativeUrl(key)` is
`file://<share>/<key>`.

A `ShareSource` records the filesystem it indexed (`filesystemIdentity`: the
filesystem uuid, or the mount source). When the folder is missing, on another
filesystem, or empty while the index lists files, it is not live:
`describe()` is null, `handle()` fails with `OFFLINE`, a scan removes nothing
and the deletions the watcher reports are dropped. That is what an unplugged
drive looks like, and it must never read as "every file was deleted".

### Canvas hub backend

```js
stored.addBackend('hub', {
  driver: 'canvas',
  url: 'https://canvas.example',            // hub base URL
  workspaceId: 'ws-id',
  backend: 'workspace:home',                // hub backend address (default)
  token: '<device or api token>',
  deviceId: 'dev-…',                        // stamped as X-Canvas-Origin on every mutation
  deviceName: 'laptop',
  instanceId: '…',                          // optional: refuse a hub whose /ping instanceId differs
  prefixes: ['Docs'],                       // optional selective scope (prefixes or globs)
  pollInterval: 30000,                      // change-feed poll (watch)
  cursor: null,                             // feed position to resume from
});
```

Speaks `canvas-server/docs/sync-protocol.md`: `stat` = `HEAD`, `get`/`getRange` = `GET` (Range), `list`/`scan` page the listing, `putStream(key, source, { ifMatch, ifNoneMatch, sha256, mtime, origin, conflictOf, conflictMode, baseSha256, deviceName, mimeType })` is a streaming `PUT`, `delete(key, { ifMatch })`, `rename(from, to, { ifMatch })`, `changes(since, limit)`, `poll()`, `watch()`. Rows carry `checksums.sha256`, `ino = sha256`, `dev = canvas:<instanceId>`, so a hub-side rename (`unlink(from) + add(to)`, same ino) is paired by Stored into an in-place location rewrite. Own-origin feed entries are applied but not emitted; a `410` clears the cursor and emits `backend:state { reason:'cursor-too-old' }`. Errors are typed on `err.code`: `PRECONDITION_FAILED` (`err.current`), `CURSOR_TOO_OLD`, `TARGET_EXISTS`, `NOT_FOUND`, `UNAUTHORIZED`, `REFUSED`, `RETRYABLE` (429/5xx, retried in-call first), `OFFLINE`.

`copy()`/`move()` onto a `canvas` target stream straight to the hub (no temp file, cache or SyncQueue) and forward `ifMatch`/`ifNoneMatch`/`origin`/`mtime`/conflict headers; a `412` comes back as `{ ok:false, reason:'precondition-failed', current }`. A same-backend `move()`/`renameObject()` on the hub is one server-side rename.

`renameDirectory(backend, from, to, { operationId, origin })` moves a complete
directory on a writable local file backend with one native rename and an
atomic index update. It preserves content identities and inodes, carries
empty subdirectories, and does not stream or rehash the files. The destination
must be absent; cross-filesystem moves fail without copying. Persist the
unique `operationId` before the first request and reuse it on retry: a durable
receipt recovers an interrupted index commit or acknowledges an already
completed move without moving a recreated source. Different directory
operations on the same backend are serialized; API callers must also
serialize writes to either subtree (WorkspaceStoredIndex does this).

---

## Sync engine (device mirror)

```js
import Stored, { Mirror } from 'canvas-stored';

const stored = await Stored.open({ root: '~/Workspaces/notes/.workspace/db/stored' });
stored.addBackend('local',     { driver: 'file', root: '~/Workspaces/notes', watch: true, ignored: ['.workspace/**'] });
stored.addBackend('trash',     { driver: 'file', root: '~/Workspaces/notes/.workspace/trash' });
stored.addBackend('conflicts', { driver: 'file', root: '~/Workspaces/notes/.workspace/conflicts' });
stored.addBackend('hub',       { driver: 'canvas', url, workspaceId, token, deviceId, deviceName });

const mirror = new Mirror(stored, {
  id: 'notes', local: 'local', remote: 'hub', trash: 'trash', conflicts: 'conflicts',
  deviceId, deviceName,
  prefixes: [],                 // selective sync (prefixes / globs), applied on both sides
  ignore: [],                   // on top of MIRROR_IGNORE_DEFAULTS (+ the hub's exclusions you pass here)
  deletes: 'propagate',         // | 'keep'  — local deletes reach the hub, or only drop the base
  conflictMode: 'rename',       // default: conflict copy on the hub; 'prompt' opts into the inbox
  debounceMs: 1500, fullReconcileEvery: 6 * 3600e3,
});
await mirror.start();           // scan local → list/poll hub → reconcile → watch → worker
mirror.on('conflict', (c) => …); mirror.on('skip', ({ key, reason }) => …);
mirror.on('offline', …); mirror.on('online', …); mirror.on('status', (s) => …);
await mirror.nudge();           // "poll now" (socket nudge)
mirror.status();                // { state, cursor, head, pending, running, failed, conflicts, lastSyncAt, lastError, skipped, skips }
await mirror.stop();            // drains running jobs
```

- **View**: Stored's index holds both sides — local keys through the file watcher/scan, hub keys through the `canvas` driver's feed poller. **Base ledger** (`Ledger`, LMDB sub-db `mirror`): `base/<mirror>/<key>` → `{ sha256, size, mtime, remoteSeq }`, `cursor/<mirror>`, `skip/<mirror>/<key>`, `state/<mirror>`. Keys + digests are the identity; hub document ids are never stored.
- **Decision**: per dirty key, the protocol's three-way table (`decide(L, B, R)`, exported from `src/sync/Mirror.js`); R is confirmed with `HEAD` before a push or a conflict.
- **Jobs** (`JobQueue`, LMDB sub-dbs `jobs` + `jobs.dedupe`): `push`, `pull`, `delete-remote`, `trash-local`, `rename-remote`, `rename-remote-dir`, `rename-local`, `conflict`; dedupe per `<kind>|<key>`, backoff `min(60s·2^n, 1h)`, running→pending recovery on open, one job per key in flight, concurrency 4 (a brand-new key skips the pre-push HEAD; the PUT's If-None-Match:* guards it). Hub requests abort after `requestTimeoutMs` (60 s) plus an upload allowance (`minUploadBytesPerSec`, 50 kB/s) so a dropped connection never pins a worker. A directory rename the hub answers `202` (still running) is requested again with the same `operationId` until the hub reports the result. Requests to the hub run outside the storage mutation queue (an upload streams unqueued, a download is staged and only its commit is queued, a delete or a single-file rename is one request and one index transaction), so the four workers overlap on the network. Every byte move goes through `stored.copy`/`move`/`renameObject`/`removeObject`, so locations, succession and echo suppression are the ordinary ones. Base is written only after the operation succeeded; the feed cursor after a whole batch reconciled.
- **Conflicts** (`prompt`): the device version is copied to the `conflicts` backend as `<stem> (conflict from <device> <YYYY-MM-DD HHmm>).<ext>`, uploaded with `X-Canvas-Conflict-Of` (inbox), the hub version is pulled into place, base := R. `rename`: the upload is an ordinary object at the conflict-copy key (the hub tags it); the copy then arrives on every device like any other object.
- **Renames**: a local `mv` (paired by Stored's inode window, or by content after downtime) → `POST objects/rename`. Renames are collected for `moveSettleMs` (1.5 s); when a whole folder went (the source folder is gone from the device, the target is new to the hub) they are sent as one request with `directory: true`, whatever the number of files. An inferred local deletion waits `deleteDelayMs` (5 s) before it is sent, so the second half of a move can still claim it. A hub rename → local `rename(2)` when the local copy is clean. **Hub delete** → local copy to the `trash` backend. **Offline** is a state: jobs stay queued, the engine retries with backoff and catches up (`poll`, or a full listing after `410`).
- **Keys**: `src/sync/keys.js` — `normalizeKey` (NFC, `/`), `validateKey` (traversal, NUL, Windows reserved names, `<>:"|?*`, trailing dot/space, length) → skipped visibly (`skip` event, `status().skips`), `isIgnored(key, patterns)` (picomatch, `dot:true`), `matchesPrefixes`, `conflictKey`, `MIRROR_IGNORE_DEFAULTS`.

`JobQueue`, `Ledger`, `Mirror`, `BackendManager` and `Index` are named exports next to the default `Stored`.

---

## Configuration options

All paths hang off a single **`root`** (default `./.stored`):

```
.stored/
  index/     LMDB metadata + path index
  cache/     working cache (keyed files)
  data/      default root for an optional local file backend
```

| Option | Default | Description |
|--------|---------|-------------|
| `root` | `./.stored` | Base directory for index, cache, and data |
| `index.path` | `<root>/index` | Override index location |
| `cache.path` | `<root>/cache` | Override the working cache location |
| `data.path` | `<root>/data` | Override local data directory |
| `checksums` | `['sha256']` | Algorithms computed on `put` / `scan`. sha256 is mandatory (id + cache); extra algorithms are optional |
| `primaryChecksum` | `'sha256'` | Algorithm used for content `id` (`<algo>:<hex>`) |

The constructor extends **eventemitter2** with `wildcard: true` and `delimiter: ':'`, so listeners can bind patterns like `object:*` or `scan:*`.

### Properties

| Property | Type | Description |
|----------|------|-------------|
| `root` | `string` | Resolved store root |
| `paths` | `{ root, index, cache, data }` | All resolved paths |
| `dataPath` | `string` | `<root>/data` (convenience) |
| `cache` | `Cache` | Working cache |
| `index` | `Index` | LMDB metadata store |
| `backends` | `BackendManager` | Registered backend instances |

The working cache has `stats()` (entry count + total size, streamed so large stores are never held in memory), `clear()`, `collectGarbage()`, `verify()` and `listStream()`.

---

## Metadata

`put()`, `scan()`, and file watchers populate the index. `stat()` / `has()` / `get()` accept either a content **id** or a path key **`{backend}:{key}`**.

```js
{
  id: 'sha256:abc...',           // primaryChecksum:hex
  checksums: { sha256: '...', md5: '...' },
  size: 1234,
  mimeType: 'text/plain',
  created: 1710000000000,
  modified: 1710000000000,
  custom: { /* from put(..., { metadata }) */ },
  locations: [
    {
      backend: 'fs:home',
      driver: 'file',
      key: 'docs/hello.txt',
      synced: true,              // false until remote SyncQueue completes
      source: {                  // provenance descriptor for synapsd / UI
        provider: 'fs',
        account: 'home',
        container: 'home',         // basename of root, or bucket/share/folder from config
        path: 'docs/hello.txt',
      },
    },
  ],
}
```

Auto-generated keys (when `put` has no `key`) use a sharded hash path: `ab/cd/<full-hex>`.

---

## `stored://` URLs

Canonical fetch/delete form: `stored://<backend>/<key>`. Backend names may contain colons (`fs:data:email`); only the **first** `/` after the scheme separates backend from key.

| Method | Description |
|--------|-------------|
| `getByUrl(url)` | `backend.get(key)` - bypasses the content index. Returns `Buffer \| null` (never throws on bad input). |
| `getStreamByUrl(url)` | Same as `getByUrl` but returns a `Readable \| null`. |
| `deleteByUrl(url)` | Deletes bytes on the backend and drops that location from the index (the consumer's document index is still the caller's to trim). Emits `object:location:remove` when the content survives elsewhere. Returns `{ ok: boolean, reason?: string }` where `reason` is `malformed-url`, `unknown-backend`, or `read-only-backend`. |

---

## API

### Backend management

| Method | Returns | Description |
|--------|---------|-------------|
| `addBackend(name, config)` | `StorageBackend` | Register driver; wire events; start `watch()` if `config.watch` |
| `removeBackend(name)` | `Promise<boolean>` | `stop()` backend and unregister |
| `listBackends()` | `string[]` | Registered backend names |
| `getBackend(name)` | `StorageBackend \| undefined` | Instance by name |

**`addBackend` config** (common):

| Field | Description |
|-------|-------------|
| `driver` | `'file'` \| `'cas'` \| `'s3'` \| `'http'` |
| `watch` | Start backend watcher when true (file: chokidar) |
| `root` | File backend root directory (required for `file`) |
| `ignored` | chokidar ignore pattern (file backend) |
| `provider`, `account`, `container`, `bucket`, `share`, `folder` | Override `location.source` fields (else derived from backend name + config) |

Throws if the name exists or the driver is unknown.

### Core

#### `put(blob, options?) → Promise<{ ok, id, key, size, mimeType, checksums, locations, … }>`

Accepts `Buffer`, `string` (content), filesystem path (`string` path readable as file), or `Readable` stream. Paths and streams are hashed and written in a single streaming pass - the whole blob is never held in memory.

| Option | Default | Description |
|--------|---------|-------------|
| `key` | auto from checksum | Storage key on backends |
| `backends` | **required** | Target backend names. Empty/missing → `{ ok:false, reason:'no-targets' }` |
| `metadata` | `{}` | Stored as `custom` on the index entry |
| `mimeType` | sniffed | Override the detected mime type |

Flow: stream → hash (+ head peek for mime) → local backends (hardlink/rename from a same-fs temp) + remote placeholders (streamed into the working cache) → index → enqueue remote sync. Returns `{ ok:false, reason }` on failure (`no-targets`, `unknown-backend`).

Emits `put` with `{ id, key, metadata }`.

#### `get(idOrKey) → Promise<Buffer \| null>` / `getStream(idOrKey) → Promise<Readable \| null>`

Lookup order: path index (`backend:key`) or id → working cache → first **synced** location on a backend. On a backend buffer hit, bytes are written back to cache asynchronously.

#### `delete(idOrKey, options?) → Promise<{ ok, deleted, kept } \| { ok:false, reason:'not-found' }>`

Removes from cache and backends. The index entry is removed only when no locations remain.

| Option | Description |
|--------|-------------|
| `backends` | Only delete locations on these backends |
| `urls` | Only delete the listed `stored://<backend>/<key>` locations (precise multi-name targeting) |

Emits `delete` with `{ id, backends }` (names deleted).

#### `copy(idOrKey, options) → Promise<{ ok, id, added, locations } | { ok:false, reason }>`

Copy bytes onto other backends. Content identity is unchanged — the same index entry gains locations.

| Option | Default | Description |
|--------|---------|-------------|
| `to` | **required** | Target backend name, or an array of them |
| `key` | source key | Key on the targets |
| `from` | cheapest readable location | Source backend name or `stored://` URL |
| `onConflict` | `error` | Other content already on the destination key: `error` (refuse), `rename` (next free `name-1.ext`), `overwrite` |

Bytes stream through one hashing pass and the result is checked against the indexed id **before** anything is committed, so a source that was rewritten behind stored's back fails with `checksum-mismatch` instead of propagating wrong bytes under the old id. Targets that already hold the key are skipped (`unchanged:true`, not an error).

Destination keys are normalized (`Fotky//2019` → `Fotky/2019`) so the index always spells a key the way the filesystem reports it back.

Reasons: `not-found`, `no-targets`, `no-source`, `unknown-backend`, `read-only-target`, `source-offline`, `target-offline`, `source-unreadable`, `checksum-mismatch`, `target-exists`, `invalid-key`, `transfer-failed`.

Emits `object:location:add` per new location.

#### `move(idOrKey, options) → Promise<{ ok, id, state, from, to, locations } | { ok:false, reason }>`

Same options as `copy`, but exactly one target (`move-single-target` otherwise) and the source location is dropped afterwards.

- Within one filesystem the transfer is a single `rename(2)` — no bytes cross userspace and no re-hash (the inode carries the identity).
- Across filesystems/drivers it is a verified stream copy, then a source delete.
- Onto a `type:'remote'` backend it returns `state:'pending'` and completes on the `synced` event: **the source is never released before the destination write is durable.** A failed sync leaves the object as a copy, never lost.
- If the destination lands but the source delete fails, the result is `{ ok:false, reason:'source-delete-failed', degradedToCopy:true }` — a cleanup problem, not data loss.

Emits `object:move` on completion. Consumers must patch `locations[]` **in place**; treating it as unlink + add loses the document's identity and curated placements.

#### `stat(idOrKey) → Promise<Metadata | null>`

#### `has(idOrKey) → Promise<boolean>`

#### `locations(idOrKey) → Promise<Location[]>`

Where the content actually lives: `{ url, nativeUrl, backend, key, driver, synced, size, source }` per location.

- `url` - canonical `stored://<backend>/<key>`, the fetch form (`getByUrl`). Single source of truth for the grammar.
- `nativeUrl` - the real protocol URL for provenance/UI: `https://…`, `s3://bucket/…`, `imap://account/…`, `file://…` (local), or `null` when the backend has none.

Returns `[]` when unknown. Backend drivers render `nativeUrl(key)`; remote backends are the interesting case (a blob can live under several names across backends).

#### `list() → AsyncIterable<Metadata>`

Yields all index metadata entries.

#### `listBackend(name, options?) → AsyncIterable`

Yields `{ key, size, … }` from that backend’s native `list()`. `options` (`prefix`, `recursive`) are passed through.

#### `scan(backendName?, options?) → Promise<{ ok, backend, count, files }>`

Index existing objects from one backend or all. `options` is forwarded verbatim to each backend's `scan()` (per-driver knobs). File backends skip re-hashing files whose size+mtime are unchanged. Updates locations, prunes index entries for keys removed on disk; `files` are per-file scan rows `{ key, size, checksums, mimeType, backend, … }`.

### Lifecycle

#### `stop() → Promise<void>`

Stops sync queue, all backend watchers, and closes the LMDB index.

---

## Backends

Registered in `BackendManager` via `DRIVERS`:

| Driver | Type | Status | Notes |
|--------|------|--------|-------|
| `file` | `local` | complete | CRUD, chokidar `watch`, `scan` |
| `cas` | `local` | complete | Content store: plain files at `aa/bb/<sha256>`; no `watch`/`scan` |
| `http` | `remote` | partial | Read-only `get` / `stat` via `fetch`; `config.baseUrl`, `headers` |
| `s3` | `remote` | filing, mirrors (path mode), blobs | Conditional creates, content-addressed blobs, streaming reads, scan/poll, deletes, in-bucket rename and a trash prefix in path mode |
| `gdrive` | `remote` | filing, mirrors | Resumable uploads, change feed, rename on Drive, Drive's own trash |

Each backend implements `StorageBackend`: `put`, `get`, `delete`, `stat`, `list`; optional `commit` (local, for streaming put), `watch`, `scan`, `stop`.

> StoreD abstracts **blob** backends only. Non-blob connectors (mail/IMAP, git, …) are not drivers here - they live in separate consumer services and use StoreD only to persist the blobs they produce. The generic `object:*` / `backend:state` event surface still lets such a connector emit through a host that wraps StoreD, but the IMAP protocol itself is no longer bundled.

| Capability | Meaning |
|------------|---------|
| `capabilities.delete === false` | `deleteByUrl` returns `read-only-backend` (e.g. HTTP) |
| `type === 'local'` | Written synchronously on `put` |
| `type === 'remote'` | Written via `SyncQueue` after cache write |

### `file` driver config

```js
{ driver: 'file', root: '/path/to/root', watch: true, ignored: /pattern/, algorithms: ['sha256'] }
```

#### Network mounts (`remote`)

Remote shares are consumed as **OS-level mounts** (kernel cifs/nfs, `rclone mount`, …) rather than protocol drivers: the file driver already carries the whole vocabulary a share needs (`createRoot:false`, `verifyRoot()` fsid liveness, partial-scan semantics, ranged reads, `stat.dev/ino` for rename matching and skip-hash), and the kernel client caches far better than a userspace one.

```js
{ driver: 'file', root: '/mnt/nas/photos', remote: true, transport: 'cifs' }
```

Detected from the kernel mount table (`/proc/mounts`, Linux) at registration; explicit config always wins. `remote` is a **separate axis from `type`**: `type: 'local'|'remote'` decides the write path (synchronous put vs cache + SyncQueue), and a CIFS mount is still a synchronous POSIX write target — `type:'local'`, `remote:true`.

What it changes:

- **`watch()` refuses to start** without `usePolling: true`. inotify only reports changes made through *this* client, so a watched share silently misses everything another machine writes — worse than not watching, because it looks live. A `backend:state` event with `reason: 'remote-watch-requires-polling'` is emitted instead; use `scan()`/resync. With `usePolling` the watcher polls at `pollInterval` (default 30s).
- **Reads prefer local locations.** `get()`/`getStream()` order candidates cache → local disk → network mount → protocol backend, so a LAN round-trip never wins over a local copy that was merely indexed later.
- **`locations()` carries `remote` + `transport`**, and the location's `source` descriptor records them too (sparsely — only when remote), so a location stays self-describing after its backend is unmounted or dropped from config.
- Liveness is unchanged and load-bearing: an unmounted share either vanishes or exposes a different `dev`, and `verifyRoot()` fails the scan with `complete:false` and **zero rows**. An absent mount is never read as an empty one.

### `cas` driver config

```js
{ driver: 'cas', root: '/path/to/blobstore' }
```

Local content store: one plain file per blob at `<root>/aa/bb/<sha256>` (see "Content store and working cache" above). `type: 'local'`, so bytes land synchronously on `put` with no `SyncQueue`. `config.root` is the only field. Every key is the content's own (`aa/bb/<sha256>`); another key is refused with `INVALID_KEY`. `nativeUrl` is `null` (`stored://<backend>/<key>` is the address) and the store is not watched or scanned: nothing but the driver writes to it. canvas-server registers it as `workspace:data`.

### `http` driver config

```js
{ driver: 'http', baseUrl: 'https://cdn.example/', account: 'cdn', headers: {} }
```

---

## Events

Stored re-emits backend events and adds its own. File watcher events are duplicated as **`file:*`** and **`object:*`** (`kind: 'file'`) so consumers can bind either `file:add` or `object:add`.

### File / object (from file backend + Stored index updates)

| Event | Payload (typical) |
|-------|-------------------|
| `file:add` | `{ backend, key, path, checksums, mimeType, size, id, locations }` |
| `file:change` | Same shape on modify (emits `object:unlink` for old content, then `object:add` for new) |
| `file:unlink` | `{ backend, key, path?, id?, checksums?, locations? }` |
| `object:add` | `{ kind: 'file', … }` (or `{ kind, backend, key, … }` from a non-file connector emitting through stored) |
| `object:change` | Forwarded from backends that emit it |
| `object:unlink` | Forwarded or synthesized on file delete |

### Location events (identity-preserving)

Same content, different places. Consumers **patch `locations[]` in place** — routing these through unlink + add rebuilds the document and loses its identity and curated placements. Every payload carries the full post-mutation `locations` array.

| Event | Payload | Meaning |
|-------|---------|---------|
| `object:move` | `{ kind, id, checksums, from:{backend,key,url}, to:{…}, location, locations }` | One location replaced another (`move()`), destination already durable |
| `object:location:add` | `{ kind, id, checksums, location, locations }` | Content gained a location (`copy()`), keeping the existing ones |
| `object:location:remove` | `{ …, reason }` | One location dropped while others survive. `reason`: `deleted` (today) — `evicted` / `backend-removed` land with the cache policy |

Note the three-segment names: an `object:*` wildcard binding does **not** match them (eventemitter2 `*` is single-level); bind them explicitly or use `object:**`.

Watcher echoes from stored's own transfers are suppressed, so a move never also arrives as an `unlink` of the source key.

Wildcard: `object:*`, `file:*`, `scan:*`.

### API / sync / scan

| Event | Payload |
|-------|---------|
| `put` | `{ id, key, metadata }` |
| `delete` | `{ id, backends }` |
| `synced` | `{ id, results }` - `results[]` has `{ backend, success, … }`; successful rows set `location.synced = true` |
| `scan:start` | `{ backend }` |
| `scan:complete` | `{ backend, count }` |
| `backend:state` | Backend-specific cursor/state `{ backend, … }` (forwarded for any connector that emits it) |
| `error` | From backends or sync queue |

---

## Workspace integration

canvas-server owns a `Stored` instance per workspace at `{WORKSPACE_ROOT}/.stored` (index + working cache). Workspace blobs still live under `data/`, `home/`, etc. as separate file backends. `WorkspaceStoredIndex` listens on `object:*`, builds synapsd documents with `stored://` locations, and resolves blobs via `getByUrl`. See `STORAGE-URL-SCHEME.md` at the repo root for the full URL grammar.

## Licence

Copyright (C) 2025-2026 Jozef Melich. Canvas StoreD is dual-licensed:

- **[AGPL-3.0-or-later](LICENSE)**, free for everyone. Run it, modify it, build
  on it. If you distribute a modified version, or expose one to users over a
  network, they are entitled to your changes (AGPL section 13).
- **[Commercial licence](COMMERCIAL.md)**, the same code without the copyleft
  obligations, for hosted products and proprietary distribution. Issued by
  Augmentd s.r.o., lic@augmentd.eu.

Same software either way. There is no cut-down community edition. See
[NOTICE](NOTICE) for the full position, and [CONTRIBUTING.md](CONTRIBUTING.md)
before opening a pull request.

### Inspecting a reservation and preserving both files

A keyed rename blocked by an unfinished replica operation throws
`OPERATION_PENDING` (409) with `operationId`, `state`, `backend` and `key`.
Read `stored.replicas.get(operationId)`. For a blocked `TARGET_CONFLICT`,
`error.conflict` identifies the observed occupant by backend, key and
contentId. After explicit approval, pass that exact object to
`await stored.replicas.keepBoth(operationId, conflict)`. The worker checks
the digest and other owners again, stages incoming bytes, moves the existing
file to a free sibling key and completes the placement. Inspect `state` and
`setAside` before proceeding. Repeating an acknowledged request returns its
receipt. A changed conflict requires fresh review.
