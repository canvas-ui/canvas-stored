# Physical replica executor

`stored.replicas` owns the durable physical workflow. Callers supply a complete,
ordered destination set for an opaque owner; no workspace or virtual-tree types
are imported here. The current worker is in process. On Linux, an OS-held
exclusive lock refuses a second executor and releases on process death, including
container restarts that reuse PIDs. `util-linux` (`flock`) is required; the server
image installs it. The lock file must stay on the workspace's local state volume.
Other platforms use a conservative PID lease and are outside this pilot contract.

```js
stored.replicas.submit({
  id: 'unique-request-id',
  owner: 'opaque-logical-file-id',
  contentId: 'sha256:<64 lowercase hex digits>',
  source: { backend: 'data', key: 'existing-staging-key' },
  replicas: [
    { backend: 'home', key: 'Accounting/2026/invoice.pdf' },
    { backend: 'backup', key: 'Accounting/2026/invoice.pdf' },
  ],
  release: [{ backend: 'data', key: 'existing-staging-key' }],
});
```

Identical request IDs return the original receipt. Reusing an ID with different
input fails. A plan is immutable. `supersede(id, nextPlan)` accepts a newer byte
version of the same owner, preserving verified partial ownership and keeping old
pins until the successor completes. It never resolves filename conflicts by
guessing. Each outcome persists its selected name and
expected byte version before IO. Placement is create-only by default; managed
mirror updates can replace their recorded old version. Explicit overwrite is
accepted only with recovery support. A changed destination blocks the operation.

All mutations share one reentrant executor with the public Stored API. Unfinished
operations serialize by owner; one blocked owner does not stop unrelated work.
Transient failures retry with backoff, permanent conflicts wait for `retry(id)`
or `retryBlocked()`. A copy-only operation (no mirror target, nothing to
release) can be given up with `cancel(id)` or `cancelBlocked()`: destinations
that never received the bytes lose their placeholder location and existing
copies stay. `forgetBackend(name)` is for a backend that was removed for good:
unfinished work that reads from it or writes to it is cancelled and owners stop
claiming replicas on it.

A transfer (an upload or copy queued through the SyncQueue) to remote backends
skips the phases below. It is copy-only, its source is pinned in the cache and
a taken name is an error, so nothing is staged, resolved or retired. The
executor looks at the destination key (a content store answers for its own
keys), reuses an object that already holds the bytes, blocks on one that holds
other bytes, and otherwise uploads the cached file. The row the backend
answers with must carry the expected SHA-256: S3 records it with an upload the
endpoint checked, Drive computes it from the bytes it holds; a backend that
vouches for none is read back. Up to eight transfers run at once, each backend
within its `uploadConcurrency` (S3 6, Drive 2, default 4), one per destination
key, and only the bookkeeping takes the executor lock.

Policy placements keep the phases. For remote backends they ask for liveness
at most once every ten seconds, trust the same vouched checksum instead of
downloading, and verify destinations a second time only when something was
retired or staging is about to be released.
Unfinished operations are tracked in memory, so a pass never rereads the
receipts of finished ones.
`list({ active: true })` lists pending/blocked operations without completed history
hiding current work. `owner(id)` exposes verified exact-key ownership and content
versions. `audit(id)` reports copies that are missing or no longer hold the
recorded bytes. It asks the backend for each file's state and reads bytes only
when that state differs from what was recorded: a local file is taken to hold
its recorded SHA-256 while its size, modification time and inode are the ones
recorded with it, and a remote copy answers from its index row, which a scan
or the change feed keeps current. An unchanged mirror is therefore audited
without reading it and without a request per object.

The phase order is place and verify all destinations, retire obsolete owned
copies, verify all destinations again, release blob locations, commit
ownership and completion, release operation pins. The source is pinned in
staging only when a destination needs writing: a source in a blob store is
entered into the cache by hard link, an ingress pin by a second key for the
same content, and any other source is copied in and hashed. A destination
whose bytes this owner already keeps under another key of the same backend is
not written at all: the old copy is renamed to the new key (a rename on a
disk, a copy and delete inside a bucket, a reparent on Drive). A destination
the executor has just written is verified from the checksum computed while
writing and the file's state afterwards, not by reading it back. Crash replay
uses the same staged content, names and preconditions. Native file quarantine and
retained versions use independent inodes; mutable destinations never hardlink
immutable cache pins. Deletes/overwrites capture the actual old inode so an
external writer holding it open does not lose its bytes.

Automatic recoverable retirement and overwrite need a retention window and a
backend that can put back what it removes: a file backend, or a remote whose
driver reports `recoverable`. A path-mode S3 backend keeps what it removes
under its `.canvas-trash/` prefix; a Google Drive backend moves it into Drive's
own trash, marked with the id of its trash entry. On such a remote a copy whose
key changes is renamed by the service (`rename`), an older version goes to the
backend's trash before the new one is uploaded, and a retired copy can be
listed and restored through `listTrash` and `restoreTrash` until the window
ends. Every other remote takes copies only. Copy-only remote creates use
the same executor through the SyncQueue compatibility adapter. Unsupported
operations fail before destructive execution.

Releasing a staging key or a blob location removes its bytes from disk at once
unless another key of that store names them (see "Managed blob uploads and
maintenance" in the README). Outstanding operation pins remain until completion.
Managed API edits pin local ingress before publishing the writable file. With
`replication.captureAllWrites`, new API files are pinned too; the producer must
either resolve their complete replica plan or call `finishUnmirroredIngress`
after deciding that the requested primary is their only destination. Ingress
and operation pins are separate, so rapid edits cannot mutate accepted bytes.
Completed receipts are retained for idempotency; metadata history compaction is
not implemented. A backend file changed by an independent process is observed,
never silently interpreted as permission to delete copies elsewhere.
