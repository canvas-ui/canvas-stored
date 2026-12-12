import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import { createHash } from 'node:crypto';
import Stored from '../src/index.js';
import { FakeS3 } from './helpers/fake-s3.js';

/** A store with a blob store, a file backend and a path-mode bucket. `reads`
 * counts the bytes read from the file backend's files. */
async function setup(t, { s3 = {} } = {}) {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-relocation-'));
    const client = new FakeS3();
    const stored = new Stored({ root: path.join(root, 'state'), checksums: ['sha256'], retention: { days: 30 }, replication: { autoStart: false } });
    stored.on('error', () => {});
    t.after(async () => { await stored.stop(); await fs.rm(root, { recursive: true, force: true }); });
    stored.addBackend('data', { driver: 'cas', root: path.join(root, 'data') });
    stored.addBackend('home', { driver: 'file', root: path.join(root, 'home'), watch: false });
    stored.addBackend('bucket', { driver: 's3', bucket: 'files', prefix: 'ws', client, scanOnStart: false, ...s3 });
    let reads = 0;
    const home = stored.getBackend('home'), get = home.get.bind(home);
    home.get = async (key, options) => { reads += (await home.stat(key))?.size || 0; return get(key, options); };
    const put = body => stored.put(Buffer.from(body), { backends: ['data'] });
    let seq = 0;
    const run = async (file, replicas, extra = {}) => {
        const id = `op-${++seq}`;
        stored.replicas.submit({ id, owner: 'document-1', contentId: file.id, source: { backend: 'data', key: file.key }, replicas, release: [], ...extra });
        await stored.replicas.drain();
        return stored.replicas.get(id);
    };
    const ops = from => client.calls.slice(from).map(c => c.op.replace('Command', ''));
    return { root, stored, client, put, run, ops, get reads() { return reads; } };
}

test('a copy whose key changes is renamed in place on a file backend, not written again', async t => {
    const c = await setup(t);
    const file = await c.put('ledger 2026');
    assert.equal((await c.run(file, [{ backend: 'home', key: 'Accounting/2026/ledger.txt' }], { release: [{ backend: 'data', key: file.key }] })).state, 'complete');
    const before = await fs.stat(path.join(c.root, 'home/Accounting/2026/ledger.txt'));
    const moved = await c.run(file, [{ backend: 'home', key: 'Accounting/FY2026/ledger.txt' }], { source: { backend: 'home', key: 'Accounting/2026/ledger.txt' } });
    assert.equal(moved.state, 'complete', JSON.stringify(moved.error));
    const after = await fs.stat(path.join(c.root, 'home/Accounting/FY2026/ledger.txt'));
    assert.equal(after.ino, before.ino, 'the same file, under its new name');
    await assert.rejects(fs.stat(path.join(c.root, 'home/Accounting/2026/ledger.txt')), { code: 'ENOENT' });
    // Nothing was staged, nothing went through the trash.
    assert.equal(moved.stageKey, undefined);
    assert.equal((await c.stored.listTrash('home')).items.length, 0);
    assert.deepEqual(c.stored.replicas.owner('document-1').replicas.map(r => r.key), ['Accounting/FY2026/ledger.txt']);
    assert.deepEqual((await c.stored.stat(file.id)).locations.map(l => `${l.backend}:${l.key}`), ['home:Accounting/FY2026/ledger.txt']);
});

test('one copy that becomes two on the same backend is renamed for the first and read from there for the second', async t => {
    const c = await setup(t);
    for (const [backend, root] of [['home', null], ['bucket', 'ws/']]) {
        const file = await c.put(`episode on ${backend}`);
        assert.equal((await c.run(file, [{ backend, key: 'Podcasts/episode.txt' }], { release: [{ backend: 'data', key: file.key }], owner: `document-${backend}` })).state, 'complete');
        // The old copy is the only source left, and the plan moves it away first.
        const moved = await c.run(file, [{ backend, key: 'Music/episode.txt' }, { backend, key: 'Backup/episode.txt' }],
            { source: { backend, key: 'Podcasts/episode.txt' }, owner: `document-${backend}` });
        assert.equal(moved.state, 'complete', JSON.stringify(moved.error));
        const held = root === null
            ? (await fs.readdir(path.join(c.root, 'home'), { recursive: true })).filter(name => name.endsWith('.txt')).sort()
            : [...c.client.objects.keys()].filter(key => !key.includes('.canvas-trash/')).map(key => key.slice(root.length)).sort();
        assert.deepEqual(held, ['Backup/episode.txt', 'Music/episode.txt']);
        assert.deepEqual((await c.stored.stat(file.id)).locations.filter(l => l.backend === backend).map(l => l.key).sort(), ['Backup/episode.txt', 'Music/episode.txt']);
    }
    // Nothing went through a trash: the old copy was moved, not removed.
    assert.deepEqual((await c.stored.listTrash('home')).items, []);
    assert.deepEqual((await c.stored.listTrash('bucket')).items, []);
});

test('a finished copy on a file backend is not read again while it is unchanged, and is read once it changes', async t => {
    const c = await setup(t);
    const file = await c.put('x'.repeat(64 * 1024));
    await c.run(file, [{ backend: 'home', key: 'Music/track.flac' }], { release: [{ backend: 'data', key: file.key }] });
    const placed = c.reads;
    assert.deepEqual(await c.stored.replicas.audit('document-1'), []);
    assert.deepEqual(await c.stored.replicas.audit('document-1'), []);
    assert.equal(c.reads, placed, 'an unchanged file is trusted by its size, time and inode');
    await fs.writeFile(path.join(c.root, 'home/Music/track.flac'), 'y'.repeat(64 * 1024));
    assert.deepEqual(await c.stored.replicas.audit('document-1'), [{ backend: 'home', key: 'Music/track.flac', reason: 'changed' }]);
    assert.ok(c.reads > placed, 'a changed file is read to learn what it holds now');
});

test('placing a copy from the blob store reads the bytes once and stages them without a second copy', async t => {
    const c = await setup(t);
    const file = await c.put('z'.repeat(256 * 1024));
    const blob = await c.stored.getBackend('data').contentFile(file.key);
    let staged = null;
    c.stored.replicas.on('changed', op => { if (op.stageKey && !staged) staged = op.stageKey; });
    const done = await c.run(file, [{ backend: 'home', key: 'Docs/z.bin' }, { backend: 'home', key: 'Copy/z.bin' }]);
    assert.equal(done.state, 'complete', JSON.stringify(done.error));
    assert.equal(c.reads, 0, 'neither destination is read back');
    assert.ok(staged, 'the operation held a staging entry');
    // The staging entry was a second name for the blob's own file.
    assert.equal((await fs.stat(blob.file)).nlink, 1, 'and it is released when the operation is done');
});

test('a bucket connected as folders is a mirror target: place, rename, replace, remove, restore', async t => {
    const c = await setup(t);
    assert.deepEqual(c.stored.replicas.capabilities('bucket'), { available: true, create: true, retire: true, directories: false, overwrite: true });
    const file = await c.put('invoice v1');
    const key = 'Accounting/2026/invoice.txt';
    assert.equal((await c.run(file, [{ backend: 'bucket', key }])).state, 'complete');
    assert.equal(c.client.objects.get(`ws/${key}`).data.toString(), 'invoice v1');

    // A new key for the same bytes: one copy inside the bucket, no upload, no download.
    let mark = c.client.calls.length;
    const moved = await c.run(file, [{ backend: 'bucket', key: 'Accounting/FY2026/invoice.txt' }]);
    assert.equal(moved.state, 'complete', JSON.stringify(moved.error));
    assert.deepEqual([...c.client.objects.keys()], ['ws/Accounting/FY2026/invoice.txt']);
    const sent = c.ops(mark);
    // Is the new key free, what is at the old one, is the new one still free, copy, delete.
    assert.deepEqual(sent, ['HeadObject', 'HeadObject', 'HeadObject', 'CopyObject', 'DeleteObject']);
    // The index knows the object's revision at its new key, so a scan asks for nothing but a listing.
    mark = c.client.calls.length;
    assert.equal((await c.stored.scan('bucket')).count, 1);
    assert.deepEqual([...new Set(c.ops(mark))], ['ListObjectsV2']);

    // New content at the same key: the old version goes to the bucket's trash first.
    const next = await c.put('invoice v2');
    const replaced = await c.run(next, [{ backend: 'bucket', key: 'Accounting/FY2026/invoice.txt' }]);
    assert.equal(replaced.state, 'complete', JSON.stringify(replaced.error));
    assert.equal(c.client.objects.get('ws/Accounting/FY2026/invoice.txt').data.toString(), 'invoice v2');
    const trashed = [...c.client.objects.keys()].filter(k => k.startsWith('ws/.canvas-trash/'));
    assert.equal(trashed.length, 1);
    assert.match(trashed[0], /^ws\/\.canvas-trash\/[0-9a-f-]{36}\/Accounting\/FY2026\/invoice\.txt$/);
    assert.equal(c.client.objects.get(trashed[0]).data.toString(), 'invoice v1');

    // The plan drops the copy: it leaves the listing and can be put back.
    const gone = await c.run(next, [{ backend: 'data', key: next.key, mirror: false }], { source: { backend: 'bucket', key: 'Accounting/FY2026/invoice.txt' } });
    assert.equal(gone.state, 'complete', JSON.stringify(gone.error));
    assert.equal(c.client.objects.has('ws/Accounting/FY2026/invoice.txt'), false);
    assert.equal((await c.stored.getBackend('data').get(next.key)).toString(), 'invoice v2');
    const listed = [];
    for await (const row of c.stored.getBackend('bucket').list()) listed.push(row.key);
    assert.deepEqual(listed, [], 'trash is never listed');
    // Both versions that left the key are in the trash, each restorable by its entry.
    const { items } = await c.stored.listTrash('bucket');
    assert.deepEqual(items.map(i => [i.key, i.sha256]).sort((a, b) => a[1].localeCompare(b[1])),
        [file, next].map(f => ['Accounting/FY2026/invoice.txt', f.checksums.sha256]).sort((a, b) => a[1].localeCompare(b[1])));
    const restored = await c.stored.restoreTrash('bucket', items.find(i => i.sha256 === next.checksums.sha256).id);
    assert.equal(restored.ok, true, JSON.stringify(restored));
    assert.equal(c.client.objects.get('ws/Accounting/FY2026/invoice.txt').data.toString(), 'invoice v2');
    assert.ok((await c.stored.stat(next.id)).locations.some(l => l.backend === 'bucket' && l.key === 'Accounting/FY2026/invoice.txt'));
    assert.deepEqual((await c.stored.listTrash('bucket')).items.map(i => i.sha256), [file.checksums.sha256]);
});

test('a bucket trash entry can be dropped for good, and a taken key refuses a restore', async t => {
    const c = await setup(t);
    const bucket = c.stored.getBackend('bucket');
    const a = await c.put('first'), b = await c.put('second');
    await c.run(a, [{ backend: 'bucket', key: 'notes.txt' }]);
    await c.run(a, [{ backend: 'data', key: a.key, mirror: false }], { source: { backend: 'bucket', key: 'notes.txt' } });
    const [item] = (await c.stored.listTrash('bucket')).items;
    await bucket.createFrom('notes.txt', (await c.stored.getBackend('data').contentFile(b.key)).file, { sha256: b.checksums.sha256 });
    assert.equal((await c.stored.restoreTrash('bucket', item.id)).ok, false);
    assert.equal(await bucket.hasTrashedDirectory(item.id), true);
    assert.equal((await c.stored.discardTrash('bucket', item.id)).ok, true);
    assert.equal(await bucket.hasTrashedDirectory(item.id), false);
    assert.deepEqual([...c.client.objects.keys()], ['ws/notes.txt']);
});

test('an object changed in the bucket behind the index is put back when its removal finds other bytes, and indexed as it is', async t => {
    const c = await setup(t);
    const digest = body => createHash('sha256').update(body).digest('hex');
    const file = await c.put('as indexed');
    await c.run(file, [{ backend: 'bucket', key: 'report.txt' }]);
    // Another tool replaces the object; no scan has seen it yet.
    c.client.add('ws/report.txt', 'changed by another tool');

    const removed = await c.stored.removeObject('bucket', 'report.txt', { ifMatch: digest('as indexed') });
    assert.deepEqual([removed.ok, removed.reason], [false, 'source-changed']);
    assert.deepEqual([...c.client.objects.keys()], ['ws/report.txt']);
    assert.equal(c.client.objects.get('ws/report.txt').data.toString(), 'changed by another tool');
    // The key is indexed under the bytes it holds, read from the bucket once.
    const on = async id => ((await c.stored.stat(id))?.locations || []).filter(l => l.backend === 'bucket').map(l => l.key);
    assert.deepEqual(await on(file.id), []);
    assert.deepEqual(await on(`sha256:${digest('changed by another tool')}`), ['report.txt']);
    assert.deepEqual((await c.stored.listTrash('bucket')).items, []);
});

test('a rename inside a bucket refuses an occupied key and changed bytes, and trash keys cannot be addressed', async t => {
    const c = await setup(t);
    const bucket = c.stored.getBackend('bucket');
    const a = await c.put('alpha'), b = await c.put('beta');
    await c.run(a, [{ backend: 'bucket', key: 'a.txt' }]);
    c.stored.replicas.submit({ id: 'op-b', owner: 'document-2', contentId: b.id, source: { backend: 'data', key: b.key }, replicas: [{ backend: 'bucket', key: 'b.txt' }], release: [] });
    await c.stored.replicas.drain();
    await assert.rejects(bucket.rename('a.txt', 'b.txt', { ifMatch: a.checksums.sha256 }), { code: 'TARGET_EXISTS' });
    await assert.rejects(bucket.rename('a.txt', 'c.txt', { ifMatch: b.checksums.sha256 }), { code: 'PRECONDITION_FAILED' });
    await assert.rejects(bucket.rename('missing.txt', 'c.txt'), { code: 'NOT_FOUND' });
    // Through the store the same refusals keep their reasons, and nothing moves.
    assert.equal((await c.stored.renameObject('bucket', 'a.txt', 'b.txt')).reason, 'target-exists');
    assert.equal((await c.stored.renameObject('bucket', 'a.txt', 'c.txt', { ifMatch: b.checksums.sha256 })).reason, 'precondition-failed');
    c.client.objects.set('ws/taken.txt', { ...c.client.objects.get('ws/b.txt') });
    assert.equal((await c.stored.renameObject('bucket', 'a.txt', 'taken.txt')).reason, 'target-exists', 'an object the index has not seen yet still refuses');
    c.client.objects.delete('ws/taken.txt');
    await assert.rejects(bucket.stat('.canvas-trash/x/a.txt'), { code: 'INVALID_KEY' });
    assert.deepEqual([...c.client.objects.keys()].sort(), ['ws/a.txt', 'ws/b.txt']);
});

test('a content store bucket and a bucket without deletes are not mirror targets', async t => {
    const c = await setup(t, { s3: { permanentDelete: false } });
    assert.equal(c.stored.replicas.capabilities('bucket').retire, false);
    assert.equal(c.stored.replicas.capabilities('bucket').overwrite, false);
    c.stored.addBackend('blobs', { driver: 's3', bucket: 'blobs', client: new FakeS3(), mode: 'cas' });
    assert.equal(c.stored.replicas.capabilities('blobs').retire, false);
    assert.equal(c.stored.getBackendCapabilities('blobs').trash, false);
    assert.equal(c.stored.getBackendCapabilities('home').trash, true);
});

test('a reserved file reports its operation and keeps both reviewed versions once', async t => {
    const { stored, root, put, run } = await setup(t);
    const key = 'Bills/invoice.pdf', backend = 'home';
    const old = await stored.writeObject(backend, key, Buffer.from('old invoice'));
    const incoming = await put('new invoice');
    const blocked = await run(incoming, [{ backend, key }]);
    const conflict = { backend, key, contentId: old.id };
    assert.deepEqual(blocked.error.conflict, conflict);
    await assert.rejects(stored.renameObject(backend, key, 'out.pdf'),
        { code: 'OPERATION_PENDING', statusCode: 409, operationId: blocked.id, state: 'blocked', backend, key });
    await assert.rejects(stored.replicas.keepBoth(blocked.id, { ...conflict, contentId: incoming.id }), { code: 'CONFLICT_CHANGED' });
    const result = await stored.replicas.keepBoth(blocked.id, conflict);
    assert.equal(result.state, 'complete', JSON.stringify(result.error));
    assert.deepEqual(await stored.replicas.keepBoth(blocked.id, conflict), result);
    assert.equal(result.setAside.length, 1);
    const saved = result.setAside[0].key;
    for (const [file, body, id] of [[key, 'new invoice', incoming.id], [saved, 'old invoice', old.id]]) {
        assert.equal(await fs.readFile(path.join(root, backend, file), 'utf8'), body);
        assert.equal((await stored.stat(backend + ':' + file)).id, id);
    }
});
