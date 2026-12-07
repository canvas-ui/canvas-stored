import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import { createHash } from 'node:crypto';
import Stored from '../src/index.js';
import { FakeDrive, CREDS } from './helpers/fake-drive.js';

const sha256 = body => createHash('sha256').update(body).digest('hex');
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** A store with a blob store and a Drive backend on a fake Drive, its change
 * feed open. `run` submits a plan for one owner and drains the executor,
 * `quiet` polls the feed and returns what the driver emitted since the last
 * call, `sent(from)` lists the Drive requests made since call number `from`,
 * `live` the names of the files Drive shows outside its trash,
 * `beforeUpdate(fn)` runs `fn` once, right before the next metadata update
 * reaches Drive. */
async function setup(t, { drive: config = {}, retention = { days: 30 } } = {}) {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-drive-replica-'));
    const drive = new FakeDrive();
    let interlude = null;
    const fetch = async (url, init = {}) => {
        if (init.method === 'PATCH' && interlude) { const run = interlude; interlude = null; run(); }
        return drive.fetch(url, init);
    };
    const stored = new Stored({ root: path.join(root, 'state'), checksums: ['sha256'], retention, replication: { autoStart: false } });
    stored.on('error', () => {});
    t.after(async () => { await stored.stop(); await fs.rm(root, { recursive: true, force: true }); });
    stored.addBackend('data', { driver: 'cacache', root: path.join(root, 'data') });
    const backend = stored.addBackend('drive', { driver: 'gdrive', ...CREDS, fetch, ...config });
    assert.equal(await backend.watch(), true);
    const events = [];
    for (const ev of ['file:add', 'file:change', 'file:unlink']) backend.on(ev, e => events.push([ev, e.key]));
    const put = body => stored.put(Buffer.from(body), { backends: ['data'] });
    let seq = 0;
    const run = async (file, replicas, extra = {}) => {
        const id = `op-${++seq}`;
        stored.replicas.submit({ id, owner: 'document-1', contentId: file.id, source: { backend: 'data', key: file.key }, replicas, release: [], ...extra });
        await stored.replicas.drain();
        return stored.replicas.get(id);
    };
    const quiet = async () => { await backend.poll(); return events.splice(0); };
    const sent = from => drive.calls.slice(from).map(c => `${c.method} ${c.path}`);
    const binaries = () => [...drive.files.values()].filter(f => f.data);
    const live = () => binaries().filter(f => !drive.isTrashed(f)).map(f => f.name);
    const at = async file => (await stored.stat(file.id)).locations.filter(l => l.backend === 'drive').map(l => l.key);
    return { stored, drive, backend, put, run, quiet, sent, binaries, live, at, beforeUpdate: fn => { interlude = fn; } };
}

test('a Drive folder is a mirror target: place, move without an upload, replace, retire, restore', async t => {
    const c = await setup(t);
    assert.deepEqual(c.stored.replicas.capabilities('drive'), { available: true, create: true, retire: true, directories: false, overwrite: true });
    assert.equal(c.stored.getBackendCapabilities('drive').trash, true);

    const v1 = await c.put('beach, first export');
    const placed = await c.run(v1, [{ backend: 'drive', key: 'Photos/2019/beach.jpg' }]);
    assert.equal(placed.state, 'complete', JSON.stringify(placed.error));
    const [first] = c.binaries();
    assert.equal(first.name, 'beach.jpg');
    assert.equal(first.data.toString(), 'beach, first export');
    assert.deepEqual(await c.at(v1), ['Photos/2019/beach.jpg']);
    assert.deepEqual(await c.quiet(), [], 'the feed does not report the upload back');

    // The plan changes only the key: Drive renames and reparents the file it
    // has. Nothing is staged, uploaded or downloaded.
    const moves = [];
    c.stored.on('file:move', e => moves.push([e.from.key, e.to.key]));
    let mark = c.drive.calls.length;
    const moved = await c.run(v1, [{ backend: 'drive', key: 'Photos/Trips/2019/beach-day.jpg' }]);
    assert.equal(moved.state, 'complete', JSON.stringify(moved.error));
    assert.equal(moved.stageKey, undefined);
    assert.deepEqual(c.binaries(), [first], 'still the one file');
    assert.equal(first.name, 'beach-day.jpg');
    assert.equal(c.drive.files.get(first.parents[0]).name, '2019');
    assert.equal(c.drive.files.get(c.drive.files.get(first.parents[0]).parents[0]).name, 'Trips');
    const requests = c.sent(mark);
    assert.equal(requests.filter(r => r.startsWith('PATCH ')).length, 1, requests.join('\n'));
    assert.ok(!requests.some(r => r.includes('/upload/') || r.includes('alt=media')), requests.join('\n'));
    assert.deepEqual(await c.at(v1), ['Photos/Trips/2019/beach-day.jpg']);
    assert.deepEqual(c.stored.replicas.owner('document-1').replicas.map(r => r.key), ['Photos/Trips/2019/beach-day.jpg']);
    assert.deepEqual(moves, [['Photos/2019/beach.jpg', 'Photos/Trips/2019/beach-day.jpg']], 'consumers see one move');
    assert.equal((await c.stored.listTrash('drive')).items.length, 0);
    assert.deepEqual(await c.quiet(), [], 'the feed does not report the rename back');
    // A scan agrees with the index and reads no bytes.
    mark = c.drive.calls.length;
    assert.equal((await c.stored.scan('drive')).count, 1);
    assert.ok(!c.sent(mark).some(r => r.includes('alt=media')));
    assert.deepEqual(await c.at(v1), ['Photos/Trips/2019/beach-day.jpg']);

    // New content at the same key: the old version goes to Drive's trash
    // under a trash entry id, then the new one is uploaded.
    const v2 = await c.put('beach, second export');
    const replaced = await c.run(v2, [{ backend: 'drive', key: 'Photos/Trips/2019/beach-day.jpg' }]);
    assert.equal(replaced.state, 'complete', JSON.stringify(replaced.error));
    assert.deepEqual(c.live(), ['beach-day.jpg']);
    const second = c.binaries().find(f => f !== first);
    assert.equal(second.data.toString(), 'beach, second export');
    assert.deepEqual(second.parents, first.parents);
    assert.equal(first.trashed, true);
    assert.equal(first.data.toString(), 'beach, first export');
    const firstEntry = first.appProperties.canvasTrashId;
    assert.match(firstEntry, UUID);
    assert.equal(await c.backend.hasTrashedDirectory(firstEntry), true);
    assert.deepEqual(await c.at(v1), []);
    assert.deepEqual(await c.at(v2), ['Photos/Trips/2019/beach-day.jpg']);
    assert.deepEqual(await c.quiet(), [], 'the feed does not report the replacement back');

    // The plan drops the copy: it leaves every listing and can be put back.
    const gone = await c.run(v2, [{ backend: 'data', key: v2.key, mirror: false }]);
    assert.equal(gone.state, 'complete', JSON.stringify(gone.error));
    assert.deepEqual(c.live(), []);
    assert.equal(second.trashed, true);
    assert.deepEqual(await c.at(v2), []);
    const listed = [];
    for await (const row of c.backend.list()) listed.push(row.key);
    assert.deepEqual(listed, [], 'trash is never listed');
    assert.equal((await c.stored.scan('drive')).count, 0);
    assert.deepEqual(await c.quiet(), [], 'the feed does not report the removal as a foreign deletion');
    // Both versions that left the key are in the trash, each under the id
    // its Drive file is marked with.
    const { items } = await c.stored.listTrash('drive');
    assert.deepEqual(items.map(i => [i.key, i.type, i.sha256, i.id]).sort((a, b) => a[2].localeCompare(b[2])), [
        ['Photos/Trips/2019/beach-day.jpg', 'file', sha256('beach, first export'), firstEntry],
        ['Photos/Trips/2019/beach-day.jpg', 'file', sha256('beach, second export'), second.appProperties.canvasTrashId],
    ].sort((a, b) => a[2].localeCompare(b[2])));
    const entry = items.find(i => i.sha256 === sha256('beach, second export'));

    const restored = await c.stored.restoreTrash('drive', entry.id);
    assert.equal(restored.ok, true, JSON.stringify(restored));
    assert.deepEqual(c.live(), ['beach-day.jpg']);
    assert.equal(second.trashed, false);
    assert.deepEqual(second.appProperties, {});
    assert.deepEqual(await c.at(v2), ['Photos/Trips/2019/beach-day.jpg']);
    assert.deepEqual((await c.stored.listTrash('drive')).items.map(i => i.id), [firstEntry]);
    assert.deepEqual(await c.quiet(), [], 'the feed does not report the restore as a new file');

    // The replaced version is restorable too, but not over the file that is
    // there now; dropping its entry deletes it from Drive for good.
    assert.equal((await c.stored.restoreTrash('drive', firstEntry)).ok, false);
    assert.equal(first.trashed, true);
    assert.equal((await c.stored.discardTrash('drive', firstEntry)).ok, true);
    assert.equal(c.drive.files.has(first.id), false);
    assert.equal(await c.backend.hasTrashedDirectory(firstEntry), false);
    assert.deepEqual(c.binaries(), [second]);
    assert.equal((await c.stored.listTrash('drive')).items.length, 0);
    assert.deepEqual(await c.quiet(), []);
});

test('Stored renames a Drive file with one update, and Drive alone says whether the rename may happen', async t => {
    const c = await setup(t);
    const docs = c.drive.addFolder('Docs');
    const report = c.drive.addFile('report.txt', 'quarterly report', docs.id, 'text/plain');
    assert.equal((await c.stored.scan('drive')).count, 1);
    const id = `sha256:${sha256('quarterly report')}`;
    const location = async () => (await c.stored.stat(id)).locations.find(l => l.backend === 'drive');

    let mark = c.drive.calls.length;
    const moved = await c.stored.renameObject('drive', 'Docs/report.txt', 'Docs/2026/report-q1.txt', { ifMatch: sha256('quarterly report') });
    assert.equal(moved.ok, true, JSON.stringify(moved));
    assert.equal(moved.row.sha256, sha256('quarterly report'));
    assert.equal(report.name, 'report-q1.txt');
    assert.equal(c.drive.files.get(report.parents[0]).name, '2026');
    const requests = c.sent(mark);
    assert.equal(requests.filter(r => r.startsWith('PATCH ')).length, 1, requests.join('\n'));
    assert.ok(!requests.some(r => r.includes('/upload/') || r.includes('alt=media')), requests.join('\n'));
    // The index holds what the update answered: no request followed it.
    assert.ok(requests.at(-1).startsWith('PATCH '), requests.join('\n'));
    const placed = await location();
    assert.deepEqual([placed.key, placed.size, placed.mtime, placed.ino],
        ['Docs/2026/report-q1.txt', 16, Date.parse(report.modifiedTime), report.id]);
    assert.deepEqual(await c.quiet(), [], 'the feed does not report the rename back');

    // A name taken in Drive that the index has never seen.
    const folder = report.parents[0];
    c.drive.addFile('taken.txt', 'someone else', folder);
    mark = c.drive.calls.length;
    let refused = await c.stored.renameObject('drive', 'Docs/2026/report-q1.txt', 'Docs/2026/taken.txt', { ifMatch: sha256('quarterly report') });
    assert.deepEqual([refused.ok, refused.reason], [false, 'target-exists']);
    // Bytes the index has not heard of yet.
    c.drive.update(report.id, 'edited in Drive');
    refused = await c.stored.renameObject('drive', 'Docs/2026/report-q1.txt', 'Docs/2026/final.txt', { ifMatch: sha256('quarterly report') });
    assert.deepEqual([refused.ok, refused.reason], [false, 'precondition-failed']);
    assert.ok(!c.sent(mark).some(r => r.startsWith('PATCH ')), 'nothing was changed');
    assert.equal(report.name, 'report-q1.txt');
    assert.equal((await location()).key, 'Docs/2026/report-q1.txt');
    // A file Drive no longer has.
    c.drive.remove(report.id);
    refused = await c.stored.renameObject('drive', 'Docs/2026/report-q1.txt', 'Docs/2026/final.txt', { ifMatch: sha256('quarterly report') });
    assert.deepEqual([refused.ok, refused.reason], [false, 'not-found']);
    assert.equal((await location()).key, 'Docs/2026/report-q1.txt', 'the removal is the feed\'s to report');
});

test('a copy edited in Drive while a plan moves it stays at its key, and the new key gets the document', async t => {
    const c = await setup(t);
    const file = await c.put('as planned');
    await c.run(file, [{ backend: 'drive', key: 'Docs/a.txt' }]);
    const [copy] = c.binaries();
    const docs = copy.parents[0];

    // The edit lands after the driver compared the bytes and before its
    // update, which Drive cannot make conditional.
    c.beforeUpdate(() => c.drive.update(copy.id, 'edited in between'));
    const moved = await c.run(file, [{ backend: 'drive', key: 'Docs/b.txt' }]);
    assert.deepEqual([moved.state, moved.error?.code], ['blocked', 'source-changed']);

    // Nobody's bytes are lost: the edit is where its author left it, out of
    // the trash, and the document was uploaded to its new key.
    assert.deepEqual([copy.name, copy.parents[0], copy.data.toString()], ['a.txt', docs, 'edited in between']);
    assert.equal(c.drive.isTrashed(copy), false);
    assert.deepEqual(copy.appProperties, {});
    const [uploaded] = c.binaries().filter(f => f !== copy);
    assert.deepEqual([uploaded.name, uploaded.parents[0], uploaded.data.toString()], ['b.txt', docs, 'as planned']);
    assert.ok((await c.at(file)).includes('Docs/b.txt'));
    assert.equal((await c.backend.stat('Docs/a.txt')).checksums.sha256, sha256('edited in between'));
});

test('a version replaced on Drive comes back from its trash once the key is free', async t => {
    const c = await setup(t);
    const key = 'Docs/contract.pdf';
    const v1 = await c.put('contract draft'), v2 = await c.put('contract signed');
    await c.run(v1, [{ backend: 'drive', key }]);
    const [first] = c.binaries();
    assert.equal((await c.run(v2, [{ backend: 'drive', key }])).state, 'complete');
    const firstEntry = first.appProperties.canvasTrashId;
    // The current version leaves through the public API, also into the trash.
    assert.equal((await c.stored.removeObject('drive', key, { ifMatch: sha256('contract signed') })).ok, true);
    assert.deepEqual(c.live(), []);

    const restored = await c.stored.restoreTrash('drive', firstEntry);
    assert.equal(restored.ok, true, JSON.stringify(restored));
    assert.equal(first.trashed, false);
    assert.equal((await c.stored.getByUrl(`stored://drive/${key}`)).toString(), 'contract draft');
    assert.deepEqual(await c.at(v1), [key]);
    assert.deepEqual(await c.quiet(), []);
});

test('a Drive trash entry is refused while its key is taken, dropped on request, and swept after the retention window', async t => {
    const c = await setup(t);
    const a = await c.put('first'), b = await c.put('second');
    await c.run(a, [{ backend: 'drive', key: 'notes.txt' }]);
    await c.run(a, [{ backend: 'data', key: a.key, mirror: false }]);
    const [item] = (await c.stored.listTrash('drive')).items;
    assert.equal(item.key, 'notes.txt');
    const taken = c.drive.addFile('notes.txt', 'written in Drive since');

    const refused = await c.stored.restoreTrash('drive', item.id);
    assert.deepEqual([refused.ok, refused.reason], [false, 'precondition-failed']);
    assert.equal(await c.backend.hasTrashedDirectory(item.id), true);
    assert.equal((await c.stored.listTrash('drive')).items.length, 1);
    assert.equal((await c.stored.discardTrash('drive', item.id)).ok, true);
    assert.equal(await c.backend.hasTrashedDirectory(item.id), false);
    assert.deepEqual(c.binaries(), [taken]);
    assert.equal((await c.stored.listTrash('drive')).items.length, 0);

    // An entry nobody restored is deleted from Drive when its window ends.
    await c.run(b, [{ backend: 'drive', key: 'Later/b.txt' }], { owner: 'document-2' });
    await c.run(b, [{ backend: 'data', key: b.key, mirror: false }], { owner: 'document-2' });
    const expired = c.binaries().find(f => f.name === 'b.txt');
    assert.equal(expired.trashed, true);
    await c.stored.sweepRetained({ now: Date.now() + 29 * 86_400_000 });
    assert.equal(c.drive.files.has(expired.id), true);
    await c.stored.sweepRetained({ now: Date.now() + 31 * 86_400_000 });
    assert.equal(c.drive.files.has(expired.id), false);
    assert.equal((await c.stored.listTrash('drive')).items.length, 0);
});

test('a retired Drive copy is restored after its folder was removed', async t => {
    const c = await setup(t);
    const file = await c.put('pixels');
    const key = 'Photos/2019/img.jpg';
    await c.run(file, [{ backend: 'drive', key }]);
    await c.run(file, [{ backend: 'data', key: file.key, mirror: false }]);
    const [item] = (await c.stored.listTrash('drive')).items;
    const old = [...c.drive.files.values()].find(f => f.name === 'Photos');
    assert.equal((await c.stored.removeDirectory('drive', 'Photos')).ok, true);
    assert.equal(old.trashed, true);

    const restored = await c.stored.restoreTrash('drive', item.id);
    assert.equal(restored.ok, true, JSON.stringify(restored));
    const [img] = c.binaries();
    assert.equal(c.drive.isTrashed(img), false);
    const folder = c.drive.files.get(img.parents[0]);
    assert.equal(folder.name, '2019');
    assert.notEqual(c.drive.files.get(folder.parents[0]).id, old.id, 'a new Photos folder');
    assert.deepEqual(await c.at(file), [key]);
    assert.equal((await c.stored.getByUrl(`stored://drive/${key}`)).toString(), 'pixels');
    assert.deepEqual(await c.quiet(), []);
});

test('a copy edited in Drive behind the index is put back when its removal finds other bytes', async t => {
    const c = await setup(t);
    const file = await c.put('as indexed');
    await c.run(file, [{ backend: 'drive', key: 'report.txt' }]);
    const [report] = c.binaries();
    // Edited in Drive; the change feed has not delivered it yet.
    c.drive.update(report.id, 'edited in Drive');

    const removed = await c.stored.removeObject('drive', 'report.txt', { ifMatch: sha256('as indexed') });
    assert.deepEqual([removed.ok, removed.reason], [false, 'source-changed']);
    assert.equal(report.trashed, false, 'the file is back');
    assert.deepEqual(report.appProperties, {});
    assert.equal(report.name, 'report.txt');
    assert.equal(report.data.toString(), 'edited in Drive');
    assert.deepEqual(c.live(), ['report.txt']);
    assert.equal((await c.backend.stat('report.txt')).checksums.sha256, sha256('edited in Drive'));
    // The index follows the bytes: the key holds the edit, not what was to be removed.
    assert.deepEqual(await c.at(file), []);
    assert.deepEqual((await c.stored.stat(`sha256:${sha256('edited in Drive')}`)).locations.filter(l => l.backend === 'drive').map(l => l.key), ['report.txt']);
});

test('a Drive backend that deletes permanently, and a store without a retention window, are copy-only targets', async t => {
    const permanent = await setup(t, { drive: { permanentDelete: true } });
    const unretained = await setup(t, { retention: null });
    for (const c of [permanent, unretained]) {
        const capabilities = c.stored.replicas.capabilities('drive');
        assert.deepEqual([capabilities.create, capabilities.retire, capabilities.overwrite], [true, false, false]);
        const file = await c.put('copy me');
        assert.throws(() => c.stored.replicas.submit({ id: 'mirror', owner: 'd', contentId: file.id, source: { backend: 'data', key: file.key },
            replicas: [{ backend: 'drive', key: 'a.txt' }], release: [] }), { code: 'UNSUPPORTED_RETIRE' });
        const copied = await c.run(file, [{ backend: 'drive', key: 'a.txt', mirror: false }]);
        assert.equal(copied.state, 'complete', JSON.stringify(copied.error));
        assert.deepEqual(c.live(), ['a.txt']);
    }
    assert.equal(permanent.stored.getBackendCapabilities('drive').trash, false);
    assert.equal(unretained.stored.getBackendCapabilities('drive').trash, true);
});
