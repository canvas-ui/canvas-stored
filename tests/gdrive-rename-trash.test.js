import { test } from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import GdriveBackend from '../src/backends/gdrive/index.js';
import { FakeDrive, CREDS } from './helpers/fake-drive.js';

const sha256 = (s) => crypto.createHash('sha256').update(s).digest('hex');
const collect = async (gen) => { const out = []; for await (const x of gen) out.push(x); return out; };
const ID = '0b0f6c1e-6f0a-4f6e-9d53-2a1c3b7d9e10';
const OTHER_ID = '7c9e6679-7425-40de-944b-e07fc1f90ae7';

/** A driver on a fake Drive. `events` collects what the change feed emits,
 * `sent(from)` lists the requests made since `drive.calls.length` was `from`,
 * `beforeUpdate(fn)` runs `fn` once, right before the next metadata update
 * reaches Drive: what someone else did after the driver's checks. */
function setup(config = {}) {
    const drive = new FakeDrive();
    let interlude = null;
    const fetch = async (url, init = {}) => {
        if (init.method === 'PATCH' && interlude) { const run = interlude; interlude = null; run(); }
        return drive.fetch(url, init);
    };
    const backend = new GdriveBackend('gdrive:test', { driver: 'gdrive', ...CREDS, fetch, ...config });
    const events = [];
    for (const ev of ['file:add', 'file:change', 'file:unlink']) backend.on(ev, (p) => events.push([ev, p.key]));
    const sent = (from) => drive.calls.slice(from).map((c) => `${c.method} ${c.path}`);
    const named = (name) => [...drive.files.values()].filter((f) => f.name === name);
    const live = () => collect(backend.list()).then((rows) => rows.map((r) => r.key).sort());
    return { drive, backend, events, sent, named, live, beforeUpdate: (fn) => { interlude = fn; } };
}

test('rename() within a folder is one metadata update: same file, new name, no bytes', async () => {
    const { drive, backend, sent, live } = setup();
    const docs = drive.addFolder('Docs');
    const file = drive.addFile('draft.txt', 'contents', docs.id, 'text/plain');
    await backend.scan();

    const mark = drive.calls.length;
    const scanned = Date.parse(file.modifiedTime);
    const row = await backend.rename('Docs/draft.txt', 'Docs/final.txt', { ifMatch: sha256('contents') });
    assert.equal(row.key, 'Docs/final.txt');
    assert.equal(row.from, 'Docs/draft.txt');
    assert.equal(row.to, 'Docs/final.txt');
    assert.equal(row.sha256, sha256('contents'));
    assert.equal(row.id, file.id);
    assert.equal(row.ino, file.id);
    assert.equal(row.size, 8);
    // The row is the file as the update left it, not as the scan saw it.
    assert.equal(row.modified, Date.parse(drive.files.get(file.id).modifiedTime));
    assert.notEqual(row.modified, scanned);
    assert.equal(drive.files.get(file.id).name, 'final.txt');
    assert.deepEqual(drive.files.get(file.id).parents, [docs.id]);

    const requests = sent(mark);
    assert.equal(requests.filter((r) => r.startsWith('PATCH ')).length, 1);
    assert.ok(!requests.some((r) => r.includes('addParents')), 'the folder did not change');
    assert.ok(!requests.some((r) => r.includes('/upload/') || r.includes('alt=media')), requests.join('\n'));

    assert.equal(await backend.stat('Docs/draft.txt'), null);
    assert.equal((await backend.stat('Docs/final.txt')).checksums.sha256, sha256('contents'));
    assert.equal(backend.nativeUrl('Docs/draft.txt'), null);
    assert.match(backend.nativeUrl('Docs/final.txt'), new RegExp(`/d/${file.id}/view$`));
    assert.deepEqual(await live(), ['Docs/final.txt']);
});

test('rename() across folders reparents the file and creates the folders it needs', async () => {
    const { drive, backend, sent, named, live } = setup();
    const docs = drive.addFolder('Docs');
    const file = drive.addFile('photo.jpg', 'jpeg bytes', docs.id, 'image/jpeg');

    const mark = drive.calls.length;
    const row = await backend.rename('Docs/photo.jpg', 'Photos/2019/trip.jpg');
    assert.equal(row.key, 'Photos/2019/trip.jpg');
    assert.equal(row.sha256, sha256('jpeg bytes'));
    const [year] = named('2019');
    assert.deepEqual(year.parents, [named('Photos')[0].id]);
    assert.equal(drive.files.get(file.id).name, 'trip.jpg');
    assert.deepEqual(drive.files.get(file.id).parents, [year.id], 'one parent: the new folder');
    const moves = sent(mark).filter((r) => r.startsWith('PATCH '));
    assert.equal(moves.length, 1);
    assert.ok(moves[0].includes(`addParents=${year.id}`) && moves[0].includes(`removeParents=${docs.id}`));
    assert.deepEqual(await live(), ['Photos/2019/trip.jpg']);

    // Back into a folder that exists: nothing is created.
    await backend.rename('Photos/2019/trip.jpg', 'Docs/trip.jpg');
    assert.deepEqual(drive.files.get(file.id).parents, [docs.id]);
    assert.equal(named('Docs').length, 1);
});

test('rename() refuses an occupied key, changed bytes and a missing file, and changes nothing', async () => {
    const { drive, backend, sent } = setup();
    const docs = drive.addFolder('Docs');
    const a = drive.addFile('a.txt', 'alpha', docs.id);
    drive.addFile('b.txt', 'beta', docs.id);
    drive.addFolder('folder', docs.id);
    drive.addNativeDoc('Notes', docs.id);
    await backend.scan();

    const mark = drive.calls.length;
    // Another file, a folder and a native document all hold their name.
    for (const taken of ['Docs/b.txt', 'Docs/folder', 'Docs/Notes']) {
        await assert.rejects(backend.rename('Docs/a.txt', taken, { ifMatch: sha256('alpha') }), { code: 'TARGET_EXISTS' });
    }
    // Not the bytes the caller expects.
    await assert.rejects(backend.rename('Docs/a.txt', 'Docs/c.txt', { ifMatch: sha256('beta') }), { code: 'PRECONDITION_FAILED' });
    await assert.rejects(backend.rename('Docs/missing.txt', 'Docs/c.txt'), { code: 'NOT_FOUND' });
    await assert.rejects(backend.rename('Nowhere/a.txt', 'Docs/c.txt'), { code: 'NOT_FOUND' });
    assert.ok(!sent(mark).some((r) => r.startsWith('PATCH ') || r.startsWith('POST ')), 'no update and no folder was sent');
    assert.equal(drive.files.get(a.id).name, 'a.txt');

    // Edited in Drive since this driver last looked: the remembered checksum
    // is not trusted.
    drive.update(a.id, 'alpha, edited elsewhere');
    await assert.rejects(backend.rename('Docs/a.txt', 'Docs/c.txt', { ifMatch: sha256('alpha') }), { code: 'PRECONDITION_FAILED' });
    assert.equal(drive.files.get(a.id).name, 'a.txt');
    const moved = await backend.rename('Docs/a.txt', 'Docs/c.txt', { ifMatch: sha256('alpha, edited elsewhere') });
    assert.equal(moved.sha256, sha256('alpha, edited elsewhere'));

    // Added in Drive since: a name the driver has never listed is still taken.
    drive.addFile('d.txt', 'someone else', docs.id);
    await assert.rejects(backend.rename('Docs/c.txt', 'Docs/d.txt'), { code: 'TARGET_EXISTS' });
    assert.equal(drive.files.get(a.id).name, 'c.txt');

    // Trashed in Drive since: there is nothing at the key to rename.
    drive.trash(a.id);
    await assert.rejects(backend.rename('Docs/c.txt', 'Docs/e.txt'), { code: 'NOT_FOUND' });
    assert.equal(drive.files.get(a.id).name, 'c.txt');
});

test('rename() puts back a file that was edited between its check and its update, and reports one that went', async () => {
    const { drive, backend, events, sent, named, beforeUpdate } = setup();
    const docs = drive.addFolder('Docs');
    const a = drive.addFile('a.txt', 'alpha', docs.id);
    const b = drive.addFile('b.txt', 'beta', docs.id);
    await backend.scan();
    assert.equal(await backend.watch(), true);
    const settle = async () => { await backend.poll(); return events.splice(0); };

    // Drive has no conditional update: the answer of the update is what
    // shows the edit, and the file goes back to its name and folder.
    for (const to of ['Docs/a2.txt', 'Archive/2026/a.txt']) {
        const edit = `alpha, edited before the move to ${to}`;
        const expected = sha256(drive.files.get(a.id).data);
        const mark = drive.calls.length;
        beforeUpdate(() => drive.update(a.id, edit));
        await assert.rejects(backend.rename('Docs/a.txt', to, { ifMatch: expected }), { code: 'PRECONDITION_FAILED' });
        assert.equal(sent(mark).filter((r) => r.startsWith('PATCH ')).length, 2, 'the rename and its reversal');
        assert.equal(drive.files.get(a.id).name, 'a.txt');
        assert.deepEqual(drive.files.get(a.id).parents, [docs.id]);
        assert.equal(await backend.stat(to), null);
        // The edit is someone else's, and the feed reports it where the file is.
        assert.deepEqual(await settle(), [['file:change', 'Docs/a.txt']]);
        assert.equal((await backend.stat('Docs/a.txt')).checksums.sha256, sha256(edit));
    }
    assert.equal(named('2026').length, 1, 'the folder made for the move stays, empty');

    // Deleted after the checks: nothing was renamed, the key stays known
    // until the feed reports the removal.
    beforeUpdate(() => drive.remove(b.id));
    await assert.rejects(backend.rename('Docs/b.txt', 'Docs/b2.txt', { ifMatch: sha256('beta') }), { code: 'NOT_FOUND' });
    assert.deepEqual(await settle(), [['file:unlink', 'Docs/b.txt']]);
    assert.equal(await backend.stat('Docs/b2.txt'), null);
    await backend.stop();
});

test('trashFile() moves a file into the Drive trash under its entry id, and it comes back at the same key', async () => {
    const { drive, backend, sent, live } = setup();
    const docs = drive.addFolder('Docs');
    const file = drive.addFile('invoice.pdf', 'pdf bytes', docs.id, 'application/pdf');
    drive.addFile('other.pdf', 'other', docs.id);
    await backend.scan();

    const mark = drive.calls.length;
    assert.deepEqual(await backend.trashFile('Docs/invoice.pdf', ID), { checksums: { sha256: sha256('pdf bytes') } });
    assert.equal(drive.files.get(file.id).trashed, true);
    assert.deepEqual(drive.files.get(file.id).appProperties, { canvasTrashId: ID });
    assert.ok(!sent(mark).some((r) => r.includes('alt=media')), 'the checksum is the one Drive reports');

    // Out of every listing, lookup and read.
    assert.deepEqual(await live(), ['Docs/other.pdf']);
    assert.deepEqual((await backend.scan()).files.map((f) => f.key), ['Docs/other.pdf']);
    assert.deepEqual(await backend.shape(), { dirs: ['Docs'], files: 1 });
    assert.equal(await backend.stat('Docs/invoice.pdf'), null);
    assert.equal(await backend.get('Docs/invoice.pdf'), null);
    assert.equal(backend.nativeUrl('Docs/invoice.pdf'), null);
    assert.equal(await backend.hasTrashedDirectory(ID), true);
    assert.equal(await backend.hasTrashedDirectory(OTHER_ID), false);
    await assert.rejects(backend.trashFile('Docs/invoice.pdf', OTHER_ID), { code: 'ENOENT' });

    assert.deepEqual(await backend.restoreTrashedDirectory(ID, 'Docs/invoice.pdf'), { ok: true });
    const restored = drive.files.get(file.id);
    assert.equal(restored.trashed, false);
    assert.deepEqual(restored.appProperties, {}, 'the mark is cleared');
    assert.equal(restored.name, 'invoice.pdf');
    assert.deepEqual(restored.parents, [docs.id]);
    assert.equal(restored.data.toString(), 'pdf bytes');
    assert.equal(await backend.hasTrashedDirectory(ID), false);
    const row = await backend.stat('Docs/invoice.pdf');
    assert.equal(row.id, file.id);
    assert.equal(row.checksums.sha256, sha256('pdf bytes'));
    assert.deepEqual(await live(), ['Docs/invoice.pdf', 'Docs/other.pdf']);
    assert.deepEqual(await backend.restoreTrashedDirectory(ID, 'Docs/invoice.pdf'), { ok: false, reason: 'not-found' });
});

test('a restore is refused while the key is taken, and lands under another name and folder when asked to', async () => {
    const { drive, backend, named } = setup();
    const file = drive.addFile('report.txt', 'first', drive.rootId);
    await backend.trashFile('report.txt', ID);
    const replacement = drive.addFile('report.txt', 'second', drive.rootId);

    assert.deepEqual(await backend.restoreTrashedDirectory(ID, 'report.txt'), { ok: false, reason: 'target-exists' });
    assert.equal(drive.files.get(file.id).trashed, true);
    assert.equal(await backend.hasTrashedDirectory(ID), true);
    assert.equal((await backend.get('report.txt')).toString(), 'second');

    assert.deepEqual(await backend.restoreTrashedDirectory(ID, 'Recovered/2026/report (old).txt'), { ok: true });
    const restored = drive.files.get(file.id);
    assert.equal(restored.name, 'report (old).txt');
    assert.deepEqual(restored.parents, [named('2026')[0].id]);
    assert.equal(drive.isTrashed(restored), false);
    assert.equal((await backend.get('Recovered/2026/report (old).txt')).toString(), 'first');
    assert.equal(drive.files.get(replacement.id).data.toString(), 'second');
});

test('a restore recreates the folder when the old one was removed through the driver', async () => {
    const { drive, backend, named } = setup();
    await backend.put('Photos/2019/img.jpg', Buffer.from('pixels'));
    const [oldFolder] = named('2019');
    const [file] = named('img.jpg');
    await backend.trashFile('Photos/2019/img.jpg', ID);
    assert.equal(await backend.deleteContainer('Photos'), true);

    assert.deepEqual(await backend.restoreTrashedDirectory(ID, 'Photos/2019/img.jpg'), { ok: true });
    const folders = named('2019');
    assert.equal(folders.length, 2, 'a new folder beside the trashed one');
    const fresh = folders.find((f) => f.id !== oldFolder.id);
    assert.deepEqual(drive.files.get(file.id).parents, [fresh.id]);
    assert.equal(drive.isTrashed(drive.files.get(file.id)), false);
    assert.equal((await backend.get('Photos/2019/img.jpg')).toString(), 'pixels');
    assert.deepEqual((await backend.scan()).files.map((f) => f.key), ['Photos/2019/img.jpg']);
});

test('a folder trashed in Drive behind the driver does not swallow a restore or a rename', async () => {
    const { drive, backend, events, named } = setup();
    await backend.put('Photos/2019/img.jpg', Buffer.from('pixels'));
    await backend.put('Photos/2019/kept.jpg', Buffer.from('kept'));
    await backend.put('Inbox/new.jpg', Buffer.from('new'));
    const [photos] = named('Photos');
    const [img] = named('img.jpg');
    const [fresh] = named('new.jpg');
    await backend.trashFile('Photos/2019/img.jpg', ID);
    // The driver still remembers Photos/2019; Drive has it in the trash.
    drive.trash(photos.id);

    assert.deepEqual(await backend.restoreTrashedDirectory(ID, 'Photos/2019/img.jpg'), { ok: true });
    assert.equal(drive.isTrashed(drive.files.get(img.id)), false, 'restored into a live folder');
    assert.equal(named('Photos').length, 2);
    assert.equal((await backend.get('Photos/2019/img.jpg')).toString(), 'pixels');
    // What the trashed folder held is reported gone, as the change feed would.
    assert.deepEqual(events, [['file:unlink', 'Photos/2019/kept.jpg']]);

    // The same for a rename into a remembered folder that is gone.
    const [live2019] = named('2019').filter((f) => !drive.isTrashed(f));
    drive.trash(live2019.parents[0]);
    events.length = 0;
    const row = await backend.rename('Inbox/new.jpg', 'Photos/2019/new.jpg', { ifMatch: sha256('new') });
    assert.equal(row.key, 'Photos/2019/new.jpg');
    assert.equal(drive.isTrashed(drive.files.get(fresh.id)), false);
    assert.deepEqual(events, [['file:unlink', 'Photos/2019/img.jpg']]);
    assert.deepEqual((await backend.scan()).files.map((f) => f.key), ['Photos/2019/new.jpg']);

    // And for a remembered folder that was deleted outright: Drive refuses
    // it as a parent, and the file goes into a new folder of that name.
    const [deleted] = named('2019').filter((f) => !drive.isTrashed(f));
    drive.remove(deleted.id);
    await backend.put('Inbox/late.jpg', Buffer.from('late'));
    events.length = 0;
    assert.equal((await backend.rename('Inbox/late.jpg', 'Photos/2019/late.jpg')).key, 'Photos/2019/late.jpg');
    const folder = drive.files.get(named('late.jpg')[0].parents[0]);
    assert.equal(folder.name, '2019');
    assert.notEqual(folder.id, deleted.id);
    assert.deepEqual(events, [['file:unlink', 'Photos/2019/new.jpg']]);
});

test('dropTrashedDirectory() deletes the trashed file for good', async () => {
    const { drive, backend, beforeUpdate } = setup();
    const file = drive.addFile('old.txt', 'old');
    const kept = drive.addFile('kept.txt', 'kept');
    await backend.trashFile('old.txt', ID);
    await backend.trashFile('kept.txt', OTHER_ID);

    await backend.dropTrashedDirectory(ID);
    assert.equal(drive.files.has(file.id), false);
    assert.equal(drive.files.get(kept.id).trashed, true, 'another entry is untouched');
    assert.equal(await backend.hasTrashedDirectory(ID), false);
    assert.deepEqual(await backend.restoreTrashedDirectory(ID, 'old.txt'), { ok: false, reason: 'not-found' });
    await backend.dropTrashedDirectory(ID);
    assert.equal(await backend.hasTrashedDirectory(OTHER_ID), true);

    // Emptied from Drive's trash while a restore was under way.
    beforeUpdate(() => drive.remove(kept.id));
    assert.deepEqual(await backend.restoreTrashedDirectory(OTHER_ID, 'kept.txt'), { ok: false, reason: 'not-found' });
    assert.equal(await backend.stat('kept.txt'), null);
});

test('only a file trashed under an entry id answers to it', async () => {
    const { drive, backend } = setup();
    const plain = drive.addFile('plain.txt', 'plain');
    // Trashed without an entry (delete()), or by the user in Drive.
    assert.equal(await backend.delete('plain.txt'), true);
    assert.deepEqual(drive.files.get(plain.id).appProperties, {});
    assert.equal(await backend.hasTrashedDirectory(ID), false);
    // A marked file the user took out of the trash again is a live file.
    const back = drive.addFile('back.txt', 'back');
    await backend.trashFile('back.txt', ID);
    drive.untrash(back.id);
    assert.equal(await backend.hasTrashedDirectory(ID), false);
    await backend.dropTrashedDirectory(ID);
    assert.equal(drive.files.has(back.id), true);
    for (const bad of ['', "x' or name contains '", 'a/b', 'x'.repeat(65)]) {
        await assert.rejects(backend.hasTrashedDirectory(bad), /invalid trash id/);
        await assert.rejects(backend.trashFile('back.txt', bad), /invalid trash id/);
    }
});

test('a file someone took out of the Drive trash loses its mark, and its old trash entry never claims it again', async () => {
    const { drive, backend, events, sent } = setup();
    const seen = drive.addFile('seen.txt', 'seen by the feed');
    const walked = drive.addFile('walked.txt', 'seen by a scan');
    await backend.scan();
    assert.equal(await backend.watch(), true);
    await backend.trashFile('seen.txt', ID);
    await backend.trashFile('walked.txt', OTHER_ID);

    // The feed reports the file as new, which it is to the index. It lists
    // the file twice, once per change; the mark is cleared once.
    drive.untrash(seen.id);
    const mark = drive.calls.length;
    await backend.poll();
    assert.deepEqual(events.splice(0), [['file:add', 'seen.txt']]);
    assert.deepEqual(drive.files.get(seen.id).appProperties, {});
    assert.equal(sent(mark).filter((r) => r.startsWith('PATCH ')).length, 1);
    await backend.poll();
    assert.deepEqual(events, [], 'clearing the mark is not reported back');
    await backend.stop();
    // Without the feed, the next listing does the same.
    drive.untrash(walked.id);
    assert.deepEqual((await backend.scan()).files.map((f) => f.key).sort(), ['seen.txt', 'walked.txt']);
    assert.deepEqual(drive.files.get(walked.id).appProperties, {});

    // Trashed once more, by its owner: the entries hold nothing, and
    // dropping them deletes nothing.
    for (const [file, id] of [[seen, ID], [walked, OTHER_ID]]) {
        drive.trash(file.id);
        assert.equal(await backend.hasTrashedDirectory(id), false);
        assert.deepEqual(await backend.restoreTrashedDirectory(id, file.name), { ok: false, reason: 'not-found' });
        await backend.dropTrashedDirectory(id);
        assert.equal(drive.files.has(file.id), true);
    }
});

test('a backend that deletes permanently or is read-only keeps no trash', async () => {
    for (const config of [{ permanentDelete: true }, { readOnly: true }]) {
        const { drive, backend } = setup(config);
        const file = drive.addFile('a.txt', 'a');
        await assert.rejects(backend.trashFile('a.txt', ID), /keeps no trash/);
        assert.equal(drive.files.get(file.id).trashed, false);
    }
});

test('the change feed stays silent about what the driver itself uploaded, renamed, trashed, restored and dropped', async () => {
    const { drive, backend, events } = setup();
    const docs = drive.addFolder('Docs');
    const keep = drive.addFile('keep.txt', 'keep', docs.id);
    await backend.scan();
    assert.equal(await backend.watch(), true);
    const settle = async () => { await backend.poll(); return events.splice(0); };

    await backend.put('Docs/new.txt', Buffer.from('new'));
    assert.deepEqual(await settle(), [], 'own upload');

    await backend.rename('Docs/new.txt', 'Docs/renamed.txt');
    assert.deepEqual(await settle(), [], 'own rename in place');
    await backend.rename('Docs/renamed.txt', 'Archive/2026/renamed.txt');
    assert.deepEqual(await settle(), [], 'own rename into a new folder');

    await backend.trashFile('Archive/2026/renamed.txt', ID);
    assert.deepEqual(await settle(), [], 'own trash is not a foreign deletion');
    await backend.restoreTrashedDirectory(ID, 'Archive/2026/renamed.txt');
    assert.deepEqual(await settle(), [], 'own restore is not a new file');
    await backend.trashFile('Archive/2026/renamed.txt', ID);
    await backend.restoreTrashedDirectory(ID, 'Docs/elsewhere.txt');
    assert.deepEqual(await settle(), [], 'own restore under another key');
    await backend.trashFile('Docs/elsewhere.txt', ID);
    await backend.dropTrashedDirectory(ID);
    assert.deepEqual(await settle(), [], 'own permanent delete');

    // The feed still reports what others do, also to files this driver moved.
    await backend.rename('Docs/keep.txt', 'Docs/kept.txt');
    drive.update(keep.id, 'edited elsewhere');
    assert.deepEqual(await settle(), [['file:change', 'Docs/kept.txt']]);
    drive.trash(keep.id);
    assert.deepEqual(await settle(), [['file:unlink', 'Docs/kept.txt']]);
    await backend.stop();
});

test('rows carry the SHA-256 Drive reports, which is what vouches for an upload', async () => {
    const { default: fs } = await import('node:fs/promises');
    const { default: os } = await import('node:os');
    const { default: path } = await import('node:path');
    const { backend, named } = setup();
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'gdrive-row-'));
    try {
        const file = path.join(dir, 'staged');
        // A PNG signature: the type comes from the bytes, the name has no say.
        const png = Buffer.concat([Buffer.from('89504e470d0a1a0a0000000d49484452', 'hex'), Buffer.alloc(32)]);
        await fs.writeFile(file, png);
        const row = await backend.createFrom('Photos/pixel.bin', file);
        assert.equal(row.checksums.sha256, crypto.createHash('sha256').update(png).digest('hex'));
        assert.equal(row.size, png.length);
        assert.equal(row.mimeType, 'image/png');
        assert.equal(named('pixel.bin')[0].mimeType, 'image/png');
        await assert.rejects(backend.createFrom('Photos/pixel.bin', file), { code: 'EEXIST' });
        await fs.writeFile(file, 'plain words');
        assert.equal((await backend.commit('Photos/notes.txt', file)).key, 'Photos/notes.txt');
        assert.equal(named('notes.txt')[0].mimeType, 'text/plain');
    } finally { await fs.rm(dir, { recursive: true, force: true }); }
});
