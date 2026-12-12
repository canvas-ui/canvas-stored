import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import Stored from '../src/index.js';

const sha256 = text => crypto.createHash('sha256').update(text).digest('hex');

async function setup(t, retention = { days: 30 }) {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-maintenance-'));
    const stored = new Stored({ root: path.join(root, 'db'), ...(retention ? { retention } : {}) });
    stored.addBackend('data', { driver: 'cas', root: path.join(root, 'blobs') });
    stored.addBackend('home', { driver: 'file', root: path.join(root, 'home') });
    t.after(async () => { await stored.stop(); await fs.rm(root, { recursive: true, force: true }); });
    const unlinks = [];
    stored.on('object:unlink', event => unlinks.push({ key: event.key, origin: event.origin }));
    return { stored, blobs: path.join(root, 'blobs'), unlinks };
}

test('an unreferenced blob is deleted, indexed or not, and nothing of it is kept', async t => {
    const { stored, blobs, unlinks } = await setup(t);
    const { key } = await stored.put(Buffer.from('nobody names me'), { backends: ['data'] });
    assert.deepEqual(await stored.discardBlob('data', key, { reason: 'unreferenced', keep: true }), { ok: true, key, size: 15, trashId: null });
    await assert.rejects(fs.stat(path.join(blobs, key)), { code: 'ENOENT' });
    assert.deepEqual(unlinks, [{ key, origin: 'maintenance:unreferenced' }]);

    const text = 'left by an interrupted ingest', loose = `${sha256(text).slice(0, 2)}/${sha256(text).slice(2, 4)}/${sha256(text)}`;
    await stored.getBackend('data').put(loose, Buffer.from(text));
    assert.equal((await stored.discardBlob('data', loose, { reason: 'unreferenced' })).ok, true);
    await assert.rejects(fs.stat(path.join(blobs, loose)), { code: 'ENOENT' });
    assert.equal(unlinks.length, 1, 'a blob the index never knew is reported to nobody');
    assert.deepEqual((await stored.listTrash('data')).items, []);
});

test('a damaged blob is kept in trash under the hash of what it holds and cannot be put back; without keep it is deleted', async t => {
    const { stored, blobs, unlinks } = await setup(t);
    const kept = await stored.put(Buffer.from('invoice 1'), { backends: ['data'] });
    const wiped = await stored.put(Buffer.from('invoice 2'), { backends: ['data'] });
    for (const { key } of [kept, wiped]) await fs.writeFile(path.join(blobs, key), 'rotten');
    assert.deepEqual((await stored.getBackend('data').verify()).damaged.sort(), [kept.key, wiped.key].sort());

    const first = await stored.discardBlob('data', kept.key, { reason: 'damaged', keep: true });
    const second = await stored.discardBlob('data', wiped.key, { reason: 'damaged' });
    assert.equal(second.trashId, null);
    assert.deepEqual(unlinks.map(u => u.origin), ['maintenance:damaged', 'maintenance:damaged']);
    for (const { key } of [kept, wiped]) await assert.rejects(fs.stat(path.join(blobs, key)), { code: 'ENOENT' });
    const { items } = await stored.listTrash('data');
    assert.deepEqual(items.map(i => [i.id, i.reason, i.sha256]), [[first.trashId, 'damaged', sha256('rotten')]]);
    assert.deepEqual(await stored.restoreTrash('data', first.trashId), { ok: false, reason: 'damaged-content', id: first.trashId });
    assert.equal((await stored.discardTrash('data', first.trashId)).ok, true);
    assert.equal(await stored.cache.getInfo(`trash:${first.trashId}`), null);

    const expiring = await stored.put(Buffer.from('invoice 3'), { backends: ['data'] });
    await fs.writeFile(path.join(blobs, expiring.key), 'rotten');
    const third = await stored.discardBlob('data', expiring.key, { reason: 'damaged', keep: true });
    await stored.sweepRetained({ now: Date.now() + 31 * 86400000 });
    assert.deepEqual((await stored.listTrash('data')).items, []);
    assert.equal(await stored.cache.getInfo(`trash:${third.trashId}`), null, 'the kept bytes are freed when the window ends');
});

test('without a retention window a damaged blob is deleted; other backends and missing blobs are refused', async t => {
    const { stored, blobs } = await setup(t, null);
    const { key } = await stored.put(Buffer.from('gone for good'), { backends: ['data'] });
    await fs.writeFile(path.join(blobs, key), 'rotten');
    assert.deepEqual(await stored.discardBlob('data', key, { reason: 'damaged', keep: true }), { ok: true, key, size: 6, trashId: null });
    await assert.rejects(fs.stat(path.join(blobs, key)), { code: 'ENOENT' });
    assert.equal((await stored.discardBlob('data', key, { reason: 'unreferenced' })).reason, 'not-found');
    assert.equal((await stored.discardBlob('home', 'a.txt', { reason: 'unreferenced' })).reason, 'not-a-content-store');
    assert.throws(() => stored.discardBlob('data', key, { reason: 'because' }), TypeError);
});
