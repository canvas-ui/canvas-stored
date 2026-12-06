import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import Stored from '../src/index.js';

for (const [label, snapshot] of [
    ['incomplete walk', { files: [], complete: false }],
    ['failed driver', { ok: false, reason: 'offline' }],
    ['failed driver with empty files', { ok: false, files: [], reason: 'offline' }],
    ['missing snapshot', undefined],
]) {
    test(`${label} never removes existing locations`, async t => {
        const root = await fs.mkdtemp(path.join(os.tmpdir(), 'canvas-scan-safety-'));
        const home = path.join(root, 'home');
        await fs.mkdir(home);
        const stored = new Stored({ root: path.join(root, 'index') });
        stored.addBackend('home', { driver: 'file', root: home, watch: false });
        t.after(async () => { await stored.stop(); await fs.rm(root, { recursive: true, force: true }); });
        await stored.writeObject('home', 'Architecture/Kitchen/plan.txt', Buffer.from('keep'));
        const before = structuredClone(stored.index.get('home:Architecture/Kitchen/plan.txt'));
        const mock = t.mock.method(stored.getBackend('home'), 'scan', async () => snapshot);
        const result = await stored.scan('home');
        assert.equal(result.complete, false);
        assert.deepEqual(stored.index.get('home:Architecture/Kitchen/plan.txt'), before);
        mock.mock.restore();
        assert.equal((await stored.scan('home')).complete, true);
        assert.equal(stored.index.get('home:Architecture/Kitchen/plan.txt').id, before.id);
    });
}

test('a watcher event that arrives after the store stopped is left for the next scan', async t => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'canvas-late-event-'));
    const home = path.join(root, 'home');
    await fs.mkdir(home);
    t.after(() => fs.rm(root, { recursive: true, force: true }));
    const open = () => {
        const stored = new Stored({ root: path.join(root, 'index') });
        stored.addBackend('home', { driver: 'file', root: home, watch: false });
        return stored;
    };
    let stored = open();
    const backend = stored.getBackend('home');
    await fs.writeFile(path.join(home, 'late.txt'), 'hashed while the store was stopping');
    await stored.stop();
    // The backend finished hashing only now: the index is closed.
    assert.doesNotThrow(() => backend.emit('file:add', { backend: 'home', key: 'late.txt', checksums: { sha256: 'a'.repeat(64) }, size: 35, modified: Date.now() }));
    stored = open();
    t.after(() => stored.stop());
    assert.equal(await stored.stat('home:late.txt'), null);
    assert.equal((await stored.scan('home')).count, 1);
    assert.notEqual(await stored.stat('home:late.txt'), null);
});
