import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, stat, unlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import FileBackend from '../src/backends/file/index.js';

test('local replicas can be edited independently and outlive their staging file', async t => {
    const root = await mkdtemp(join(tmpdir(), 'stored-replica-'));
    const backend = new FileBackend('local', { root });
    t.after(async () => { await backend.stop(); await rm(root, { recursive: true, force: true }); });
    const source = join(root, 'source');
    await writeFile(source, 'original');
    await backend.commit('first', source);
    await backend.createFrom('second', source);
    const first = join(root, 'first');
    assert.notEqual((await stat(source)).ino, (await stat(first)).ino);
    await writeFile(first, 'edited');
    assert.equal(await readFile(source, 'utf8'), 'original');
    await unlink(source);
    assert.equal(await readFile(join(root, 'second'), 'utf8'), 'original');
    assert.equal(await readFile(first, 'utf8'), 'edited');
});
