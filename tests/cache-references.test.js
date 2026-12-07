import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import { createHash } from 'node:crypto';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import cacache from 'cacache';
import Cache from '../src/cache/index.js';
import CacacheBackend from '../src/backends/cacache/index.js';
import { blobKey } from '../src/cache/references.js';

const sha = text => createHash('sha256').update(text).digest('hex');
const exists = file => fs.stat(file).then(() => true, () => false);
const contentCount = async root => {
    const found = await fs.readdir(path.join(root, 'content-v2'), { recursive: true, withFileTypes: true }).catch(() => []);
    return found.filter(entry => entry.isFile()).length;
};

async function stores(t) {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-references-'));
    const cache = new Cache({ path: path.join(root, 'cache') });
    const backend = new CacacheBackend('data', { root: path.join(root, 'data') });
    t.after(async () => { await cache.stop(); await backend.stop(); await fs.rm(root, { recursive: true, force: true }); });
    return { root, cache, backend, each: [cache, backend] };
}

test('removing a key frees its bytes at once; shared bytes stay until the last key goes', async t => {
    for (const store of (await stores(t)).each) {
        await store.put('one', Buffer.from('shared'));
        await store.put('two', Buffer.from('shared'));
        await store.put('alone', Buffer.from('single'));
        const shared = (await cacache.get.info(store.root, 'one')).path, single = (await cacache.get.info(store.root, 'alone')).path;
        await store.delete('alone');
        assert.equal(await exists(single), false);
        await store.delete('one');
        assert.equal(await exists(shared), true);
        assert.equal((await cacache.get(store.root, 'two')).data.toString(), 'shared');
        await store.delete('two');
        assert.equal(await exists(shared), false);
        assert.equal(await contentCount(store.root), 0);
        assert.equal((await store.collectGarbage()).reclaimedCount, 0);
    }
});

test('a blob store keeps no key lists, and a blob key and a named key hold the same bytes independently', async t => {
    const { backend } = await stores(t);
    const own = blobKey(sha('blob'));
    await backend.put(own, Buffer.from('blob'));
    assert.deepEqual(await fs.readdir(path.join(backend.root, 'refs-v1')).catch(() => []), []);
    const { file } = await backend.contentFile(own);
    await backend.put('named', Buffer.from('blob'));
    await backend.delete(own);
    assert.equal((await backend.get('named')).toString(), 'blob');
    await backend.put(own, Buffer.from('blob'));
    await backend.delete('named');
    assert.equal((await backend.get(own)).toString(), 'blob');
    await backend.delete(own);
    assert.equal(await exists(file), false);
});

test('a key written again with other bytes lets go of the old ones', async t => {
    for (const store of (await stores(t)).each) {
        await store.put('k', Buffer.from('before'));
        const before = (await cacache.get.info(store.root, 'k')).path;
        await store.put('k', Buffer.from('after'));
        assert.equal(await exists(before), false);
        assert.equal((await cacache.get(store.root, 'k')).data.toString(), 'after');
        await store.put('k', Buffer.from('after'));
        await store.delete('k');
        assert.equal(await contentCount(store.root), 0);
    }
});

test('an alias and a link are keys like any other', async t => {
    const { cache, backend } = await stores(t);
    const own = blobKey(sha('payload'));
    await backend.put(own, Buffer.from('payload'));
    const blob = await backend.contentFile(own);
    assert.ok(await cache.link('stage/1', blob.file, blob));
    assert.ok(await cache.alias('stage/2', 'stage/1'));
    assert.equal((await fs.stat(blob.file)).nlink, 2);
    await cache.delete('stage/1');
    assert.equal((await cache.get('stage/2')).data.toString(), 'payload');
    // The blob store lets go first: the cache still reads its own name for the bytes.
    await backend.delete(own);
    assert.equal(await exists(blob.file), false);
    assert.equal((await cache.get('stage/2')).data.toString(), 'payload');
    await cache.delete('stage/2');
    assert.equal(await contentCount(cache.root), 0);
    assert.equal(await cache.link('stage/3', blob.file, blob), null, 'a file that is gone cannot be linked');
});

test('a store without key lists writes them from its index before it frees anything', async t => {
    const { root } = await stores(t);
    const legacy = path.join(root, 'legacy');
    // Entries as they are without lists: straight into the index.
    await cacache.put(legacy, 'one', Buffer.from('shared'));
    await cacache.put(legacy, 'two', Buffer.from('shared'));
    await cacache.put(legacy, 'other', Buffer.from('other'));
    assert.equal(await exists(path.join(legacy, 'refs-v1')), false);
    const cache = new Cache({ path: legacy });
    t.after(() => cache.stop());
    await cache.delete('one');
    assert.equal(await exists(path.join(legacy, 'refs-v1')), true);
    assert.equal((await cache.get('two')).data.toString(), 'shared');
    await cache.delete('other');
    await cache.delete('two');
    assert.equal(await contentCount(legacy), 0);
});

test('a damaged or incomplete key list frees nothing, and collection repairs it', async t => {
    const { cache } = await stores(t);
    await cache.put('one', Buffer.from('shared'));
    await cache.put('two', Buffer.from('shared'));
    const info = await cache.getInfo('one');
    const list = info.path.replace(`${path.sep}content-v2${path.sep}`, `${path.sep}refs-v1${path.sep}`);
    assert.deepEqual(JSON.parse(await fs.readFile(list, 'utf8')), ['one', 'two']);

    await fs.writeFile(list, '["one",');
    await cache.delete('one');
    await cache.delete('two');
    assert.equal(await exists(info.path), true, 'unknown holders: the bytes stay');
    assert.equal((await cache.collectGarbage()).reclaimedCount, 1);

    // A list that lost a name: the key that is missing from it frees nothing.
    await cache.put('one', Buffer.from('shared'));
    await cache.put('two', Buffer.from('shared'));
    await fs.writeFile(list, '["one"]');
    await cache.delete('two');
    assert.equal(await exists(info.path), true);
    await cache.collectGarbage();
    assert.deepEqual(JSON.parse(await fs.readFile(list, 'utf8')), ['one']);
    await cache.delete('one');
    assert.equal(await exists(info.path), false);
});

test('a name written before a crash, without its entry, only keeps bytes until collection', async t => {
    const { cache } = await stores(t);
    await cache.put('real', Buffer.from('bytes'));
    const info = await cache.getInfo('real');
    const list = info.path.replace(`${path.sep}content-v2${path.sep}`, `${path.sep}refs-v1${path.sep}`);
    await fs.writeFile(list, '["real","never-entered"]');
    await cache.delete('real');
    assert.equal(await exists(info.path), true);
    assert.equal((await cache.collectGarbage()).reclaimedCount, 1);
    assert.equal(await exists(list), false);
});

test('a streamed cache write reports its digest, takes empty input, and an abandoned one releases the store', async t => {
    const { cache } = await stores(t);
    let integrity = null;
    const out = cache.putStream('stream', { note: 1 });
    out.on('integrity', value => { integrity = String(value); });
    await pipeline(Readable.from([Buffer.from('ab'), Buffer.from('cd')]), out);
    assert.equal(integrity, `sha256-${createHash('sha256').update('abcd').digest('base64')}`);
    assert.equal((await cache.getInfo('stream')).metadata.note, 1);
    assert.equal((await cache.get('stream')).data.toString(), 'abcd');

    await pipeline(Readable.from([]), cache.putStream('empty'));
    assert.equal((await cache.getInfo('empty')).size, 0);

    const abandoned = cache.putStream('abandoned');
    abandoned.on('error', () => {});
    abandoned.write('partial');
    abandoned.destroy(new Error('client went away'));
    await cache.put('after', Buffer.from('next'));
    assert.equal(await cache.getInfo('abandoned'), null);
    assert.equal((await cache.get('after')).data.toString(), 'next');

    await cache.clear();
    assert.equal(await contentCount(cache.root), 0);
    await cache.put('fresh', Buffer.from('x'));
    await cache.delete('fresh');
    assert.equal(await contentCount(cache.root), 0);
});
