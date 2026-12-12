import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createHash } from 'node:crypto';
import Cache from '../src/cache/index.js';
import CasBackend from '../src/backends/cas/index.js';
import { blobKey } from '../src/utils/blob-key.js';

const sha256 = bytes => createHash('sha256').update(bytes).digest('hex');
const files = async directory => (await fs.readdir(directory, { recursive: true, withFileTypes: true }).catch(() => []))
    .filter(entry => entry.isFile()).map(entry => path.join(entry.parentPath, entry.name));
// The bytes files of a cache: everything under entries/ that is not a record.
const payloads = async cache => (await files(path.join(cache.root, 'entries'))).filter(file => !file.endsWith('.json'));

async function setup(t) {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-cache-'));
    const cache = new Cache({ path: path.join(root, 'cache') });
    t.after(async () => { await cache.stop(); await fs.rm(root, { recursive: true, force: true }); });
    return { root, cache };
}

for (const chunks of [[], [Buffer.alloc(0)], [Buffer.from('content')]]) {
    test(`a streamed write keeps ${chunks.reduce((n, chunk) => n + chunk.length, 0)} bytes from ${chunks.length} chunks, with its hash and metadata`, async t => {
        const { cache } = await setup(t);
        const bytes = Buffer.concat(chunks);
        await pipeline(Readable.from(chunks), cache.putStream('file', { owner: 'document' }));
        const stored = await cache.get('file');
        assert.deepEqual(stored.data, bytes);
        assert.equal(stored.size, bytes.length);
        assert.equal(stored.sha256, sha256(bytes));
        assert.equal(stored.metadata.owner, 'document');
        const streamed = [];
        for await (const chunk of cache.getStream('file')) streamed.push(chunk);
        assert.deepEqual(Buffer.concat(streamed), bytes);
        assert.deepEqual(await cache.verify(), { verifiedCount: 1, verifiedSize: bytes.length, damaged: [] });
    });
}

test('a missing key is null for info and ENOENT for reads', async t => {
    const { cache } = await setup(t);
    assert.equal(await cache.getInfo('absent'), null);
    assert.equal(await cache.has('absent'), null);
    await assert.rejects(cache.get('absent'), { code: 'ENOENT' });
    await assert.rejects(async () => { for await (const _ of cache.getStream('absent')) { /* drain */ } }, { code: 'ENOENT' });
    assert.equal(await cache.delete('absent'), false);
    assert.deepEqual(await cache.stats(), { entries: 0, size: 0 });
});

test('removing a key frees its bytes at once', async t => {
    const { cache } = await setup(t);
    await cache.put('thumb:1', Buffer.from('pixels'), { edge: 256 });
    const info = await cache.getInfo('thumb:1');
    assert.equal(info.key, 'thumb:1');
    assert.equal(await fs.readFile(info.path, 'utf8'), 'pixels');
    assert.equal(await cache.delete('thumb:1'), true);
    await assert.rejects(fs.stat(info.path), { code: 'ENOENT' });
    assert.deepEqual(await files(path.join(cache.root, 'entries')), []);
    assert.deepEqual(await cache.collectGarbage(), { reclaimedCount: 0, reclaimedSize: 0 });
});

test('a key written again holds only the new bytes', async t => {
    const { cache } = await setup(t);
    await cache.put('edited', Buffer.from('first'), { revision: 1 });
    const first = await cache.getInfo('edited');
    await cache.put('edited', Buffer.from('latest'), { revision: 2 });
    const latest = await cache.get('edited');
    assert.equal(latest.data.toString(), 'latest');
    assert.equal(latest.metadata.revision, 2);
    await assert.rejects(fs.stat(first.path), { code: 'ENOENT' });
    assert.equal((await payloads(cache)).length, 1);
});

test('an alias shares the bytes of its source, which stay until the last key goes', async t => {
    const { cache } = await setup(t);
    await cache.put('source', Buffer.from('shared bytes'), { owner: 'a' });
    const alias = await cache.alias('stage', 'source', { operation: 'op-1' });
    assert.equal(alias.sha256, sha256('shared bytes'));
    assert.equal(alias.metadata.operation, 'op-1');
    const source = await cache.getInfo('source');
    assert.equal((await fs.stat(alias.path)).ino, (await fs.stat(source.path)).ino, 'one file, two names');
    assert.equal(await cache.alias('other', 'absent'), null);
    await cache.delete('source');
    assert.equal((await cache.get('stage')).data.toString(), 'shared bytes');
    await cache.delete('stage');
    assert.deepEqual(await payloads(cache), []);
});

test('a link shares a content store\'s file without reading it, and neither side frees the other', async t => {
    const { root, cache } = await setup(t);
    const backend = new CasBackend('data', { root: path.join(root, 'blobs') });
    t.after(() => backend.stop());
    const key = blobKey(sha256('blob bytes'));
    await backend.put(key, Buffer.from('blob bytes'));
    const blob = await backend.contentFile(key);
    const entry = await cache.link('stage', blob.file, blob, { operation: 'op-2' });
    assert.equal(entry.sha256, blob.sha256);
    assert.equal((await fs.stat(entry.path)).ino, (await fs.stat(blob.file)).ino);
    await backend.delete(key);
    assert.equal((await cache.get('stage')).data.toString(), 'blob bytes');
    await backend.put(key, Buffer.from('blob bytes'));
    await cache.delete('stage');
    assert.equal((await backend.get(key)).toString(), 'blob bytes');
    assert.equal(await cache.link('gone', path.join(root, 'no-such-file'), blob), null, 'a file that cannot be linked is the caller\'s to copy');
});

test('a stream whose key is known at its end is stored once, and not at all when the key cannot be given', async t => {
    const { cache } = await setup(t);
    let seen;
    const result = await cache.ingestStream(Readable.from(['up', 'load']), async content => {
        seen = { ...content, bytes: await fs.readFile(content.file, 'utf8') };
        return { key: `id:${content.sha256}`, metadata: { mimeType: 'text/plain' } };
    });
    assert.equal(seen.bytes, 'upload');
    assert.equal(seen.size, 6);
    assert.equal(result.key, `id:${sha256('upload')}`);
    assert.equal(await fs.readFile(result.file, 'utf8'), 'upload');
    assert.equal((await cache.getInfo(result.key)).metadata.mimeType, 'text/plain');
    await assert.rejects(cache.ingestStream(Readable.from(['refused']), () => { throw new Error('no key'); }), /no key/);
    assert.equal((await payloads(cache)).length, 1);
    assert.deepEqual(await fs.readdir(path.join(cache.root, '.tmp')), []);
});

test('an abandoned stream stores nothing and does not block later writes', async t => {
    const { cache } = await setup(t);
    const output = cache.putStream('abandoned');
    output.on('error', () => {});
    output.write('partial');
    output.destroy(new Error('client went away'));
    await new Promise(resolve => output.once('close', resolve));
    assert.equal(await cache.getInfo('abandoned'), null);
    await cache.put('next', Buffer.from('next'));
    assert.equal((await cache.get('next')).data.toString(), 'next');
    assert.deepEqual(await fs.readdir(path.join(cache.root, '.tmp')), []);
});

test('writes to different keys run side by side and all land', async t => {
    const { cache } = await setup(t);
    const names = Array.from({ length: 40 }, (_, i) => `key-${i}`);
    await Promise.all(names.map(name => cache.put(name, Buffer.from(name), { name })));
    const listed = [];
    for await (const entry of cache.listStream()) listed.push(entry.key);
    assert.deepEqual(listed.sort(), [...names].sort());
    for (const name of names) assert.equal((await cache.get(name)).data.toString(), name);
    assert.deepEqual(await cache.stats(), { entries: 40, size: names.reduce((n, name) => n + name.length, 0) });
    await cache.clear();
    assert.deepEqual(await cache.stats(), { entries: 0, size: 0 });
});

test('collection removes bytes no entry names and old partial writes; verification removes entries that no longer match', async t => {
    const { cache } = await setup(t);
    await cache.put('kept', Buffer.from('kept'));
    await cache.put('rotten', Buffer.from('fresh'));
    const kept = await cache.getInfo('kept'), rotten = await cache.getInfo('rotten');
    // Bytes a crash left between their rename and their record.
    const orphan = path.join(path.dirname(kept.path), `${'0'.repeat(64)}.abcdef`);
    await fs.writeFile(orphan, 'orphan');
    const old = new Date(Date.now() - 2 * 24 * 60 * 60 * 1000);
    await fs.writeFile(path.join(cache.root, '.tmp', 'interrupted'), 'half');
    await fs.utimes(path.join(cache.root, '.tmp', 'interrupted'), old, old);
    await fs.writeFile(path.join(cache.root, '.tmp', 'running'), 'in progress');
    assert.deepEqual(await cache.collectGarbage(), { reclaimedCount: 2, reclaimedSize: 10 });
    await assert.rejects(fs.stat(orphan), { code: 'ENOENT' });
    assert.equal(await fs.readFile(path.join(cache.root, '.tmp', 'running'), 'utf8'), 'in progress');
    assert.equal((await cache.get('kept')).data.toString(), 'kept');

    await fs.writeFile(rotten.path, 'spoiled');
    assert.deepEqual(await cache.verify(), { verifiedCount: 1, verifiedSize: 4, damaged: ['rotten'] });
    assert.equal(await cache.getInfo('rotten'), null);
    assert.equal(typeof cache.compact, 'undefined', 'there is no index to compact');
});

test('a cache written through cacache keeps every live key, its metadata and its shared bytes', async t => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-cache-adopt-'));
    t.after(() => fs.rm(root, { recursive: true, force: true }));
    const content = async (algorithm, bytes) => {
        const digest = createHash(algorithm).update(bytes);
        const hex = digest.copy().digest('hex');
        const file = path.join(root, 'content-v2', algorithm, hex.slice(0, 2), hex.slice(2, 4), hex.slice(4));
        await fs.mkdir(path.dirname(file), { recursive: true });
        await fs.writeFile(file, bytes);
        return `${algorithm}-${digest.digest('base64')}`;
    };
    const line = entry => { const json = JSON.stringify(entry); return `\n${createHash('sha1').update(json).digest('hex')}\t${json}`; };
    const staged = await content('sha256', 'waiting for upload');
    const legacy = await content('sha512', 'older digest');
    await content('sha256', 'unreferenced');
    await fs.mkdir(path.join(root, 'index-v5', 'aa', 'bb'), { recursive: true });
    await fs.writeFile(path.join(root, 'index-v5', 'aa', 'bb', 'one'), [
        line({ key: 'sha256:abc', integrity: staged, time: 10, size: 18, metadata: { key: 'docs/report.pdf', mimeType: 'application/pdf' } }),
        line({ key: 'replica-operation:1', integrity: staged, time: 11, size: 18, metadata: { operation: '1' } }),
        line({ key: 'edited', integrity: legacy, time: 5, size: 12 }),
        line({ key: 'edited', integrity: staged, time: 6, size: 18, metadata: { revision: 2 } }),
        '\nnot a record',
    ].join(''));
    await fs.writeFile(path.join(root, 'index-v5', 'aa', 'bb', 'two'), [
        line({ key: 'thumb:9', integrity: legacy, time: 3, size: 12, metadata: { edge: 128 } }),
        line({ key: 'removed', integrity: staged, time: 1, size: 18 }),
        line({ key: 'removed', integrity: null, time: 2 }),
    ].join(''));
    await fs.mkdir(path.join(root, 'refs-v1'), { recursive: true });

    const cache = new Cache({ path: root });
    t.after(() => cache.stop());
    const upload = await cache.get('sha256:abc');
    assert.equal(upload.data.toString(), 'waiting for upload');
    assert.equal(upload.sha256, sha256('waiting for upload'));
    assert.deepEqual(upload.metadata, { key: 'docs/report.pdf', mimeType: 'application/pdf' });
    assert.equal((await cache.get('replica-operation:1')).metadata.operation, '1');
    assert.equal((await cache.get('edited')).metadata.revision, 2, 'the newest line of a key is its entry');
    const thumb = await cache.get('thumb:9');
    assert.equal(thumb.data.toString(), 'older digest');
    assert.equal(thumb.sha256, sha256('older digest'), 'bytes kept under another digest are hashed once');
    assert.equal(await cache.getInfo('removed'), null);
    assert.deepEqual((await fs.readdir(root)).sort(), ['entries']);
    assert.deepEqual(await cache.stats(), { entries: 4, size: 18 * 3 + 12 });
});
