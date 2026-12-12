import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import nativeFs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { createHash } from 'node:crypto';
import Stored from '../src/index.js';
import CasBackend from '../src/backends/cas/index.js';
import { blobHash, blobKey } from '../src/utils/blob-key.js';
import { FakeDrive, CREDS } from './helpers/fake-drive.js';

const sha256 = bytes => createHash('sha256').update(bytes).digest('hex');
const keyOf = bytes => blobKey(sha256(bytes));
const listing = async directory => (await fs.readdir(directory, { recursive: true, withFileTypes: true }))
    .filter(entry => entry.isFile()).map(entry => path.relative(directory, path.join(entry.parentPath, entry.name))).sort();

async function setup(t, options = {}) {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-cas-'));
    const stored = new Stored({ root: path.join(root, 'stored'), ...options });
    const backend = stored.addBackend('data', { driver: 'cas', root: path.join(root, 'blobs') });
    t.after(async () => { await stored.stop(); await fs.rm(root, { recursive: true, force: true }); });
    return { root, stored, backend, blobs: path.join(root, 'blobs') };
}

test('a blob is one plain file named by its SHA-256, and nothing else is written', async t => {
    const { backend, blobs } = await setup(t);
    const bytes = Buffer.from('invoice 2026-001');
    const key = keyOf(bytes);
    assert.deepEqual(await backend.put(key, bytes), { key, size: bytes.length });
    assert.deepEqual(await listing(blobs), [key]);
    assert.deepEqual(await fs.readFile(path.join(blobs, key)), bytes);
    assert.deepEqual(await backend.get(key), bytes);
    assert.equal((await backend.stat(key)).size, bytes.length);
    assert.deepEqual(await backend.contentFile(key), { file: path.join(blobs, key), size: bytes.length, sha256: sha256(bytes) });
    // The same bytes again are the same file.
    await backend.put(key, bytes);
    assert.deepEqual(await listing(blobs), [key]);
    assert.equal(await backend.delete(key), true);
    assert.deepEqual(await listing(blobs), []);
    assert.equal(await backend.delete(key), false);
    assert.equal(await backend.get(key), null);
    assert.equal(await backend.stat(key), null);
});

test('a key that is not the content\'s own is refused and leaves nothing behind', async t => {
    const { backend, blobs } = await setup(t);
    await assert.rejects(backend.put('notes/todo.txt', Buffer.from('named')), { code: 'INVALID_KEY', message: new RegExp(keyOf('named')) });
    await assert.rejects(backend.put(keyOf('other'), Buffer.from('named')), { code: 'INVALID_KEY' });
    await assert.rejects(backend.ingestStream(Readable.from(['named']), () => 'chosen'), { code: 'INVALID_KEY' });
    assert.deepEqual(await listing(blobs), []);
    for (const key of ['notes/todo.txt', '../outside', 'ab/cd/short', `zz/zz/${'z'.repeat(64)}`]) {
        assert.equal(await backend.get(key), null);
        assert.equal(await backend.stat(key), null);
        assert.equal(await backend.delete(key), false);
    }
    assert.equal(blobHash(keyOf('named')), sha256('named'));
    assert.equal(blobHash('ab/cd/' + 'e'.repeat(64)), null, 'the directories must repeat the start of the hash');
});

test('stream upload writes one payload, with generated key, checksums, extraction and range reads', async t => {
    let extracted;
    const { stored, backend, blobs } = await setup(t, {
        checksums: ['sha256', 'md5'],
        extract: async ({ file }) => { extracted = await fs.readFile(file); return { extractedSize: extracted.length }; },
    });
    const bytes = Buffer.alloc(2 * 1024 * 1024, 0x61);
    let written = 0;
    const write = nativeFs.write, writev = nativeFs.writev;
    t.mock.method(nativeFs, 'write', function (fd, buffer, offset, length, ...rest) { written += length; return write.call(this, fd, buffer, offset, length, ...rest); });
    t.mock.method(nativeFs, 'writev', function (fd, buffers, ...rest) { written += buffers.reduce((n, buffer) => n + buffer.length, 0); return writev.call(this, fd, buffers, ...rest); });
    const result = await stored.put(Readable.from([bytes.subarray(0, 8192), bytes.subarray(8192)]), { backends: ['data'] });
    assert.equal(written, bytes.length, 'upload must write the payload only once');
    assert.equal(result.id, `sha256:${sha256(bytes)}`);
    assert.equal(result.key, keyOf(bytes));
    assert.equal(result.checksums.md5, createHash('md5').update(bytes).digest('hex'));
    assert.equal(result.custom.extractedSize, bytes.length);
    assert.ok(extracted.equals(bytes), 'extraction reads the complete upload');
    assert.deepEqual(await listing(blobs), [result.key]);
    const chunks = [];
    for await (const chunk of await backend.getRange(result.key, { start: 10, end: 99 })) chunks.push(chunk);
    assert.deepEqual(Buffer.concat(chunks), bytes.subarray(10, 100));
    assert.equal(await backend.getRange(keyOf('absent'), { start: 0, end: 1 }), null);
});

test('a write that only reaches the content store is known by the content\'s key, whatever name was given', async t => {
    const { root, stored, backend } = await setup(t);
    const empty = await stored.put(Readable.from([]), { key: 'empty', backends: ['data'] });
    assert.equal(empty.size, 0);
    assert.equal(empty.key, keyOf(''));
    assert.deepEqual(await backend.get(empty.key), Buffer.alloc(0));
    const source = path.join(root, 'source.txt');
    await fs.writeFile(source, 'from disk');
    const disk = await stored.put(source, { key: 'disk.txt', backends: ['data'] });
    assert.equal(disk.key, keyOf('from disk'));
    assert.deepEqual(disk.locations.map(l => l.key), [disk.key]);
    assert.equal(await fs.readFile(source, 'utf8'), 'from disk');
    assert.equal((await stored.put(Buffer.from('buffered'), { key: 'b', backends: ['data'] })).key, keyOf('buffered'));
});

test('beside a named target the content store still gets the content\'s key, and shares no inode with it', async t => {
    const { root, stored, backend } = await setup(t);
    stored.addBackend('files', { driver: 'file', root: path.join(root, 'files') });
    const result = await stored.put(Readable.from(['original']), { key: 'copy.txt', backends: ['files', 'data'] });
    assert.equal(result.key, 'copy.txt');
    assert.deepEqual(result.locations.map(l => [l.backend, l.key]), [['files', 'copy.txt'], ['data', keyOf('original')]]);
    await fs.writeFile(path.join(root, 'files', 'copy.txt'), 'edited');
    assert.equal((await backend.get(keyOf('original'))).toString(), 'original');
});

test('a failed upload stores nothing and leaves no partial file', async t => {
    const { stored, backend, blobs } = await setup(t);
    const kept = await stored.put('original', { backends: ['data'] });
    async function* broken() { yield Buffer.from('partial'); throw new Error('upload interrupted'); }
    await assert.rejects(stored.put(Readable.from(broken()), { backends: ['data'] }), /upload interrupted/);
    assert.deepEqual(await listing(blobs), [kept.key]);
    assert.equal((await backend.get(kept.key)).toString(), 'original');
    assert.equal((await stored.put(Readable.from(['retry']), { backends: ['data'] })).key, keyOf('retry'));
});

test('an adopted file moves into the store without a second copy; caller checksums skip the read', async t => {
    const { root, stored, blobs } = await setup(t);
    const bytes = Buffer.from('a finished resumable upload');
    const part = path.join(root, 'upload.part');
    await fs.writeFile(part, bytes);
    const { ino } = await fs.stat(part);
    const reads = t.mock.method(nativeFs, 'createReadStream');
    const result = await stored.put(part, { backends: ['data'], adopt: true, checksums: { sha256: sha256(bytes) } });
    assert.equal(result.ok, true);
    assert.equal(result.key, keyOf(bytes));
    assert.equal(result.size, bytes.length);
    await assert.rejects(fs.stat(part), { code: 'ENOENT' });
    assert.equal((await fs.stat(path.join(blobs, result.key))).ino, ino, 'the same inode: renamed, not copied');
    assert.equal(reads.mock.calls.filter(call => call.arguments[0] === part).length, 0);
    assert.ok((await stored.get(result.id)).equals(bytes));
    // Without caller checksums the file is hashed (read once) and still moved in.
    await fs.writeFile(part, bytes);
    const again = await stored.put(part, { backends: ['data'], adopt: true });
    assert.equal(again.checksums.sha256, sha256(bytes));
    await assert.rejects(fs.stat(part), { code: 'ENOENT' });
    assert.deepEqual(await listing(blobs), [result.key]);
});

test('listing reports blobs only; the manifest and other files beside them are left alone', async t => {
    const { backend, blobs } = await setup(t);
    const keys = [];
    for (const text of ['one', 'two', 'three']) keys.push((await backend.put(keyOf(text), Buffer.from(text))).key);
    await fs.mkdir(path.join(blobs, 'manifest'), { recursive: true });
    await fs.writeFile(path.join(blobs, 'manifest', 'snapshot.jsonl.gz'), 'manifest');
    await fs.writeFile(path.join(blobs, 'README.md'), 'readme');
    await fs.mkdir(path.join(blobs, 'ab', 'cd'), { recursive: true });
    await fs.writeFile(path.join(blobs, 'ab', 'cd', 'stray.txt'), 'not a blob');
    const listed = [];
    for await (const row of backend.list()) listed.push(row);
    assert.deepEqual(listed.map(row => row.key).sort(), [...keys].sort());
    assert.ok(listed.every(row => row.size > 0 && row.modified > 0));
    const prefixed = [];
    for await (const row of backend.list({ prefix: keys[0].slice(0, 5) })) prefixed.push(row.key);
    assert.deepEqual(prefixed, [keys[0]]);
    await backend.clear();
    assert.deepEqual(await listing(blobs), ['README.md', 'manifest/snapshot.jsonl.gz']);
});

test('collection removes only what interrupted writes left; verification reports damaged blobs', async t => {
    const { backend, blobs } = await setup(t);
    const good = keyOf('good'), bad = keyOf('bad');
    await backend.put(good, Buffer.from('good'));
    await backend.put(bad, Buffer.from('bad'));
    const old = new Date(Date.now() - 2 * 24 * 60 * 60 * 1000);
    await fs.writeFile(path.join(backend.tempDir, 'interrupted'), 'half an upload');
    await fs.utimes(path.join(backend.tempDir, 'interrupted'), old, old);
    await fs.writeFile(path.join(backend.tempDir, 'running'), 'an upload in progress');
    assert.deepEqual(await backend.collectGarbage(), { reclaimedCount: 1, reclaimedSize: 14 });
    assert.deepEqual(await listing(blobs), ['.tmp/running', good, bad].sort());
    await fs.writeFile(path.join(blobs, bad), 'rotten');
    const result = await backend.verify();
    assert.deepEqual(result, { verifiedCount: 1, verifiedSize: 4, damaged: [bad] });
    assert.equal(await fs.readFile(path.join(blobs, bad), 'utf8'), 'rotten', 'the driver reports; the store decides what happens to it');
    assert.equal((await backend.get(good)).toString(), 'good');
    assert.equal(typeof backend.compact, 'undefined', 'there is no index to compact');
});

test('a zero-byte file is committed from a path and read back', async t => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-cas-empty-'));
    const backend = new CasBackend('data', { root: path.join(root, 'data') });
    t.after(async () => { await backend.stop(); await fs.rm(root, { recursive: true, force: true }); });
    const source = path.join(root, 'empty');
    await fs.writeFile(source, Buffer.alloc(0));
    const key = keyOf('');
    assert.deepEqual(await backend.commit(key, source), { key, size: 0 });
    assert.deepEqual(await backend.get(key), Buffer.alloc(0));
    assert.equal((await backend.stat(key)).size, 0);
    assert.equal((await fs.stat(source)).size, 0, 'the source stays');
});

test('a store written by cacache is moved to the plain layout by rename, with its keys unchanged', async t => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'stored-cas-adopt-'));
    t.after(() => fs.rm(root, { recursive: true, force: true }));
    const old = async (algorithm, bytes) => {
        const hex = createHash(algorithm).update(bytes).digest('hex');
        const file = path.join(root, 'content-v2', algorithm, hex.slice(0, 2), hex.slice(2, 4), hex.slice(4));
        await fs.mkdir(path.dirname(file), { recursive: true });
        await fs.writeFile(file, bytes);
        return (await fs.stat(file)).ino;
    };
    const ino = await old('sha256', 'ledger');
    await old('sha256', 'receipt');
    // Bytes kept under another digest only are named by hashing them.
    await old('sha512', 'legacy digest');
    await old('sha512', 'ledger');
    await fs.mkdir(path.join(root, 'index-v5', 'aa', 'bb'), { recursive: true });
    await fs.writeFile(path.join(root, 'index-v5', 'aa', 'bb', 'bucket'), 'index');
    await fs.mkdir(path.join(root, 'refs-v1'), { recursive: true });
    await fs.mkdir(path.join(root, 'manifest'), { recursive: true });
    await fs.writeFile(path.join(root, 'manifest', 'README.md'), 'kept');

    const backend = new CasBackend('data', { root });
    t.after(() => backend.stop());
    for (const text of ['ledger', 'receipt', 'legacy digest']) assert.equal((await backend.get(keyOf(text))).toString(), text);
    assert.equal((await fs.stat(path.join(root, keyOf('ledger')))).ino, ino, 'renamed, not copied');
    assert.deepEqual(await listing(root), [keyOf('ledger'), keyOf('receipt'), keyOf('legacy digest'), 'manifest/README.md'].sort());
    // Opening the converted store again changes nothing.
    const again = new CasBackend('data', { root });
    assert.equal((await again.get(keyOf('receipt'))).toString(), 'receipt');
    await again.stop();
});

test('remote uploads stream directly into the working cache and keep their sync metadata', async t => {
    const { stored } = await setup(t, { replication: { autoStart: false } });
    const drive = new FakeDrive();
    stored.addBackend('drive', { driver: 'gdrive', ...CREDS, fetch: drive.fetch });
    const bytes = Buffer.alloc(256 * 1024, 0x62);
    let written = 0;
    const write = nativeFs.write, writev = nativeFs.writev;
    t.mock.method(nativeFs, 'write', function (fd, buffer, offset, length, ...rest) { written += length; return write.call(this, fd, buffer, offset, length, ...rest); });
    t.mock.method(nativeFs, 'writev', function (fd, buffers, ...rest) { written += buffers.reduce((n, buffer) => n + buffer.length, 0); return writev.call(this, fd, buffers, ...rest); });
    const result = await stored.put(Readable.from([bytes]), { key: 'uploaded.txt', mimeType: 'text/plain', backends: ['drive'] });
    assert.ok(written >= bytes.length && written < bytes.length + 4096, 'the payload is written once, beside its small record');
    const cached = await stored.cache.get(result.id);
    assert.deepEqual(cached.data, bytes);
    assert.equal(cached.sha256, sha256(bytes));
    assert.equal(cached.metadata.key, 'uploaded.txt');
    assert.deepEqual(cached.metadata.checksums, result.checksums);
    assert.equal(cached.metadata.mimeType, 'text/plain');
    assert.deepEqual(await fs.readdir(path.join(stored.cache.root, '.tmp')), []);
    await stored.replicas.drain();
    const remote = [...drive.files.values()].find(file => file.name === 'uploaded.txt');
    assert.deepEqual(remote.data, bytes);
    assert.equal((await stored.locations(result.id))[0].synced, true);
});
