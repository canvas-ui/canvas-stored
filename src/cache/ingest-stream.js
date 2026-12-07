import { open, mkdir, rename, rm, stat, link } from 'node:fs/promises';
import { createReadStream } from 'node:fs';
import path from 'node:path';
import { pipeline } from 'node:stream/promises';
import contentPath from 'cacache/lib/content/path.js';
import writeContent from 'cacache/lib/content/write.js';
import { enter } from './references.js';

// Content is addressed by SHA-256 alone: with several digests cacache reads an
// entry at another path than its stream writer fills.
const ALGORITHMS = ['sha256'];

// The caller holds the root's mutation lock until key publication completes.
// This uses the same content writer as cacache.put.stream(), but defers the
// key until EOF so checksum-derived keys do not require a second payload copy.
// `durable: false` skips the flush to disk, for bytes that are a working copy
// of something held elsewhere.
export default async function ingestStream(root, source, resolveEntry, { durable = true } = {}) {
    const output = writeContent.stream(root, { algorithms: ALGORITHMS, memoize: false });
    let integrity, size;
    output.on('integrity', value => { integrity = value; });
    output.on('size', value => { size = value; });
    output.write(Buffer.alloc(0));
    await pipeline(source, output);
    const file = contentPath(root, integrity);
    if (durable) {
        const handle = await open(file, 'r');
        try { await handle.sync(); } finally { await handle.close(); }
    }
    const { key, metadata } = await resolveEntry({ file, size, integrity });
    if (typeof key !== 'string' || !key) throw new Error('Blob key required');
    const entry = await enter(root, key, integrity, { size, metadata });
    if (!entry) throw new Error('Blob index disappeared during publication');
    return { key, size, file, integrity };
}

/**
 * Enter `key` for content that another content store already holds at `file`
 * (digest `sha256`, which the caller vouches for): one hard link, no bytes
 * read or written. Both stores only ever write a content file once, so the
 * shared inode is never modified through either name. Null when a link is
 * not possible (another filesystem, or the file is gone).
 */
export async function linkFile(root, key, file, { sha256, size }, metadata) {
    const integrity = `sha256-${Buffer.from(sha256, 'hex').toString('base64')}`;
    const target = contentPath(root, integrity);
    await mkdir(path.dirname(target), { recursive: true });
    try { await link(file, target); }
    catch (error) {
        // A file that is gone is reported by the caller's own read of it.
        if (['EXDEV', 'EPERM', 'EMLINK', 'ENOTSUP', 'EOPNOTSUPP', 'ENOENT'].includes(error.code)) return null;
        if (error.code !== 'EEXIST') throw error;
    }
    return enter(root, key, integrity, { size, metadata });
}

/**
 * Publish a finished file the caller hands over (a resumable upload's part)
 * by moving it into the content store: no second copy. `sha256` (hex) is the
 * file's digest, which the caller vouches for (it hashed the bytes as they
 * arrived). Content already present is deduplicated and the file dropped.
 * A file on another filesystem is streamed in.
 */
export async function adoptFile(root, file, { sha256, size }, resolveEntry) {
    const integrity = `sha256-${Buffer.from(sha256, 'hex').toString('base64')}`;
    const target = contentPath(root, integrity);
    const present = await stat(target).then(() => true, () => false);
    if (present) {
        await rm(file, { force: true });
    } else {
        await mkdir(path.dirname(target), { recursive: true });
        try {
            const handle = await open(file, 'r');
            try { await handle.sync(); } finally { await handle.close(); }
            await rename(file, target);
        } catch (error) {
            if (error.code !== 'EXDEV') throw error;
            const result = await ingestStream(root, createReadStream(file), resolveEntry);
            await rm(file, { force: true });
            return result;
        }
    }
    const { key, metadata } = await resolveEntry({ file: target, size, integrity });
    if (typeof key !== 'string' || !key) throw new Error('Blob key required');
    const entry = await enter(root, key, integrity, { size, metadata });
    if (!entry) throw new Error('Blob index disappeared during publication');
    return { key, size, file: target };
}
