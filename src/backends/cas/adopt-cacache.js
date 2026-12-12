import path from 'node:path';
import crypto from 'node:crypto';
import { createReadStream, existsSync } from 'node:fs';
import { mkdir, opendir, rename, rm } from 'node:fs/promises';

// A content store that the cacache driver wrote keeps its bytes at
// `content-v2/<algorithm>/aa/bb/<rest of the hash>`, beside a key index. This
// moves every content file to `aa/bb/<sha256>` (one rename each, no copy) and
// removes the index. Blob keys were already `aa/bb/<sha256>`, so no location
// changes. A file kept under another algorithm is hashed to find its name.
//
// It can be interrupted and run again: a file is renamed or already gone, and
// the old directories are removed only after every file has moved.

const OLD = ['content-v2', 'index-v5', 'refs-v1', 'tmp', '.stored-tmp'];

export default async function adoptCacacheStore(root) {
    if (!OLD.some(name => existsSync(path.join(root, name)))) return { moved: 0 };
    let moved = 0;
    const place = async (file, sha256) => {
        const directory = path.join(root, sha256.slice(0, 2), sha256.slice(2, 4));
        await mkdir(directory, { recursive: true });
        await rename(file, path.join(directory, sha256));
        moved++;
    };
    for await (const algorithm of entries(path.join(root, 'content-v2'))) {
        if (!algorithm.isDirectory()) continue;
        for await (const file of files(path.join(root, 'content-v2', algorithm.name))) {
            const name = path.relative(path.join(root, 'content-v2', algorithm.name), file).split(path.sep).join('');
            if (algorithm.name === 'sha256' && /^[0-9a-f]{64}$/.test(name)) await place(file, name);
            else await place(file, await sha256Of(file));
        }
    }
    for (const name of OLD) await rm(path.join(root, name), { recursive: true, force: true });
    return { moved };
}

async function sha256Of(file) {
    const hash = crypto.createHash('sha256');
    for await (const chunk of createReadStream(file)) hash.update(chunk);
    return hash.digest('hex');
}

async function* entries(directory) {
    let handle;
    try { handle = await opendir(directory); }
    catch (error) { if (error.code === 'ENOENT') return; throw error; }
    yield* handle;
}

async function* files(directory) {
    for await (const entry of entries(directory)) {
        const file = path.join(directory, entry.name);
        if (entry.isDirectory()) yield* files(file);
        else if (entry.isFile()) yield file;
    }
}
