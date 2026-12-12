import path from 'node:path';
import crypto from 'node:crypto';
import { createReadStream, existsSync } from 'node:fs';
import { opendir, readFile, rm, stat } from 'node:fs/promises';

// A working cache written through cacache keeps a key index in `index-v5/`
// (bucket files of `<hash>\t<json>` lines, the last line of a key being its
// current state) and the bytes in `content-v2/<algorithm>/aa/bb/<rest>`. This
// gives every live key an entry in the current layout by hard link, then
// removes the old directories. Staged content that waits for an upload is in
// here, so nothing is dropped.
//
// It can be interrupted and run again: entries are entered again, and the
// old directories are removed only at the end.

const OLD = ['index-v5', 'content-v2', 'refs-v1', 'tmp'];

/** `enter(key, file, { sha256, size, metadata })` links one entry in. */
export default async function adoptCacacheCache(root, enter) {
    if (!existsSync(path.join(root, 'index-v5'))) return { entered: 0 };
    const latest = new Map();
    for await (const bucket of files(path.join(root, 'index-v5'))) {
        for (const line of (await readFile(bucket, 'utf8')).split('\n')) {
            const tab = line.indexOf('\t');
            if (tab < 0) continue;
            const json = line.slice(tab + 1);
            if (crypto.createHash('sha1').update(json).digest('hex') !== line.slice(0, tab)) continue;
            let entry;
            try { entry = JSON.parse(json); } catch { continue; }
            if (typeof entry?.key !== 'string') continue;
            if ((latest.get(entry.key)?.time ?? -1) <= (entry.time ?? 0)) latest.set(entry.key, entry);
        }
    }
    let entered = 0;
    for (const entry of latest.values()) {
        // A line without integrity records a removal.
        if (!entry.integrity) continue;
        const digests = String(entry.integrity).trim().split(/\s+/).map(text => /^([a-z0-9]+)-([A-Za-z0-9+/=]+)/.exec(text)).filter(Boolean)
            .map(([, algorithm, base64]) => ({ algorithm, hex: Buffer.from(base64, 'base64').toString('hex') }));
        let file = null;
        for (const { algorithm, hex } of digests) {
            const candidate = path.join(root, 'content-v2', algorithm, hex.slice(0, 2), hex.slice(2, 4), hex.slice(4));
            if (await stat(candidate).then(info => info.isFile(), () => false)) { file = candidate; break; }
        }
        if (!file) continue;
        const sha256 = digests.find(digest => digest.algorithm === 'sha256')?.hex ?? await sha256Of(file);
        const size = entry.size ?? (await stat(file)).size;
        if (await enter(entry.key, file, { sha256, size, metadata: entry.metadata ?? {} })) entered++;
    }
    for (const name of OLD) await rm(path.join(root, name), { recursive: true, force: true });
    return { entered };
}

async function sha256Of(file) {
    const hash = crypto.createHash('sha256');
    for await (const chunk of createReadStream(file)) hash.update(chunk);
    return hash.digest('hex');
}

async function* files(directory) {
    let handle;
    try { handle = await opendir(directory); }
    catch (error) { if (error.code === 'ENOENT') return; throw error; }
    for await (const entry of handle) {
        const file = path.join(directory, entry.name);
        if (entry.isDirectory()) yield* files(file);
        else if (entry.isFile()) yield file;
    }
}
