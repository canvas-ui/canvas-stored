import { existsSync } from 'node:fs';
import { mkdir, readFile, writeFile, rename, rm } from 'node:fs/promises';
import path from 'node:path';
import cacache from 'cacache';
import contentPath from 'cacache/lib/content/path.js';

// Which keys hold a content file, so that removing the last one frees the
// bytes at once instead of leaving them for a collection pass.
//
// A content file is held by its own key (the address of its bytes, the key a
// blob store gives everything) while that key has an index entry, and by
// every other key listed in `refs-v1/<same path as the content file>`, a JSON
// array of keys. A blob store therefore keeps no lists at all.
//
// The caller holds the root's mutation lock around every call here. A list
// is written before the index entry it stands for, so a crash can leave a
// name without an entry (bytes kept until a collection pass), never an entry
// without its name. A list that cannot be read means the holders are unknown
// and nothing is removed.

/** The key a blob store gives bytes whose hash is `hex`. */
export const blobKey = hex => `${hex.slice(0, 2)}/${hex.slice(2, 4)}/${hex}`;

// An entry that names its bytes by several digests has a content file per
// digest. Such entries are left alone here: their bytes wait for collection.
const single = integrity => !/\s/.test(String(integrity).trim());

const directory = root => path.join(root, 'refs-v1');
const place = (root, integrity) => {
    const file = contentPath(root, integrity);
    const relative = path.relative(contentPath.contentDir(root), file);
    return { file, list: path.join(directory(root), relative), own: blobKey(relative.split(path.sep).slice(1).join('')) };
};

async function read(list) {
    let text;
    try { text = await readFile(list, 'utf8'); }
    catch (error) { if (error.code === 'ENOENT') return []; throw error; }
    try {
        const keys = JSON.parse(text);
        if (Array.isArray(keys) && keys.every(key => typeof key === 'string')) return keys;
    } catch { /* damaged */ }
    return null;
}

async function write(list, keys) {
    if (!keys.length) return rm(list, { force: true });
    await mkdir(path.dirname(list), { recursive: true });
    const partial = `${list}.${process.pid}.tmp`;
    await writeFile(partial, JSON.stringify(keys));
    await rename(partial, list);
}

/** Write the lists of `root` from its index: every key that is not the
 * content's own. Replaces whatever lists were there. */
export async function rebuild(root) {
    const target = directory(root), partial = `${target}.build`;
    await rm(partial, { recursive: true, force: true });
    await mkdir(partial, { recursive: true });
    const lists = new Map();
    for await (const entry of cacache.ls.stream(root)) {
        if (!single(entry.integrity)) continue;
        const at = place(root, entry.integrity);
        if (entry.key === at.own) continue;
        const relative = path.relative(target, at.list);
        if (!lists.has(relative)) lists.set(relative, []);
        lists.get(relative).push(entry.key);
    }
    for (const [relative, keys] of lists) await write(path.join(partial, relative), keys);
    await rm(target, { recursive: true, force: true });
    await rename(partial, target);
    known.add(root);
}

// Roots whose lists are complete. A root without lists gets them from its
// index before the first name is added or the first content file is freed.
const known = new Set();
async function ready(root) {
    if (known.has(root)) return;
    if (existsSync(directory(root))) known.add(root);
    else await rebuild(root);
}

async function hold(root, key, integrity) {
    if (!single(integrity)) return;
    const at = place(root, integrity);
    if (key === at.own) return;
    await ready(root);
    const keys = await read(at.list);
    if (keys && !keys.includes(key)) await write(at.list, [...keys, key]);
}

async function release(root, key, integrity) {
    if (!single(integrity)) return false;
    await ready(root);
    const at = place(root, integrity);
    let keys = await read(at.list);
    if (!keys) return false;
    if (key !== at.own) {
        // A key that is not on its own content's list says the lists are
        // incomplete: free nothing.
        if (!keys.includes(key)) return false;
        keys = keys.filter(other => other !== key);
        await write(at.list, keys);
    }
    if (keys.length) return false;
    const own = await cacache.get.info(root, at.own);
    if (own && contentPath(root, own.integrity) === at.file) return false;
    await rm(at.file, { force: true });
    return true;
}

/** Give `key` an index entry for content already in the store. A key that
 * named other content lets go of it. */
export async function enter(root, key, integrity, options) {
    const prior = await cacache.get.info(root, key);
    await hold(root, key, integrity);
    const entry = await cacache.index.insert(root, key, integrity, options);
    if (prior && contentPath(root, prior.integrity) !== contentPath(root, integrity)) await release(root, key, prior.integrity);
    return entry;
}

/** Remove `key`, and its bytes when no other key names them. */
export async function remove(root, key) {
    const info = await cacache.get.info(root, key);
    if (!info) return false;
    await cacache.rm.entry(root, key, { removeFully: true });
    await release(root, key, info.integrity);
    return true;
}

/** Remove everything: index, content and lists. */
export async function clear(root) {
    await cacache.rm.all(root);
    await rm(directory(root), { recursive: true, force: true });
    await mkdir(directory(root), { recursive: true });
    known.add(root);
}
