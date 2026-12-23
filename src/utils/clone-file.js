import { constants } from 'node:fs';
import { copyFile } from 'node:fs/promises';

// Writable replicas need independent inodes. Ask the filesystem to share
// unchanged extents and let copyFile fall back to a byte copy when unsupported.
export function cloneFile(source, destination) {
    return copyFile(source, destination, constants.COPYFILE_FICLONE);
}
