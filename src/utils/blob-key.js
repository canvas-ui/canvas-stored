// How a content store names a blob: `aa/bb/<sha256 hex>`, the first two byte
// pairs of the hash as directories. The local store (backends/cas) and an S3
// bucket in `cas` mode use the same keys, so one is a plain copy of the other.

const KEY = /^([0-9a-f]{2})\/([0-9a-f]{2})\/(\1\2[0-9a-f]{60})$/;

/** The key of the blob whose SHA-256 is `hex`. */
export const blobKey = hex => `${hex.slice(0, 2)}/${hex.slice(2, 4)}/${hex}`;

/** The SHA-256 (hex) a blob key names, or null when `key` is not a blob key. */
export const blobHash = key => KEY.exec(String(key))?.[3] ?? null;
