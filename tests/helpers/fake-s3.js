import { createHash } from 'node:crypto';
import { Readable } from 'node:stream';
export const credentials = { accessKeyId: 'test-key', secretAccessKey: 'test-secret' };
const fail = (name, status) => Object.assign(new Error(name), { name, $metadata: { httpStatusCode: status } });
export class FakeS3 {
    objects = new Map(); calls = []; versioned = false; objectLock = false; versions = []; uploads = new Map(); ignoreConditional = false; checksums = false; listFailure = false; failKey = null; pageSize = 2; clock = 0; afterGet = null;
    // An endpoint that answers 400 to request headers it does not implement.
    refuseChecksumMode = false;
    // The names of the buckets that exist. Null: every bucket does.
    buckets = null;
    add(key, value) {
        const data = Buffer.from(value);
        this.objects.set(key, { data, ETag: `"${createHash('md5').update(data).digest('hex')}-2"`, LastModified: new Date(1700000000000 + ++this.clock), ContentType: 'text/plain' });
    }
    async send(command) {
        const op = command.constructor.name, input = command.input;
        this.calls.push({ op, input });
        const { Key, Prefix = '' } = input;
        if (op === 'CreateBucketCommand') {
            if (this.buckets?.has(input.Bucket)) throw fail('BucketAlreadyOwnedByYou', 409);
            (this.buckets ||= new Set()).add(input.Bucket);
            return {};
        }
        if (this.buckets && !this.buckets.has(input.Bucket)) throw fail('NoSuchBucket', 404);
        if (this.failKey === Key && !Key?.includes('.canvas-probe')) throw fail('AccessDenied', 403);
        const row = this.objects.get(Key);
        if (op === 'ListObjectsV2Command') {
            if (this.listFailure) throw fail('AccessDenied', 403);
            const all = [...this.objects.keys()].filter(k => k.startsWith(Prefix)).sort();
            const offset = Number(input.ContinuationToken || 0), count = Math.min(input.MaxKeys || this.pageSize, this.pageSize);
            return { EncodingType: 'url', Contents: all.slice(offset, offset + count).map(k => ({ Key: encodeURIComponent(k), Size: this.objects.get(k).data.length, ...this.objects.get(k) })),
                IsTruncated: all.length > offset + count, NextContinuationToken: all.length > offset + count ? String(offset + count) : undefined };
        }
        if (op === 'PutObjectCommand') {
            if (row && input.IfNoneMatch === '*' && !this.ignoreConditional) throw fail('PreconditionFailed', 412);
            const chunks = [];
            if (typeof input.Body === 'string' || Buffer.isBuffer(input.Body)) chunks.push(Buffer.from(input.Body));
            else for await (const chunk of input.Body) chunks.push(chunk);
            const data = Buffer.concat(chunks);
            if (input.ContentMD5 && createHash('md5').update(data).digest('base64') !== input.ContentMD5) throw fail('BadDigest', 400);
            if (this.checksums && input.ChecksumSHA256 && createHash('sha256').update(data).digest('base64') !== input.ChecksumSHA256) throw fail('BadDigest', 400);
            this.add(Key, data);
            if (this.checksums && input.ChecksumSHA256) this.objects.get(Key).ChecksumSHA256 = input.ChecksumSHA256;
            this.objects.get(Key).ContentType = input.ContentType || 'application/octet-stream';
            if (input.Metadata) this.objects.get(Key).Metadata = input.Metadata;
            if (!this.versioned) return { ETag: this.objects.get(Key).ETag };
            const VersionId = `v${this.versions.length + 1}`;
            this.versions.push({ Key, VersionId, data });
            return { ETag: this.objects.get(Key).ETag, VersionId };
        }
        if (op === 'CopyObjectCommand') {
            const sourceKey = decodeURIComponent(input.CopySource).split('/').slice(1).join('/');
            const source = this.objects.get(sourceKey);
            if (!source) throw fail('NoSuchKey', 404);
            if (input.CopySourceIfMatch && input.CopySourceIfMatch !== source.ETag) throw fail('PreconditionFailed', 412);
            const LastModified = new Date(1700000000000 + ++this.clock);
            this.objects.set(Key, { ...source, LastModified });
            return { CopyObjectResult: { ETag: source.ETag, LastModified } };
        }
        if (op === 'DeleteObjectCommand') {
            if (input.VersionId) {
                if (this.objectLock) throw fail('AccessDenied', 403);
                this.versions = this.versions.filter(v => v.VersionId !== input.VersionId);
            } else if (this.versioned) this.versions.push({ Key, VersionId: `v${this.versions.length + 1}`, deleteMarker: true });
            this.objects.delete(Key);
            return {};
        }
        if (op === 'CreateMultipartUploadCommand') { const UploadId = `u${this.uploads.size + 1}`; this.uploads.set(UploadId, Object.assign(new Map(), { Metadata: input.Metadata })); return { UploadId }; }
        if (op === 'UploadPartCommand') {
            const chunks = []; for await (const chunk of input.Body) chunks.push(chunk);
            const data = Buffer.concat(chunks);
            if (createHash('md5').update(data).digest('base64') !== input.ContentMD5) throw fail('BadDigest', 400);
            this.uploads.get(input.UploadId).set(input.PartNumber, data);
            return { ETag: `"part-${input.PartNumber}"` };
        }
        if (op === 'CompleteMultipartUploadCommand') {
            const parts = this.uploads.get(input.UploadId);
            this.add(Key, Buffer.concat(input.MultipartUpload.Parts.map(p => parts.get(p.PartNumber))));
            if (parts.Metadata) this.objects.get(Key).Metadata = parts.Metadata;
            this.uploads.delete(input.UploadId);
            return {};
        }
        if (op === 'AbortMultipartUploadCommand') { this.uploads.delete(input.UploadId); return {}; }
        if (!row) throw fail('NoSuchKey', 404);
        if (op === 'HeadObjectCommand' && input.ChecksumMode && this.refuseChecksumMode) throw fail('BadRequest', 400);
        if (op === 'HeadObjectCommand') return { ...row, ContentLength: row.data.length, ChecksumSHA256: input.ChecksumMode === 'ENABLED' ? row.ChecksumSHA256 : undefined };
        if (op === 'GetObjectCommand') {
            if (input.IfMatch && input.IfMatch !== row.ETag) throw fail('PreconditionFailed', 412);
            let data = row.data;
            if (input.Range) {
                const [, from, to] = input.Range.match(/^bytes=(\d+)-(\d*)$/);
                data = data.subarray(Number(from), to ? Number(to) + 1 : undefined);
            }
            const result = { ...row, ContentLength: data.length, Body: Readable.from([data]) };
            this.afterGet?.(Key); return result;
        }
        throw new Error(`Unexpected command ${op}`);
    }
    destroy() {}
}
