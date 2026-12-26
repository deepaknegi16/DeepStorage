# Changelog

What has been delivered, one entry per feature, newest first, each tied to the commit that
delivered it. The design behind each entry is in [docs/HLD.md](docs/HLD.md) and
[docs/LLD.md](docs/LLD.md); the plan for what comes next is at the bottom.

**Keeping this file current:** a feature commit updates this file in the same commit, adding its
entry under *Unreleased*. The commit hash is not known until the commit exists, so the entry is
written with `pending` and the hash is filled in by the next commit that touches this file.

## Unreleased

### Fix: S3 PutObject ignored `If-None-Match` and `If-Match` — `pending` · 2026-12-26

- A client that asked not to overwrite an object overwrote it, and was told it had succeeded.
- `If-None-Match: *` now only creates, and `If-Match` only replaces the version it names; otherwise
  `412 PreconditionFailed`, or `404 NoSuchKey` when `If-Match` finds no object, as in S3. Any other
  `If-None-Match` value is `501`.
- Decided inside the metadata commit, under its lock, so of several concurrent creates exactly one
  wins. Also tried before the body is read, so a refused upload need not send all of it.
- Not done: the native `PUT /objects/` still ignores both headers, and CompleteMultipartUpload still
  answers them with `501`.
- Verified: 514 automated tests (+8), including a key created while the losing body streams;
  `scripts/s3.sh` 76/76 (+7, with 8 concurrent creates) against a content-defined and a fixed store;
  `e2e.sh` 89/89; `durability.sh` 35/35; `memory.sh` 5/5.

### S3 multipart upload — `2ba641a` · 2026-12-26

Roadmap item 9, second slice. S3 tools switch to multipart for large files, so they now work with
their default settings.

- CreateMultipartUpload, UploadPart, ListParts (paged), CompleteMultipartUpload and
  AbortMultipartUpload, on top of the native multipart upload: an upload is the same upload in both
  APIs, with the same durability, restart and 7-day expiry behaviour.
- A part's body goes through the same checks as PutObject's: signed hash, `Content-MD5`,
  `aws-chunked` signatures and `x-amz-checksum-*`, all before the part is committed. A refused part
  leaves the one it would have replaced.
- ETags are S3's: a part's is its MD5, the object's `"<md5 of the parts' MD5s>-<parts>"`. The native
  `sha256:` ETags are unchanged. A completion may name parts by either digest.
- Storage: part records gain a version 2 with an MD5. Version 1 parts still read, so an upload in
  progress across the upgrade completes; its object shows the SHA-256 form. A part stored by this
  build needs this build or later to read.
- Refused, not ignored, on completion: `If-Match`/`If-None-Match` and a whole-object checksum (`501`).
  `x-amz-mp-object-size` is checked.
- A PUT with a `partNumber` but no `uploadId` is a `400`, never an overwrite of the object; reading
  an object by a `partNumber` above 1 is a `501`.
- Not done: ListMultipartUploads, UploadPartCopy, S3's 5 MiB minimum part size (smaller parts are
  accepted), and repeating a completion that already succeeded, which is `NoSuchUpload`.
- Verified: 506 automated tests (+15); `scripts/s3.sh` 69/69 (+20) with boto3 against a
  content-defined and a fixed store; `e2e.sh` 89/89; `durability.sh` 35/35; `memory.sh` 5/5; 1 GiB in
  128 parts through S3 with data-service at `-Xmx128m`, byte-identical, 16 MiB live heap after; an
  upload started on the previous build completed over S3 on this one, byte-identical.

### S3-compatible API, first slice — `8b357bd` · 2026-12-20

Roadmap item 9, first slice: enough for S3 tools to browse, upload, download and delete.

- data-service serves S3 on a port of its own (`deepstorage.s3.enabled`, port 9000), through a
  filter that owns every request on that port. S3 puts buckets at the URL root, where they would
  collide with `/objects`. One bucket (`deepstorage`), which is the whole store, so objects are
  shared with the native API both ways.
- SigV4 on every request, verified against AWS's published S3 examples; clock skew bounded at
  15 minutes; anonymous, SigV2 and presigned requests refused with a reason.
- ListBuckets, HeadBucket, GetBucketLocation, GetBucketVersioning; ListObjects v1 and v2 with
  `delimiter` folders, paging and `encoding-type=url`; Put/Get/Head/Delete object with ranges and
  `If-Match`/`If-None-Match`/`If-(Un)Modified-Since`; DeleteObjects. Everything else is `501`, so
  CopyObject (a PUT with an empty body) is never mistaken for a PutObject that would empty the target.
- Every integrity promise a request makes is kept without buffering the body. A hex payload hash
  and `Content-MD5` are checked by chunk-service before it commits. `aws-chunked` signatures (signed,
  signed-trailer, unsigned-trailer) and `x-amz-checksum-*` (CRC32, CRC32C, CRC64/NVME, SHA-1,
  SHA-256) are checked as the body streams, and fail before it ends. Those uploads go to storage
  without a length, so storage cannot reach end of stream, and commit, before the last check.
- A resumed ranged download is pinned to the version its `If-Match` checked, so a replacement in
  between is a `412`, never a range of a different object spliced onto the old one.
- Storage: objects record an MD5 (object record version 3), S3's ETag. Objects stored before have
  none and show their SHA-256 form. Listing gains `startAfter` and `delimiter`, with each folder
  skipped by one seek. Keys may end in one `/` (S3's folder markers).
- Not done: multipart over S3 (clients must disable it or raise their threshold), CopyObject,
  more buckets or credentials, user metadata, presigned URLs, TLS.
- Verified: 491 automated tests (+68: 37 in the new S3 package, 7 contract cases × 2 stores, +3
  codec, +3 service, +2 HTTP integration, +7 key validation, +2 client); `scripts/s3.sh` 49/49 with
  boto3, twice, against a content-defined and a fixed store, including a flipped byte in a signed
  chunk refused with nothing stored although every byte had reached storage; `e2e.sh` 89/89 twice;
  `durability.sh` 35/35; `memory.sh` 5/5; 1 GiB through S3 with data-service at `-Xmx128m`,
  byte-identical, 15 MiB live heap after.
- Not verified: S3 Browser itself, which runs only on Windows. Checked with boto3, the AWS SDK.

### Fix: a `+` in a key was stored as a space — `8b357bd` · 2026-12-20

- `PUT /objects/a+b.txt` stored the key `a b.txt`, since Milestone 1. The storage client put the
  key into the internal query string as literal URI-template text, which Spring encodes only where
  a character is illegal, so the `+` went through unencoded and Tomcat decoded it as a space.
- Every key, and every upload id, now travels as a URI variable, which is encoded in full. Found
  while writing the S3 gateway, since S3 clients use `+` in file names freely; confirmed against
  the previous build before fixing. Covered by `keysAreEncodedStrictly` and checks in `e2e.sh` and
  `s3.sh`.

### Multipart upload — `fe209ca` · 2026-12-20

Roadmap item 6.

- `POST /objects/{key}?uploads` starts an upload; `PUT …?uploadId=&partNumber=` stores a part
  (1–10,000, any order, a re-send replaces it); `GET …?uploadId=` lists stored parts for resuming;
  `POST …?uploadId=` completes from a JSON list of `{partNumber, etag}`; `DELETE …?uploadId=` aborts.
- A part goes through exactly the write path a whole `PUT` does (`ingest` now delegates to a shared
  `storeThenCommit`), and on success its chunks become **committed** references held by the part.
  So a part is durable when its `200` is sent, survives a restart, and is never swept.
- Completion is one atomic metadata write under the lock: it installs the object, moves the parts'
  references to it, releases parts it does not list and the version it replaces, and drops the
  upload. The listed ETags are checked inside that step, so a part re-uploaded concurrently
  cannot slip in unseen; a stale or missing part, or an out-of-order list, is a `400` naming it.
- The object's ETag is `"sha256:<hex>-<parts>"`, the SHA-256 over the parts' raw digests: the S3
  scheme, with SHA-256. Hashing the object's own bytes would mean reading them all back during
  the completion request. `ObjectSummary` and `ObjectMetadata` gain `parts` (0 for a single
  upload), boxed so JSON from an older build still reads.
- Uploads idle for `deepstorage.multipart.expire-after` (7 days, measured from the last part) are
  aborted hourly; the "still idle?" test is made under the lock, so one that just made progress
  survives.
- Storage: RocksDB gains `uploads` and `parts` column families, created on open, so existing stores
  open unchanged. Object records gain a version 2 with a part count, **written only for multipart
  objects**, so every other object stays version 1 byte for byte.
- Plain object routes now declare `!uploadId`: a part `PUT` missing `partNumber` is a `400`, never
  an overwrite of the object with one part's bytes.
- Caught before commit: a new data-service reading an old chunk-service's JSON (no `parts`) failed
  every upload and listing, because Jackson 3 refuses a missing primitive. Found by a client test.
- Not done: a public listing of uploads in progress (they are listed internally for expiry), and
  naming affected uploads in a scrub report (a damaged part chunk is reported by hash).
- Verified: 423 automated tests (+89: 19 contract cases × 2 stores including a 16-thread invariant
  over objects and parts, +4 persistence, +7 codec, 21 service, +1 sweep, 4 HTTP integration, +14
  data-service); `e2e.sh` 86/86 (+23, run twice on one store); `durability.sh` 35/35 (+9: an upload
  started before a restart is kept by a sweep after it and completes); `memory.sh` 5/5 (13–15 MiB
  live heap). `memory.sh` does not push a part through; parts use the same streaming code as `PUT`.

### Content-defined chunking by default, with a recorded store layout — `0366ede` · 2026-11-29

Closes the "decide the chunking default" step.

- New stores use content-defined chunking. Each store records its `chunking` and `chunk-size` in
  `<root>/layout.properties` when it is created (staged, fsynced, renamed), and every start reads
  them back. Left unset, both settings adopt the recorded values; the yaml no longer sets them.
- A setting that differs from the record refuses to start, naming both layouts. Stored objects
  would still read, but new uploads would stop deduplicating against them, and nothing would
  fail. Pass `deepstorage.storage.allow-layout-change=true` to switch on purpose.
- Existing stores are not switched by an upgrade: one that holds data but has no record predates
  layouts, so it is recorded as `fixed`, the only default it could have had. An explicit setting
  still wins. An unreadable record is refused, never overwritten.
- Checked by hand: a fresh root records `content-defined` (24 MiB of random data → 9 blobs,
  against 6 fixed), a store with data and no record is recorded `fixed`, and an 8 MB
  `chunk-size` against a 4 MiB store refuses with a message naming
  `allow-layout-change`.
- `e2e.sh` counts blobs at fixed offsets, so it now refuses a content-defined store with a clear
  message instead of failing check by check; run chunk-service with `chunking=fixed` for it.
  `durability.sh` creates its store as fixed, then restarts it with the setting unset.
- Verified: 334 automated tests (+10 in `StoreLayoutTest`); `durability.sh` 26/26 (+5: layout
  recorded, adopted on restart, a different one refused with the record unchanged); `e2e.sh`
  63/63; `memory.sh` 5/5 on the new default (13–15 MiB live heap).

### Pipelined blob fsyncs — `9d62ced` · 2026-11-29

- Measured first, as planned. With blob fsync removed entirely as a ceiling, fsync was ~45% of
  upload time in both chunking modes. JDK 25's `force(true)` on macOS turned out to be a full
  drive-cache flush (~5 ms per 4 MiB, against ~1.8 ms for a plain `fsync()`), so blobs were
  genuinely durable and the cost genuine.
- `BlobStore.put` is now `stage` → `sync` → `publish`. Ingest stages each new blob on the upload
  thread (a page-cache copy, so the buffer is free at once), then syncs and publishes it on a
  virtual thread while the next chunk arrives. At most 4 in flight per upload; repeats within an
  upload are written once; the stripe is held only for the existence check and the rename.
- The commit waits for every blob, so a `201` still never outlives its data. A failed fsync fails
  the upload, and an aborted upload waits for its in-flight blobs before unwinding.
- Measured on 256 MiB of new content through both services: fixed 0.78–0.79 s → 0.42 s;
  content-defined 0.97–1.02 s → 0.59–0.62 s, near the fsync-free ceiling. Under heavy machine load
  the gain shrinks, but it was never slower. Memory unchanged (`memory.sh`: 13–15 MiB live heap).
- Not done: grouping fsyncs as a plain `fsync` per file plus one `F_FULLFSYNC` per upload, which
  measured at ~half the per-file cost on macOS. It needs native calls and does not apply on Linux.
- Bug caught by the new tests before commit: the in-flight bound allowed one staging file more
  than documented, because a blob was staged before its slot was taken.
- Verified: 324 automated tests (+6, and the pipeline tests repeated six times clean); `e2e.sh`
  63/63; `durability.sh` 21/21 twice, including the `kill -9` mid-upload case; `memory.sh` 5/5.

### Content-defined chunking (opt-in) — `984bc56` · 2026-11-29

Roadmap item 5.

- `ContentDefinedChunker`: FastCDC, a Gear rolling hash with level-2 normalized chunking. Enable
  with `deepstorage.storage.chunking=content-defined`; `chunk-size` becomes the maximum (bounds
  512 KiB / 2 MiB / 4 MiB at the default), so the per-upload buffer and upload memory are unchanged.
- Measured end to end: after a 256 MiB object, a copy with one byte inserted at offset 1000 added
  **1 blob**, against **65** with fixed chunking.
- **Not the default**, deliberately: it makes ~1.8× as many chunks, and each new chunk pays its own
  blob fsync, so uploads of new content take 1.00–1.05 s per 256 MiB against 0.68–0.75 s (six
  runs). Downloads are unchanged, and the chunker itself scans at ~1.6 GiB/s. Switching also
  forfeits dedup between content stored under the two strategies.
- The Gear table, masks and bounds are frozen like an on-disk format; a golden test asserts exact
  boundaries for a fixed input.
- Range reads needed no change: they already locate offsets by blob length, and now have tests
  at every variable chunk boundary.
- Verified: 318 automated tests (+20); `e2e.sh` and `durability.sh` run with the default.

### Memory re-baselined; `scripts/memory.sh` — `5f8a973` · 2026-11-29

- Found why "23 MiB resident per process" stopped reproducing: it was never the real footprint.
  macOS `ps` RSS excludes compressed pages, so under memory pressure it under-reads. The same
  build commits ~170 MiB *at idle* (Native Memory Tracking); one run today read 91 MiB RSS against
  186 MiB committed. No code change caused it, and none fixes it.
- The streaming property is intact and now asserted: after 3 GiB through 256 MiB heaps, each
  process retains a **13–15 MiB live heap** (heap in use after a full GC), the same as at idle.
- New `scripts/memory.sh` (5 checks) measures live heap, heap in use, JVM committed, footprint
  and RSS, and fails if live heap exceeds 64 MiB. README, HLD and LLD now quote it instead of RSS,
  with sizing guidance: ~200 MiB per process plus `threads.max × chunk-size` of upload buffers.
- Serial GC measured as an alternative: commits ~350 MiB for the same throughput, so G1 stays.
- Verified: `memory.sh` 5/5 on two runs; no Java code changed, so the 298 automated tests stand.

### Integrity scrub — `64b89aa` · 2026-11-29

- `IntegrityScrubber` re-hashes every distinct committed blob, quarantines corrupt ones (so the
  next upload of their content repairs them), reports missing ones (dangling references), and
  names the affected objects to re-upload. It finds damage before anyone reads the object.
- Pages through committed chunk hashes, so the metadata lock is held per page, never per scan;
  every verdict is re-made under the hash's stripe, so a delete or repair mid-scan is not
  misreported.
- Throttled to 64 MiB/s by default (`deepstorage.scrub.max-read-rate`, `0` for none). Measured:
  1 GiB in 16.0 s at the default, 0.8 s unthrottled.
- Daily after a 1 h initial delay, and on demand via `POST /internal/maintenance/scrub`.
- New `MetadataStore` methods `isCommitted`, `committedChunksAfter` and `objectsAfter`, covered
  by the contract suite against both stores.
- Verified: 298 automated tests (+17); `e2e.sh` 63/63 (+8: corrupts one blob and deletes
  another without reading anything, and the scrub names both and all three affected objects);
  `durability.sh` 21/21.

### Verify chunks on read, quarantine corrupt ones — `8046c6c` · 2026-11-29

- Every chunk a download reads in full is hashed as it streams and checked against its hash.
  A mismatch aborts the response: `Content-Length` is already sent, so the client sees a short
  body and fails the download rather than accepting corrupt bytes as complete.
- A corrupt blob is re-checked under its stripe and moved to `<root>/quarantine/`. That matters
  because the write path's intact check is length-only: without quarantine, a bit-flipped blob
  would survive every re-upload. Now the next upload of that content writes a good copy and
  repairs every object using it.
- Not verified: the first and last chunk of a range, where the range covers only part of them.
  Verifying those would mean reading up to 8 MiB extra for a few bytes; a test pins the trade-off.
- Cost on a full read is within measurement noise (1 GiB: 1.03–1.13 s against 1.02–1.05 s), so
  verification is always on.
- Fixed along the way: once a download failed mid-stream, both services' exception handlers tried
  to write a problem body onto the committed response and failed with a converter error. data-service
  also logged the abort at ERROR as "chunk-service is unreachable", which it was not. Both now log one
  accurate WARN and rethrow, so the connection is aborted on each hop.
- Verified: 281 automated tests (+12); `e2e.sh` 55/55 (+6: a flipped byte fails the download through
  both services, is quarantined, and is repaired by re-upload); `durability.sh` 21/21.

### Range reads — `c94a6ee` · 2026-11-29

Roadmap item 4.

- `GET` honours a single `Range: bytes=a-b | a- | -n` (RFC 9110) with `206` and `Content-Range`,
  answers `416` with `Content-Range: bytes */size` past the end, and supports `If-Range` against
  the strong ETag. `Accept-Ranges: bytes` on `GET` and `HEAD`. A multi-range or malformed request
  gets the whole object, which the RFC permits.
- Resolved in chunk-service; data-service forwards the headers and relays `206`/`416` unchanged.
- The start is found by blob lengths rather than `offset / chunkSize`: no metadata format change,
  and correct for variable-size chunks once content-defined chunking lands.
- Measured: the last 1 MiB of a 1 GiB object in ~5 ms through both services, against ~1 s for
  the whole object.
- Verified: 269 automated tests (+41), including every range ending on, before or after a chunk
  boundary checked against the original bytes; `e2e.sh` 49/49 (+7, ranges against `dd` slices);
  `durability.sh` 21/21.

### Orphan sweep — `5c2928b` · 2026-11-29

Roadmap item 3.

- `OrphanSweeper` walks the blob tree and reclaims every blob that is neither committed nor
  pinned, plus staging files older than `staging-grace` (15 min). Runs hourly (after a 5 min
  initial delay) and on demand via `POST /internal/maintenance/sweep`, which returns a JSON report.
- Safe under load: every deletion now goes through one method, `reclaimIfUnreferenced`, the stripe
  and re-check from the unlink race fix, so an upload of the same content is never harmed.
- Refuses to run where its answer could be catastrophically wrong: never with the in-memory
  engine, and not when metadata is empty but blobs exist (usually a misconfigured metadata
  directory). Only files that are named and placed exactly like blobs are ever candidates.
- One sweep at a time; a concurrent request is skipped with a reason.
- Verified: 228 automated tests (+13); `durability.sh` now kills chunk-service with `kill -9`
  during a 512 MiB upload, restarts it, and asserts the sweep reclaims exactly the stranded blobs
  and leaves the live object intact — 21/21 on three runs; `e2e.sh` 42/42.

### Skip rewriting blobs that are already stored — `c803dd0` · 2026-11-29

- `BlobStore.put` checks the target first and skips the write when a blob of the expected length
  already exists, returning whether it wrote. Duplicate content now costs a `stat` instead of a
  write and a full device flush per 4 MiB chunk.
- A blob of the wrong length is logged and rewritten, so a truncated blob is still repaired the
  next time its content is uploaded.
- Safe because the service calls `put` under the hash's `ChunkLocks` stripe after pinning, so no
  unlink can run between the check and the commit. The precondition is on the interface.
- Measured A/B against `2955332`, three rounds, fresh storage each: 2 GiB of zeros 5.3–10.7 s →
  2.55 s; re-uploading 1 GiB of random content under a new key 3.7–6.6 s → 1.25–1.38 s; uploads
  of new content unchanged.
- Verified: 215 automated tests (+2), `e2e.sh` 42/42, `durability.sh` 13/13, 2 GiB round trip
  byte-identical under 256 MiB heaps.

### Fix: unlink race could lose a freshly written blob — `2955332` · 2026-10-24

A correctness fix, found while planning; it had existed since Milestone 1.

- **The defect:** orphaned blobs were unlinked after the metadata lock was released, with no
  re-check. An upload of identical content could pin the chunk and write its blob in that gap,
  and the late unlink then removed it, so the upload committed an unreadable object. Reachable
  from delete, overwrite, a finished download, and a failed upload's unwind.
- **The fix:** blob writes and unlinks of a hash share a stripe of `ChunkLocks` (writer pins first,
  then takes the stripe), and the unlink re-checks the new `MetadataStore.isReferenced` under it
  before deleting.
- Verified: two latch-driven regression tests force each interleaving and **fail against the
  previous code** (one with the actual data loss); 213 automated tests (+13), `e2e.sh` 42/42,
  `durability.sh` 13/13.

## Delivered

### In-memory pins: one metadata fsync per object — `129bb85` · 2026-10-24

Roadmap item 2.

- Each chunk's reference count is split into **committed references** (durable, RocksDB) and
  **in-flight pins** (in memory, `PinTable`), both consulted under the same lock.
- `retain`, `getAndRetain` and `release` write nothing. `commit` converts an upload's pins into
  committed references in the same `WriteBatch` that installs the object.
- Ingest: one metadata fsync per object instead of one per chunk. Downloads: none.
  Measured against the store, a 512-chunk ingest's metadata cost fell from ~1.4 s to ~5 ms.
- A crash mid-upload no longer leaves a reference count that nothing can release.
- Contract tightened for both stores: `release` drops pins only; `commit` refuses, changing
  nothing, unless every chunk occurrence is pinned.
- Verified: 200 automated tests (+15), `e2e.sh` 42/42, `durability.sh` 13/13, 2 GiB round trip
  under 256 MiB heaps.

### Persistent metadata in embedded RocksDB — `ca3806c` · 2026-09-28

Roadmap item 1.

- `RocksDbMetadataStore` replaces the in-memory store as the default; objects and reference
  counts survive a restart. Previously a restart orphaned every blob.
- Two column families (`objects`, `chunk_refs`); each mutation is one `WriteBatch` across both.
  The lock is kept for read-modify-write isolation.
- Versioned binary codec for the on-disk format; fsynced writes by default.
- RocksDB's directory lock makes a second instance on the same root fail at startup.
- `MetadataStoreContractTest` runs every behaviour against both stores.
- Verified: 185 automated tests, `e2e.sh` 42/42, new `durability.sh` 13/13.

### Milestone 1: chunked object storage — `1909a5c` · 2026-09-28

- Two Spring Boot services: `data-service` (public API, stateless) and `chunk-service`
  (chunking, blob storage, metadata).
- `PUT`, `GET`, `HEAD`, `DELETE` and prefix listing over `/objects/{key}`.
- Fixed 4 MiB chunks stored once under their SHA-256, so identical content is deduplicated.
- Per-occurrence reference counting, pinned before blobs are written, with reclamation on
  overwrite and delete.
- End-to-end streaming: 2 GiB through both services under `-Xmx256m`, byte-identical.
- Verified: 124 automated tests, `e2e.sh` 42 checks.

## Next steps

Ordered by what they protect. A correctness defect comes before every feature.

1. **The rest of the S3 surface** (item 9), moved ahead of items 7 and 8 by choice on 2026-12-20.
   CopyObject next (rename and move), then user metadata, presigned URLs, ListMultipartUploads.
2. **Shared metadata tier** (item 7). The fix for single-instance, and the precondition for
   replication.
3. **Replication** (item 8). Turns the scrub's "missing, report only" and the read path's
   "corrupt, quarantine until re-upload" into automatic repair from a good copy.
