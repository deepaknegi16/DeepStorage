# Changelog

What has been delivered, one entry per feature, newest first, each tied to the commit that
delivered it. The design behind each entry is in [docs/HLD.md](docs/HLD.md) and
[docs/LLD.md](docs/LLD.md); the plan for what comes next is at the bottom.

**Keeping this file current:** a feature commit updates this file in the same commit, adding its
entry under *Unreleased*. The commit hash is not known until the commit exists, so the entry is
written with `pending` and the hash is filled in by the next commit that touches this file.

## Unreleased

### Verify chunks on read, quarantine corrupt ones — `pending` · 2026-11-29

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

1. **Integrity scrub.** Combines the dangling-reference check with verification at rest: walk
   committed chunk lists, report blobs that are missing (the parent-directory fsync gap can cause
   this), and hash the blobs that exist, quarantining corrupt ones. Today corruption is found only
   when someone reads the object; a scrub finds it before then. Report, not repair: there is
   nothing to repair from until replication exists. Reuses the sweep's scheduling and endpoint
   pattern, and needs a metadata iteration API the store does not have yet.
2. **Re-baseline resident memory.** The README's "23 MiB per process" no longer reproduces: on
   2026-11-29 *both* this build and the previous one sat at 200–300 MiB RSS (within the 256 MiB
   heap cap, no OOM) on the same workload that measured 32 MiB on 2026-10-24. The environment
   changed, not the code; find out what before quoting a number again.
3. Then the rest of the roadmap in [docs/HLD.md](docs/HLD.md) §8: content-defined chunking,
   multipart upload, a shared metadata tier, replication, an S3-compatible surface.
