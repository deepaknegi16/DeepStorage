# Changelog

What has been delivered, one entry per feature, newest first, each tied to the commit that
delivered it. The design behind each entry is in [docs/HLD.md](docs/HLD.md) and
[docs/LLD.md](docs/LLD.md); the plan for what comes next is at the bottom.

**Keeping this file current:** a feature commit updates this file in the same commit, adding its
entry under *Unreleased*. The commit hash is not known until the commit exists, so the entry is
written with `pending` and the hash is filled in by the next commit that touches this file.

## Unreleased

### Skip rewriting blobs that are already stored — `pending` · 2026-11-29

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

1. **Orphan sweep** (roadmap item 3). Reclaim blob files that nothing references, such as those
   left by a crash mid-upload. Uses the same stripe + `isReferenced` protocol as the unlink, so it
   cannot sweep a blob an in-flight upload has pinned.
2. **Range reads** (roadmap item 4). Nearly free with fixed chunks.
3. **Verify chunk hashes on read.** The write path now catches only truncation; bit rot in a
   stored blob goes undetected. The read path already streams every byte, so hashing there is
   cheap, though a mismatch after `Content-Length` is sent can only abort the response.
4. **Re-baseline resident memory.** The README's "23 MiB per process" no longer reproduces: on
   2026-11-29 *both* this build and the previous one sat at 200–300 MiB RSS (within the 256 MiB
   heap cap, no OOM) on the same workload that measured 32 MiB on 2026-10-24. The environment
   changed, not the code; find out what before quoting a number again.
5. Then the rest of the roadmap in [docs/HLD.md](docs/HLD.md) §8: content-defined chunking,
   multipart upload, a shared metadata tier, replication, an S3-compatible surface.
