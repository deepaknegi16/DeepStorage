# DeepStorage — High Level Design

**Status:** Milestone 1 implemented and verified; persistence, verified reads, range reads, scrub, content-defined chunking and multipart upload added since · **Version:** 0.1.0-SNAPSHOT · **Last updated:** 2026-12-26

---

## 1. Purpose

DeepStorage is a key–value object store: clients `PUT` an opaque byte stream under a key and
`GET` the identical bytes back. Internally an object is never stored as one file. It is split
into **chunks** (cut where the content says, by default), each chunk is stored once under the hash of its own content, and the
object itself becomes metadata plus an ordered list of chunk hashes.

That indirection buys three things:

| Property | Mechanism |
|---|---|
| **Deduplication** | Identical chunks collapse to one blob, within and across objects |
| **Bounded memory** | Work happens one chunk at a time, so object size is bounded by disk, not RAM |
| **Integrity** | A blob's address *is* its hash, so a corrupt blob is detectable by construction |

### Goals for Milestone 1

A closed, verifiable loop — upload, download, metadata, listing, deletion with space
reclamation — built on interfaces that let the storage engine be replaced without touching the
request path.

### Explicit non-goals for Milestone 1

Authentication, multipart/resumable upload, range reads, replication, and cross-region durability.
Each is deferred deliberately, not overlooked; §8 places them.

### Added since: persistent metadata

Metadata now lives in an embedded RocksDB instance rather than process-local maps, so it survives
a restart. This closes roadmap item 1 and removes the limit that made a restart orphan every blob
on disk. It does **not** make the storage tier horizontally scalable — §8 explains why.

### Added since: integrity scrub

A scheduled pass (daily, throttled) that re-hashes every committed blob, quarantines corrupt ones,
reports dangling references, and names the affected objects. It is the sweep's mirror image: the
sweep finds blobs nothing references, the scrub finds references nothing satisfies.

### Added since: verified reads

Every chunk a download reads in full is hashed as it streams and checked against its hash. A
mismatch aborts the response and moves the blob to quarantine, so the next upload of that content
writes it afresh. Detection and self-repair, not correction: correcting needs a second copy.

### Added since: range reads

`GET` honours a single `Range: bytes=…` (RFC 9110) with `206` and `Content-Range`, `416` past the
end, and `If-Range` against the strong ETag. The range is resolved in chunk-service; data-service
forwards the headers and relays the status. Closes roadmap item 4.

### Added since: in-memory pins, one metadata fsync per object

Pins held by in-flight uploads and downloads are no longer persisted. They live in memory beside
the durable committed counts, under the same lock, and `commit` converts an upload's pins into
committed references in the batch that installs the object. Ingest drops from one metadata fsync
per chunk to one per object, downloads write nothing, and a crash mid-upload no longer leaves a
reference count that nothing can ever release. Closes roadmap item 2.

### Added since: multipart upload

An object can be sent as up to 10,000 numbered parts, each its own request, then assembled. A
part is durable when its response is sent: its chunks become committed references held by the
part, so a failed part is retried alone, parts upload in parallel, and an upload survives a
restart. Completion moves the parts' references to the object in one atomic write. The object's
ETag is the SHA-256 over its parts' digests, marked `-<parts>`; uploads idle for 7 days are
aborted. Closes roadmap item 6.

### Added since: S3-compatible API

data-service can serve a minimal S3 API on a port of its own (9000), so S3 tools can use the store.
One bucket, which is the whole store, shared with the native API. SigV4 authentication on every
request; ListBuckets, ListObjects v1/v2 with folders and paging, Put/Get/Head/Delete object,
DeleteObjects, ranges and conditional requests. Every integrity promise a request makes about its
body (a signed payload hash, `aws-chunked` signatures, `Content-MD5`, a CRC) is enforced before the
object is committed, without buffering it. Objects now record an MD5 for S3's ETag. Multipart
upload works over S3 too, on the native implementation, with S3's composite MD5 ETag. CopyObject is not
implemented and says so with `501`. The first two slices of roadmap item 9.

---

## 2. System context

```mermaid
flowchart LR
    C["Client<br/>curl, SDK, service"]
    subgraph DS["DeepStorage"]
        D["data-service :8080<br/>public API, stateless"]
        K["chunk-service :8081<br/>storage engine"]
        FS[("Filesystem<br/>content-addressed blobs")]
        KV[("RocksDB<br/>objects + chunk refcounts")]
    end
    C -->|"HTTP/1.1<br/>PUT / GET / HEAD / DELETE"| D
    D -->|"HTTP/1.1<br/>streamed body"| K
    K --> FS
    K --> KV
```

Two processes, one hop between them. The boundary is deliberate: it forces a wire contract
between the API and the storage engine from day one, so the engine can later be scaled,
replaced, or sharded without the API being rewritten around it.

---

## 3. Components

### 3.1 data-service (`:8080`, and `:9000` for S3)

The public API, and **nothing else**. It holds no state and never touches disk.

- Validates and normalises the object key.
- Streams the request body straight through to chunk-service without buffering it.
- Streams the response body back, copying `Content-Type`, `Content-Length`, `ETag`,
  `Last-Modified`.
- Projects internal metadata down to the public shape, so chunk hashes never leak.
- Forwards storage errors verbatim, so a 404 means the same thing at the edge as inside.

Because it is stateless, it scales horizontally without coordination.

When enabled, a second Tomcat connector serves the S3-compatible API, handled by a servlet filter
that owns every request on that port (`S3Gateway`). It authenticates, translates to the same
storage calls, and renders S3's XML. S3 puts buckets at the root of the URL space, so a port of its
own is what keeps `GET /{bucket}` from ever colliding with `GET /objects`.

### 3.2 chunk-service (`:8081`)

The storage engine, and the only process that touches disk. Owns three collaborators, each
behind an interface:

| Interface | M1 implementation | Responsibility |
|---|---|---|
| `Chunker` | `FixedSizeChunker` (default) or `ContentDefinedChunker` | Split a stream into 4 MiB chunks, or FastCDC chunks of 512 KiB–4 MiB |
| `BlobStore` | `FileSystemBlobStore` | Store/retrieve/unlink chunks by content hash |
| `MetadataStore` | `RocksDbMetadataStore` (default), `InMemoryMetadataStore` | Object metadata + chunk reference counts |

`ObjectStorageService` orchestrates them. It owns the ordering rules in §6, which is where the
system's correctness actually lives.

### 3.3 common

The wire DTOs (`ObjectMetadata`, `ObjectSummary`, `ListObjectsResponse`) and key validation
(`ObjectKeys`), shared by both services. Spring-free: plain records and pure functions.

Sharing DTOs across a service boundary is an acknowledged coupling. It buys type safety now; the
day the contract needs to version independently, each service takes its own copy.

---

## 4. Data model

An object is metadata; the bytes live in blobs.

```mermaid
erDiagram
    OBJECT ||--o{ CHUNK_REF : "ordered list"
    CHUNK_REF }o--|| BLOB : "addresses"
    UPLOAD ||--o{ PART : "numbered"
    PART ||--o{ CHUNK_REF : "ordered list"
    OBJECT {
        string key PK
        long   size
        string etag "SHA-256 of whole object, or of its parts' digests"
        string contentType
        instant createdAt
        list   chunkHashes "ordered, may repeat"
        int    parts "0 unless assembled from a multipart upload"
    }
    UPLOAD {
        string uploadId PK "128 random bits"
        string key "the object it will become"
        instant updatedAt "last part stored; drives expiry"
    }
    PART {
        int    partNumber PK "1..10000"
        long   size
        string etag "SHA-256 of the part"
        list   chunkHashes "ordered, may repeat"
    }
    BLOB {
        string hash PK "SHA-256, 64 hex chars"
        int    refCount "occurrences + in-flight pins"
    }
```

Two keyspaces:

- `objects`: `key → ObjectMetadata`, ordered so a prefix listing is a range scan.
- `chunkRefs`: `hash → int`, the **occurrences across committed objects and stored parts**. This
  is the durable half of the count.
- `uploads` and `parts`: multipart uploads in progress, and their parts by number. A part holds
  committed references, not pins, because it must outlive its request and the process.

The other half, **in-flight pins** from uploads not yet committed and downloads still streaming,
is held in memory only (§6.2). A blob is unreachable, and can be unlinked, when both are zero.

In RocksDB these are four column families; a store from before multipart uploads opens unchanged
and gains the two empty ones. Keys are UTF-8, so RocksDB's bytewise comparator gives
exactly code-point order, matching the in-memory store's ordering for every key in the Basic
Multilingual Plane. Values use an explicit versioned binary format rather than JSON: this is a
durable format, and delegating it to a JSON mapper would tie bytes already on disk to that
mapper's conventions. It is also half the size, since chunk hashes dominate and 32 raw bytes beat
64 hex characters.

`chunkHashes` is ordered and may contain the same hash more than once — 12 MiB of zeros is three
references to one blob. Every occurrence counts separately (§6.2).

---

## 5. Request flows

### 5.1 Upload

```mermaid
sequenceDiagram
    participant C as Client
    participant D as data-service
    participant K as chunk-service
    participant M as MetadataStore
    participant B as BlobStore

    C->>D: PUT /objects/docs/report.bin
    D->>D: normalise key, reject form encodings
    D->>K: PUT /internal/objects?key=… (body streamed)
    loop per 4 MiB chunk
        K->>K: hash chunk, update object digest
        K->>M: retain(hash)
        K->>B: put(hash, bytes)
    end
    K->>M: commit(metadata)
    M-->>K: hashes orphaned by the replaced version
    K->>B: unlink those blobs
    K-->>D: 201 + ObjectMetadata
    D-->>C: 201 + ObjectSummary
```

The body is never collected into an array at any point in that path.

### 5.2 Download

`data-service` proxies a single `GET`. chunk-service pins the object's chunk list, sets
`Content-Length` from metadata *before* the first byte, and streams the blobs in order. The pin
is released when the response completes.

Pinning matters: a download opens blobs lazily, so without it a concurrent `DELETE` could unlink
chunk 7 after `Content-Length` had already been sent — a failure the client would see as a
truncated body on an otherwise successful response.

### 5.3 Delete

Remove the metadata entry, drop one reference per chunk occurrence, unlink whatever reached
zero. Idempotent in effect: a second delete is a 404.


### 5.4 Multipart upload

```mermaid
sequenceDiagram
    participant C as Client
    participant D as data-service
    participant K as chunk-service
    participant M as MetadataStore

    C->>D: POST /objects/movie.mp4?uploads
    D->>K: POST /internal/uploads?key=…
    K->>M: createUpload (durable)
    K-->>C: 201 {uploadId}
    par each part, any order, retried alone
        C->>D: PUT ?uploadId=…&partNumber=n (body streamed)
        D->>K: PUT /internal/uploads/{id}/parts/n
        K->>K: chunk, retain, write blobs: the same path as a whole PUT
        K->>M: commitPart: pins → committed refs held by the part
        K-->>C: 200 + part ETag
    end
    C->>D: POST ?uploadId=… {parts: [{n, etag}, …]}
    D->>K: POST /internal/uploads/{id}/complete
    K->>M: completeUpload: one batch installs the object,<br/>moves the parts' refs to it, drops the upload
    M-->>K: orphans (unlisted parts, replaced version)
    K-->>C: 201 + ObjectSummary, ETag "sha256:…-N"
```

The check that the listed ETags match the stored parts runs under the metadata lock, inside the
same atomic step that installs the object, so a part re-uploaded concurrently can never slip in
between being checked and being used.
---

## 6. The three decisions that carry correctness

Each has a named regression test; §3, §5&ndash;§6 and §8 of the [LLD](LLD.md) have the mechanics.

### 6.1 Chunk boundaries come from byte offsets, never from `read()`

`InputStream.read(buf, 0, n)` may legally return fewer than `n` bytes while the stream is still
open, and over HTTP it routinely does — Tomcat tends to return one transfer chunk per call.
Sizing chunks by whatever `read` returned would make boundaries a function of network
packetisation, so **the same content uploaded twice would produce different hashes and dedup
would silently stop working**. `readNBytes` blocks until the buffer is full or EOF, so a short
return means EOF and boundaries depend only on offset.

Verified end to end: the same bytes sent with `Content-Length` and with chunked
transfer-encoding produce an identical ETag and add zero new blobs.

### 6.2 Chunks are pinned *before* their blobs are written, counted per occurrence

> `rc[h]` = occurrences of `h` across committed objects + occurrences held by in-flight
> operations. `rc[h] == 0` ⟺ nothing can reach the blob.

Retain-before-write closes two holes that a commit-time increment leaves open:

- **Overwrite would destroy live data.** `[A,B,C]` → `[A,B,D]` under "release old, then retain
  new" drives `rc[A]` and `rc[B]` through zero, so blobs A and B are unlinked *while the
  just-committed object still references them*. Retaining first makes them go 1→2→1, never
  touching zero.
- **A write/GC race.** Between "blob written" and "an object references it", the count would be
  zero, so a concurrent delete could sweep it.

**Pins are in memory; committed references are durable.** A pin only has to outlive the request
that took it, and no request outlives the process, so persisting it buys nothing — and costs one
fsync per chunk, plus a permanent leak when a crash strands an upload's retains with no object
to release them. Pins are visible to concurrent operations anyway, because the orphan decision
reads both halves of the count under the same lock. `commit` converts the upload's pins into
committed references in the same `WriteBatch` that installs the object, so the durable state only
ever moves from one consistent committed state to the next.

Counting **occurrences** rather than distinct hashes is what makes a repeated chunk correct with
no special case. Asymmetry is the bug to avoid: increment-per-occurrence with
decrement-per-distinct leaks blobs forever; the reverse deletes live data.

### 6.4 Unlinks re-check, under a per-hash lock that blob writes share

An orphan list is true when the store returns it and can be stale by the time the blob is
unlinked, because the store's lock has been released in between. An upload of identical content
can pin the hash and write its blob in that gap; unlinking on the stale list would then remove a
blob the upload is about to commit. So blob writes and unlinks of a hash take the same stripe of a
fixed lock table (`ChunkLocks`), the writer pinning *before* taking it, and the unlink re-checks
`isReferenced` under it before deleting. A pin that lands before the re-check stops the unlink; one
that lands after belongs to a writer whose blob write must wait for the stripe, and so recreates
the file after the delete. The stripe lock is held across file I/O, but only ever contends with
blob I/O on the same stripe, never with the metadata lock's critical sections.

### 6.3 One critical section per mutation, no I/O inside it

Object metadata and reference counts must change together or a reader sees a chunk list pointing
at unpinned blobs. A single `ReentrantReadWriteLock` guards both keyspaces; the critical sections
are pure arithmetic. The store **returns** the hashes that reached zero rather than unlinking
them, which keeps blob I/O outside the lock and leaves the KV store a pure data structure.

With RocksDB that seam is now occupied: each mutation applies as one `WriteBatch` spanning both
column families. The lock is still needed and is not redundant with it — adjusting a reference
count is a read-modify-write, which a bare `WriteBatch` does not make atomic, so two threads could
both read 1 and both write 2. `TransactionDB` with `getForUpdate` would also solve that, but
in-process locking is sufficient *and* complete here because RocksDB is embedded and therefore
single-process by construction. The lock provides isolation; the batch provides atomic durable
application. Both, for different properties.

---

## 7. Technology choices

| Choice | Rationale |
|---|---|
| **Java 25 + Spring Boot 4.1.1** | 4.1.1 is current GA and documents compatibility through Java 26 |
| **Spring MVC on Tomcat** (not WebFlux) | The work is blocking file I/O. WebFlux would add Reactor and force bridging a blocking `ServletInputStream` into a `Flux<DataBuffer>` for no gain. Undertow is not Servlet 6.1 compatible |
| **`RestClient` over `JdkClientHttpRequestFactory`** | `JdkClientHttpRequest` is a *streaming* request. Pinned explicitly rather than left to classpath detection, and built by hand so no read timeout can be injected — a read timeout is a deadline for the *response*, which would silently cap upload duration |
| **SHA-256 for addressing** | Collision resistance is the integrity guarantee; hardware-accelerated on all target CPUs |
| **4 MiB chunks** (the maximum, with content-defined chunking) | Large enough that per-chunk overhead is negligible, small enough that one buffer per request thread is affordable |
| **Content-defined chunking for new stores, recorded per store** | An edit re-chunks only locally. Dedup only works between uploads chunked the same way, so the layout is written to `<root>/layout.properties` at creation and a start with a different one is refused rather than silently forfeiting dedup |
| **Filesystem blobs, two-level fan-out** | `blobs/ab/cd/<hex>` keeps directory sizes workable; a flat directory of 10⁵+ entries degrades lookup |
| **Embedded RocksDB for metadata** | An ordered LSM store with atomic multi-key batches and no server to operate. Ordered iteration is what makes prefix listing a range scan; `WriteBatch` is what makes a commit atomic across both keyspaces |
| **Versioned binary value format** | The on-disk format must outlive library upgrades, and halving hash storage matters when hashes dominate the payload |
| **Maven multi-module reactor** | Two independently runnable services plus a shared module, in one repo, with build-time dependency direction |

---

## 8. Scalability, reliability, and what is deliberately missing

### Current scaling envelope

- **data-service scales horizontally** — stateless, no coordination.
- **chunk-service must run as a single instance.** RocksDB is embedded and takes an exclusive lock
  on its directory, so this is now *enforced*: a second instance on the same storage root fails to
  start rather than serving a disjoint view. It remains the most important operational constraint.
- **Memory is flat in object size.** One 4 MiB buffer per in-flight upload thread, so worst-case
  upload buffers are `threads.max × chunk-size` — 128 MiB at the configured 32 threads. RocksDB's
  off-heap use does not change the picture: metadata for a 2 GiB object is 228 KB.

Measured with `scripts/memory.sh`: 2 GiB and then 1 GiB uploaded and downloaded byte-identically
with both JVMs capped at `-Xmx256m`, zero OOM events, and a **live heap of 13–15 MiB per process
afterwards**. A live heap that does not grow with object size is the actual proof that nothing in
the path buffers. Total memory is fixed JVM overhead, about 170–200 MiB committed per process,
idle or not. (An earlier "23 MiB resident" figure was macOS RSS excluding compressed pages, not a
real footprint.)

**Durability has a measured price, now paid once per object for metadata.** Pins are in memory
(§6.2), so ingest's metadata cost is the commit's single fsync: measured against the store, a
512-chunk ingest went from ~1.4 s of metadata writes to ~5 ms. Blobs are written only when new
or damaged, so duplicate chunks cost a `stat`: the all-zeros 2 GiB upload went from 5.3–10.7 s to
2.55 s, and re-uploading 1 GiB of existing content from 3.7–6.6 s to ~1.3 s.

### Known limits

| Limit | Consequence | Resolution |
|---|---|---|
| chunk-service single-instance | No storage-tier horizontal scale; enforced by RocksDB's directory lock | Networked metadata service, or key-space sharding |
| One full blob fsync per new chunk | Overlapped with receiving the upload, but still one drive flush per distinct new chunk | On macOS, a plain fsync per file plus one `F_FULLFSYNC` per upload measured at ~half the cost; needs native calls, so not done |
| Corruption is detected, not corrected | The scrub (daily) or a read finds it; a corrupt chunk then fails every read of the objects using it until its content is uploaded again, and a missing one can only be reported; the partial edge chunks of a range are not verified | Replication, so a corrupt copy can be replaced from a good one |
| Crash leftovers wait for the sweep | A crash between writing a blob and committing its object leaves the blob on disk until the next orphan sweep (hourly by default) | Run the sweep on demand; it is idempotent and safe under load |
| No parent-directory fsync | A crash right after a blob's atomic rename can lose the directory entry | Java exposes no portable primitive; needs a JNI or external call |
| Multipart ETag is not the object's digest | `"sha256:<hex>-N"` digests the parts' digests, so it cannot be checked with `sha256sum`; the same object uploaded with different part sizes gets a different ETag | Clients verify each part's ETag as they go; a whole-object digest would mean reading every byte back at completion |
| Abandoned uploads hold space | Parts are committed references, so the sweep never touches them; an abandoned upload's blobs stay until it has been idle for `expire-after` (7 days) | Abort explicitly, or lower `deepstorage.multipart.expire-after` |
| Part boundaries cut chunks | Each part is chunked on its own, so the same bytes uploaded whole and in parts dedup everywhere except the chunks at part boundaries | Inherent to chunking parts independently, as each arrives |
| S3 API is a subset | CopyObject (so rename/move), ListMultipartUploads, ACLs, tagging, versioning and presigned URLs answer `501` | The next S3 slices |
| One S3 bucket, one key pair | The bucket is the whole store; every S3 client shares one credential with full access | Buckets as key prefixes and per-key credentials, when there is more than one tenant |
| Objects from before the S3 API have no MD5 | Their S3 ETag is the SHA-256 form, which clients do not check against the bytes | Re-upload, if a client insists on MD5 ETags |
| S3 conditional GET has a narrow race | Preconditions are checked on a HEAD before the GET; a ranged GET is pinned to the checked version with `If-Range` and refused if it changed, but an unranged GET is not | Evaluate preconditions in chunk-service, against the version being read |
| Content-defined chunking costs upload speed | ~40% slower uploads of new content than fixed (more chunks, plus the scan) | Create the store with `chunking=fixed` for write-once content; stores from before layouts were recorded stay fixed |
| A store's layout is fixed at creation | Changing `chunking` or `chunk-size` is refused at startup | `allow-layout-change=true` switches deliberately; content stored before it does not dedup against uploads after |
| No auth | Anyone reachable can read and write | Gateway auth at data-service |
| Container path normalisation | Tomcat rejects `//` and `%2F`, resolves `.`/`..`, so `PUT /objects/a/../b` stores key `b` | Documented; send canonical keys |

### Roadmap

1. ~~**Persistence**~~ — **done.** `RocksDbMetadataStore` behind the existing interface, each
   mutation one `WriteBatch` across both column families. Removed the restart limit; the
   single-instance limit remains, because an embedded store cannot be shared between processes.
2. ~~**Batch ingest retains**~~ — **done.** Pins live in memory beside the durable committed
   counts, under the same lock; `commit` converts them in the batch that installs the object. One
   metadata fsync per object instead of per chunk.
   Since then, the unlink race is fixed (§6.4) and intact blobs are no longer rewritten.
   [CHANGELOG.md](../CHANGELOG.md) tracks what each commit delivered and the order.
3. ~~**Orphan sweep**~~ — **done.** `OrphanSweeper` walks `blobs/` and reclaims every blob that
   is neither committed nor pinned, through the same stripe and re-check every unlink uses, plus
   stale staging files. Scheduled and on demand; refuses to run against the in-memory engine or
   against empty metadata with blobs on disk.
4. ~~**Range reads**~~ — **done.** Offsets are located by the lengths of the blobs before the
   range, not by `offset / chunkSize`, so this keeps working when content-defined chunking makes
   chunks variable. The last 1 MiB of a 1 GiB object returns in ~5 ms against ~1 s for the whole.
5. ~~**Content-defined chunking**~~ — **done, the default for new stores.** FastCDC with
   normalized chunking. A 1-byte insert into a 256 MiB object stores 1 new blob instead of 65, for
   ~40% slower uploads of new content. Each store records its layout at creation and refuses a
   different one at startup, so existing stores stay fixed and nothing switches by accident.
6. ~~**Multipart upload**~~ — **done.** Parts go through the same write path as whole objects and
   hold committed references, so an upload survives a restart and the sweep. Completion is one
   atomic metadata write that moves the parts' references to the object; the ETag digests the
   parts' digests. Idle uploads expire after 7 days.
7. **Shared metadata tier** — the real fix for single-instance: a networked metadata service or
   key-space sharding, which is also the precondition for replication.
8. **Replication and erasure coding** — real durability, once placement is no longer one disk.
9. **S3-compatible surface** — **two slices done:** one bucket, SigV4, listing with folders,
   object CRUD, DeleteObjects, ranges and conditionals, MD5 ETags, verified streaming uploads,
   multipart upload (reusing item 6). Still to come: CopyObject, more than one bucket, user
   metadata, presigned URLs.

---

## 9. Verification summary

| Layer | Coverage |
|---|---|
| Unit (373 in chunk-service, 28 in common, 45 in data-service's S3 package) | Chunker boundary determinism incl. an adversarial 1-byte-per-`read` stream; blob store atomicity and idempotence; the metadata **contract suite run against both store implementations**, incl. the overwrite case and a 16-thread invariant check; codec round-trip and version/corruption handling; RocksDB restart recovery, pins not persisted, and only `commit` writing; the unlink race forced deterministically from both sides; intact blobs not rewritten, truncated ones repaired; the orphan sweep's reclaim, keep and refuse decisions; RFC 9110 range parsing and every range ending on a chunk boundary; corrupt and truncated chunks failing the read, quarantined, and repaired by re-upload; the scrub's missing, corrupt, paging and throttling behaviour; the pipelined blob writes (commit waits for durability, failure and abort unwind cleanly, bounded in flight); FastCDC frozen boundaries, edit locality against fixed chunking, bounds, read-granularity independence, and ranges at every variable chunk boundary; the store layout's resolution: new, unrecorded-with-data, adopted, refused, deliberately changed, and an unreadable record; multipart uploads: parts holding committed references, replacement, completion moving references atomically and discarding unlisted parts, a failed or forged assembly changing nothing, conditional abort, a 16-thread invariant over objects **and stored parts**, uploads surviving a restart, the composite ETag, stale-ETag and out-of-order refusals, a part racing an abort unwinding to nothing, ranges across part boundaries, idle expiry sparing uploads that made progress, the sweep keeping part blobs; delimiter listing on both engines (folders counted once, pages resuming past a folder), MD5 recorded, declared digests refused before commit with the old version intact; SigV4 against **AWS's published examples** (GET, PUT with `$`, a bare subresource, an unordered query, and the signed-chunk streaming upload), tampering, clock skew, SigV2/presigned/anonymous refusals; signed, signed-trailer and unsigned-trailer `aws-chunked` bodies, every failure raised before end of stream; CRC32/CRC32C/CRC64-NVME/SHA check values; the gateway's routing, error translation, conditionals (a resumed range pinned to the checked version), and a DTD-bearing DeleteObjects refused |
| Slice and client (38) | Routing, key normalisation, HEAD not fetching a body, listing vs catch-all precedence, error forwarding; `Range`/`If-Range` forwarded and `206`/`416` relayed; a committed response aborted rather than given a problem body; the multipart routes, **a part `PUT` without `partNumber` refused rather than overwriting the object**, upload ids kept inside their path segment, and JSON from a build without `parts` still reading; **keys encoded in full, so a `+` is not stored as a space** |
| Integration (22) | Real HTTP against a running chunk-service: framing independence, dedup, empty objects, overwrite, listing, problem+json, the sweep endpoint, every kind of range answer, a corrupt chunk aborting the download, the scrub endpoint; a full multipart cycle under content-defined chunking with `If-Range` on the multipart ETag, and its `404`/`400` problem documents; the S3 gateway's storage contract (MD5 header, `If-Range` on the MD5 ETag, declared digests refused, delimiter listing); folder-marker keys |
| End-to-end (89 checks) | `scripts/e2e.sh` against both services: round trip, dedup, reclamation, container URI handling, ranges across a chunk boundary, a flipped byte failing the download through both hops and repaired by re-upload; a scrub finding a corrupt and a missing blob nobody had read; a multipart upload out of order, its composite ETag computed independently, a range across a part boundary, a stale ETag refused, and an abort reclaiming its blobs; folder markers and `+` in keys |
| S3 (69 checks) | `scripts/s3.sh` with boto3, the AWS SDK: buckets, objects with awkward keys, ranges and conditionals, the native and S3 APIs sharing objects, every payload mode (hex, unsigned, botocore-signed unsigned trailer, signed chunks), multipart uploads with the SDK's defaults and by hand, **a bad CRC, Content-MD5 or trailer, and a flipped byte in a signed chunk, each refused with nothing stored**, paging both list versions with and without folders, the `501`s, and DeleteObjects |
| Durability (35 checks) | `scripts/durability.sh`: restarts chunk-service and asserts objects, ETags **and reference counts** survive, **a multipart upload started before the restart is kept by a sweep after it and completes**, and that an unset `chunking` adopts the recorded layout; a different layout is refused; **`kill -9` mid-upload, restart, and the sweep reclaims exactly the stranded blobs**; a second instance refuses the same root |
| Memory (5 checks) | `scripts/memory.sh`: 2 GiB and 1 GiB round trips under 256 MiB heaps, byte-identical, no OOM, live heap under 64 MiB per process afterwards (measured 13–15 MiB) |

**506 automated tests plus 198 script checks, all passing.** See [LLD](LLD.md) §11 for the
test-by-test breakdown.

The contract suite is the strongest evidence that adding persistence changed nothing observable:
all 62 behaviours are asserted of the in-memory and RocksDB stores alike.
