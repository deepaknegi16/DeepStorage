# DeepStorage — Low Level Design

**Status:** Milestone 1 implemented and verified; persistence, verified reads, range reads, scrub, content-defined chunking and multipart upload added since · **Version:** 0.1.0-SNAPSHOT · **Last updated:** 2026-12-26

Companion to the [HLD](HLD.md), which covers context and rationale. This document covers
mechanics: types, contracts, algorithms, concurrency, failure handling, and the test that pins
each behaviour.

---

## 1. Module and package layout

```
DeepStorage/
├── pom.xml                       parent: spring-boot-starter-parent:4.1.1, java.version 25
├── mvnw, .mvn/wrapper/           Maven wrapper, only-script (no jar committed)
├── common/                       plain jar, no Spring
│   └── com.deepstorage.common.api
│       ├── ObjectMetadata        internal DTO + KV value (carries chunkHashes)
│       ├── ObjectSummary         public projection (no chunkHashes)
│       ├── ListObjectsResponse   prefix, objects, truncated
│       ├── MultipartUpload, UploadedPart, ListPartsResponse,
│       │   CompleteMultipartUploadRequest   the multipart wire DTOs
│       ├── ObjectKeys            normalise / validate; pure
│       └── InternalHeaders       header name constants for the internal hop
├── chunk-service/                Spring Boot app, :8081
│   └── com.deepstorage.chunk
│       ├── config/               StorageProperties, StoreLayout, MetadataProperties,
│       │                         MultipartProperties, StorageConfig
│       ├── chunk/                ChunkSink, Chunker, FixedSizeChunker, ContentDefinedChunker
│       ├── blob/                 BlobStore, FileSystemBlobStore
│       ├── metadata/             MetadataStore, InMemoryMetadataStore,
│       │                         RocksDbMetadataStore, MetadataCodec,
│       │                         PartMetadata, UploadNotFoundException
│       ├── service/              ObjectStorageService, ObjectReadHandle,
│       │                         MultipartUploadService, InvalidPartException
│       └── web/                  InternalObjectController, InternalUploadController,
│                                 ApiExceptionHandler, ObjectNotFoundException
├── data-service/                 Spring Boot app, :8080 (and :9000 for S3)
│   └── com.deepstorage.data
│       ├── config/               DeepStorageProperties, ChunkServiceClientConfig
│       ├── client/               ChunkServiceClient, UpstreamProblemException
│       ├── web/                  ObjectController, ApiExceptionHandler
│       └── s3/                   S3ServerConfig, S3Properties, S3Gateway, SigV4,
│                                 AwsChunkedInputStream, ChecksumVerifyingInputStream,
│                                 Checksums, S3Xml, S3Exception, S3StreamException
└── scripts/
    ├── e2e.sh                    89 checks against two running services
    ├── s3.sh, s3_check.py        76 checks of the S3 API with boto3
    ├── durability.sh             35 checks; restarts and kills chunk-service itself
    └── memory.sh                 5 checks; live heap after 3 GiB through 256 MiB heaps
```

`common` declares no `spring-boot-maven-plugin`; the parent holds it only in
`<pluginManagement>`, so `common` stays a plain jar while each service opts in and produces a
boot jar.

RocksDB (`org.rocksdb:rocksdbjni`) is not managed by `spring-boot-dependencies`, so its version is
pinned in `chunk-service/pom.xml`. The jar carries a native library per platform, `osx-arm64`
included, so there is nothing to install.

**Boot 4 starter names matter.** `spring-boot-starter-webmvc` (not the deprecated
`-web`), and data-service additionally needs **`spring-boot-starter-restclient`** — `RestClient`
is *not* in `starter-webmvc` since Boot 4 split the starters per module.

---

## 2. Core interfaces

### 2.1 `Chunker` / `ChunkSink`

```java
@FunctionalInterface
public interface ChunkSink {
    /** buf is REUSED; invalid once this returns. Do not retain a reference. */
    void accept(byte[] buf, int off, int len) throws IOException;
}

public interface Chunker {
    /** Reads in to EOF, invoking sink once per chunk in order. Returns total bytes. */
    long chunk(InputStream in, ChunkSink sink) throws IOException;
}
```

**Push-based, deliberately.** A pull-based API returning `byte[]` or `Iterator<byte[]>` would
force one allocation per chunk; at 4 MiB that is the difference between a flat allocation
profile and one proportional to object size. The buffer-reuse contract is therefore load-bearing
and is stated in the type's Javadoc: the sink must finish with the bytes before returning — no
storing the reference, no wrapping it in a longer-lived stream, no handing it to another thread
or a parallel stream.

`FixedSizeChunkerTest.reusesOneBuffer` asserts the chunker hands out the *same array instance*
every time, so a future change to per-chunk allocation is caught rather than silently accepted.

### 2.2 `BlobStore`

```java
public interface BlobStore {
    boolean put(String hash, byte[] buf, int off, int len) throws IOException;  // false = already intact
    boolean exists(String hash);
    InputStream openRead(String hash) throws IOException;                    // NoSuchFileException if absent
    boolean deleteIfExists(String hash) throws IOException;
}
```

### 2.3 `MetadataStore`

```java
public interface MetadataStore {
    record ListPage(List<ObjectSummary> objects, boolean truncated) {}
    record DeleteResult(ObjectMetadata removed, List<String> orphans) {}

    Optional<ObjectMetadata> get(String key);            // no pin — for HEAD
    Optional<ObjectMetadata> getAndRetain(String key);   // pins the chunk list, atomically
    ListPage list(String prefix, String startAfter, String delimiter, int limit);   // §6, Listing

    void retain(String hash);                            // pin++ (ingest, per chunk discovered)
    List<String> release(List<String> hashes);           // pin-- per occurrence → orphans
    List<String> commit(ObjectMetadata metadata);        // pins → committed; release PREVIOUS → orphans
    List<String> commit(ObjectMetadata metadata, Consumer<Optional<ObjectMetadata>> check);   // check runs under the lock
    Optional<DeleteResult> delete(String key);

    // multipart (§8.7)
    void createUpload(MultipartUpload upload);
    Optional<MultipartUpload> getUpload(String uploadId);
    List<MultipartUpload> uploadsAfter(String afterUploadId, int limit);
    Optional<List<PartMetadata>> parts(String uploadId);
    List<String> commitPart(PartMetadata part);          // pins → committed, held by the part; replaced part → orphans
    CompleteResult completeUpload(String uploadId,       // assemble runs under the lock; one atomic write
            Function<List<PartMetadata>, ObjectMetadata> assemble);
    Optional<List<String>> abortUpload(String uploadId, Predicate<MultipartUpload> onlyIf);
}
```

Design points:

**Two halves to every count.** `rc[h] = committed[h] + pins[h]`. Committed references are the
durable half; pins, held by uploads not yet committed and downloads still streaming, live only in
memory (a `PinTable`) because no request outlives the process. `retain`, `getAndRetain` and
`release` touch pins only, so they do no I/O; `release` cannot drop a committed reference, and
`commit` refuses, changing nothing, unless the caller holds one pin per occurrence it installs.

**Metadata and refcounts behind one interface.** They must change atomically — otherwise a
reader can see a chunk list pointing at blobs nobody has pinned, or counts for an object that
does not exist. One interface makes that expressible, and lets a RocksDB implementation satisfy
it with a single `WriteBatch`.

**Mutators return orphans instead of deleting blobs.** Keeps the store a pure, trivially-tested
data structure with no knowledge of the blob store, and keeps file I/O out of the lock.

**`getAndRetain` is one operation for a reason.** A `get` followed by a separate `retain` leaves
a window where a concurrent delete drops the last reference and the blobs are unlinked before
the reader pins them.

---

## 3. `FixedSizeChunker`

```java
@Override
public long chunk(InputStream in, ChunkSink sink) throws IOException {
    byte[] buf = new byte[chunkSize];
    long total = 0;
    while (true) {
        int n = in.readNBytes(buf, 0, chunkSize);   // NOT read()
        if (n == 0) return total;                   // EOF; 0-byte object → zero chunks
        sink.accept(buf, 0, n);
        total += n;
        if (n < chunkSize) return total;            // short read ⇒ EOF
    }
}
```

`readNBytes(byte[],int,int)` is specified to block until the requested count is read, EOF, or an
exception — so a short return unambiguously means EOF. With `read()`, boundaries would follow
network packetisation and dedup would silently fail (HLD §6.1).

An empty stream emits **zero chunks**, not one zero-length chunk. A zero-length chunk would
create a blob for the empty string plus a refcount entry that nothing ever releases.

**Tests:** sizes `{0, 1, C-1, C, C+1, 2C, 3C+7}`; a `DribblingInputStream` returning 1 byte per
call producing identical hashes; granularities `{1, 7, 511, 1023, 1025, 4096}`; a
`StallingInputStream` returning 0 mid-stream; reassembly equality; buffer-instance reuse; sink
`IOException` propagation.

### 3.1 `ContentDefinedChunker` — FastCDC

The default for a new store (§3.2), or `deepstorage.storage.chunking=content-defined`. Bounds derive from `chunk-size`,
taken as the **maximum**: min = max/8, avg = max/2, so at 4 MiB that is 512 KiB / 2 MiB / 4 MiB.
That keeps the one per-upload buffer at `chunk-size`, so upload memory is unchanged. `chunk-size`
must be a power of two, since the average sets the mask width.

```java
int cutPoint(byte[] buf, int n) {               // n == max unless the stream ended
    if (n <= min) return n;
    long h = 0; int i = min;                     // the first min bytes are never hashed
    for (; i < min(n, avg); i++) { h = (h << 1) + GEAR[buf[i]]; if ((h & maskS) == 0) return i + 1; }
    for (; i < min(n, max); i++) { h = (h << 1) + GEAR[buf[i]]; if ((h & maskL) == 0) return i + 1; }
    return min(n, max);
}
```

- **Gear hash.** One shift and one add per byte; after 64 steps a byte has shifted out, so `h`
  depends on the last 64 bytes only. `GEAR` is 256 SplitMix64 values from a fixed seed.
- **Normalized chunking, level 2.** `maskS` has two more high bits than `log2(avg)` before the
  average, and `maskL` two fewer after it. This pulls sizes towards `avg`. Measured mean on random
  data is 1.14–1.15× avg, so ~2.3 MiB at the defaults. Cuts forced at `max` are rare on random
  data (none in 64 MiB).
- **Deterministic.** The buffer is topped up to `max` with `readNBytes` before each decision, and
  the unconsumed tail slid to the front, so boundaries depend only on bytes.
- **Frozen.** The table, masks and bounds decide every boundary. Changing them corrupts nothing,
  since objects record their chunk lists, but new uploads would stop deduplicating against
  everything stored. `goldenBoundaries` asserts exact chunk lengths for a fixed input.
- **Repetitive content** never matches a mask, so zeros are cut at `max` into identical chunks
  and still collapse to one blob.

Measured end to end, both services, `-Xmx256m`:

| 256 MiB object, then a copy with 1 byte inserted at offset 1000 | `fixed` | `content-defined` |
|---|---|---|
| Blobs for the original | 64 | 113 |
| **Blobs the edited copy added** | **65** (all new) | **1** |
| Upload of 256 MiB of new content, through both services | 0.42 s | 0.59–0.62 s |
| Download of 1 GiB | same | same |

Where the gap comes from, measured with the blob fsync removed entirely as a ceiling: without
fsync CDC is still ~0.15 s slower per 256 MiB, which is the chunker's scan (256 MiB at ~1.6 GiB/s).
The rest was the ~1.8× extra fsyncs, which pipelining (§8.1) now overlaps with the upload. Before
pipelining, CDC uploads took 1.00–1.05 s against 0.68–0.75 s for fixed. `fixed` stays the
default because switching an existing store forfeits dedup against what is stored, not because
of speed.

Range reads needed no change (§9.5): they locate offsets by blob length, and
`rangesAtEveryVariableBoundary` checks every range ending on, before or after a variable boundary.

**Tests:** `ContentDefinedChunkerTest` (17): frozen boundaries; a 1-byte insert sharing >95% of
chunks where fixed chunking shares <5%; a deletion; bounds; the mean; independence from read
granularity `{1, 7, 511, 4096, 100000}`; reassembly; empty and short streams; zeros; production
bounds; invalid bounds; buffer reuse. Plus service-level round trip, every-boundary ranges, and an
edited copy adding ≤3 blobs.

### 3.2 `StoreLayout` — which chunker a store uses

Dedup only happens between uploads chunked the same way. A changed `chunking` or `chunk-size`
breaks nothing visible — every object's chunk list is stored with it, so old objects read fine —
but from then on new uploads share no chunks with old content, and the store just grows faster.
So the layout is recorded once, in `<root>/layout.properties`, and checked on every start:

```properties
chunking=content-defined
chunk-size=4194304
```

`StorageProperties.chunking` and `chunkSize` are nullable, meaning *unset*, and the yaml no
longer sets them. `StoreLayout.resolve(root, chunking, chunkSize, allowChange, hasData)`:

| Record | Setting | Result |
|---|---|---|
| present | unset | the recorded value |
| present | equal | the recorded value |
| present | different | `IllegalStateException` naming both layouts, record untouched; with `allow-layout-change=true`, a WARN and the new value is recorded |
| absent, store empty | unset | `content-defined`, 4 MiB — a new store |
| absent, store has data | unset | `fixed`, 4 MiB — a store from before layouts, whose only possible default was fixed |
| absent | set | the setting |

A missing record with data present is told apart from a new store by `hasData`: any object in
metadata, or any blob in `blobs/` (blobs alone, so an in-memory-engine store is classified too).
It is only asked when no record exists. The bean is built after both stores are open, and the
`Chunker` bean is built from it, not from `StorageProperties`.

The record is written like a blob: staged as `layout.properties.tmp`, fsynced, and renamed into
place, so a crash leaves the old record or the new one. An unreadable record — an unknown
strategy, a missing key — is refused, never overwritten, since overwriting it is what the record
exists to prevent. Under RocksDB a second process cannot get this far (the directory lock fails
first), so two starts never race on the record.

**Tests:** new store defaults and recording; explicit settings on a new store; an unrecorded store
with data staying fixed, or taking an explicit chunking; adopting a recorded chunk size; refusing a
different chunking or chunk size with the record unchanged; a deliberate change re-recorded; an
unreadable record refused and left as found; no staging file left. `durability.sh` checks the same
across real restarts.

---

## 4. `FileSystemBlobStore`

Layout under `deepstorage.storage.root`:

```
<root>/blobs/ab/cd/abcd…<64 hex>     one file per chunk
<root>/tmp/<hash>.<uuid>.tmp         write staging
<root>/quarantine/<hash>.<millis>    blobs whose content failed verification on read (§8.3)
```

`put` is three steps, exposed separately so ingest can run the slow one on another thread (§8.1):

1. **`stage`**: `FileChannel.open(tmp, CREATE_NEW, WRITE)` and write the slice. A page-cache
   copy; afterwards the caller may reuse its buffer.
2. **`sync`**: `force(true)` on the staging file. On macOS JDK 25 issues a full drive-cache flush
   for this, measured at ~5 ms per 4 MiB against ~1.8 ms for a plain `fsync()`, which would not
   survive power loss. This is the expensive, durable step.
3. **`publish`**: `Files.createDirectories(target.getParent())`, then
   `Files.move(tmp, target, REPLACE_EXISTING, ATOMIC_MOVE)`.

`discard` removes a staging file that will not be published, and is a no-op once published.

Why each detail:

- **Staging under the same root**, not the system temp directory: `ATOMIC_MOVE` only works within
  one filesystem, and `/tmp` is frequently a different one.
- **Atomic rename** means a reader never observes a partially-written blob, so a hash always
  addresses content that matches it.
- **`REPLACE_EXISTING`** makes a concurrent write of the same hash harmless — both writers
  produced byte-identical content, so whichever rename lands last is still correct.
- **Skip an intact blob, rewrite a damaged one.** `put` first `stat`s the target; if it exists
  with exactly `len` bytes it returns `false` without writing. Content addressing makes the length
  check sufficient against everything except on-disk damage, and the damage the write path can
  cheaply catch is truncation — a wrong length is logged at WARN and rewritten. Bit rot needs a
  content check, which is on the read path (§8.3): a corrupt blob found there is quarantined,
  which makes it absent, and the next `put` then writes it. This reverses the original "always write" choice:
  that choice cost a full fsync per duplicate chunk, which became the dominant upload cost once
  metadata dropped to one fsync per object.
- **The skip relies on the caller.** Between the `stat` and the upload's commit, nothing may unlink
  the blob. `ObjectStorageService` guarantees it by calling `put` under the hash's `ChunkLocks`
  stripe after pinning (§8.4); the precondition is written on the interface.
- **Hash validation** (64 lowercase hex chars) before `resolve`. Hashes are generated
  internally so this cannot fire today; it exists so a future caller forwarding an external hash
  cannot turn `resolve` into a path-traversal primitive.

**Known durability gap:** the blob file is fsynced, but Java has no portable parent-directory
fsync, so a crash immediately after the rename can lose the directory entry while metadata still
references the hash. Acceptable while metadata is itself in memory; the two should be fixed
together.

---

## 5. `InMemoryMetadataStore`

```java
private final NavigableMap<String, ObjectMetadata> objects = new TreeMap<>();
private final Map<String, Integer> chunkRefs = new TreeMap<>();   // committed only; every value ≥ 1
private final PinTable pins = new PinTable();                      // in-flight; every value ≥ 1
private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
```

**`TreeMap`, not `HashMap`** — prefix listings become an ordered range scan (`tailMap(prefix)`,
breaking at the first non-match), so cost is proportional to matches rather than to store size,
and results come out sorted. That is also the shape a RocksDB iterator gives, so the listing
semantics survive the swap.

The in-memory store splits committed references from pins exactly as the RocksDB store does,
though nothing here is durable: the split is observable through the interface, and the contract
suite asserts it of both.

**One `ReentrantReadWriteLock` guards all three.** A `ConcurrentHashMap` per map would not be
enough: every mutation touches both. Write lock: `retain`, `release`, `commit`, `delete`,
`getAndRetain`. Read lock: `get`, `list`, and the test-visible accessors.

### `releaseLocked` — the reclamation rule

```java
for (String hash : hashes) {                    // committed references
    Integer current = chunkRefs.get(hash);
    if (current == null) throw new IllegalStateException("store is inconsistent: " + hash);
    if (current == 1) { chunkRefs.remove(hash); if (pins.count(hash) == 0) orphaned.add(hash); }
    else              { chunkRefs.put(hash, current - 1); }
}
// release(): pins.unpinAll(hashes), then report those whose committed count is also zero
```

Iterating the list means a hash appearing twice is released twice — occurrence symmetry (HLD
§8.2). A hash is an orphan only when **both** halves reach zero, which is what lets an in-flight
pin protect a blob through the delete of its last committed object. `PinTable.unpinAll`
validates the whole list before changing anything, and an unpin without a matching pin **throws**
rather than drifting: a store that quietly loses count would report live blobs as reclaimable.
Call sites that unwind a failed upload guard the throw so it cannot mask an original error (§8.2
below).

### `commit`

```java
pins.unpinAll(metadata.chunkHashes());                   // throws, changing nothing, if not held
metadata.chunkHashes().forEach(h -> chunkRefs.merge(h, 1, Integer::sum));
ObjectMetadata previous = objects.put(metadata.key(), metadata);
return previous == null ? List.of() : releaseLocked(previous.chunkHashes());
```

It deliberately does **not** release the new object's chunks — the pins taken during ingest are
*converted* into its committed references, and that happens before the old version is released.

### Refcount state, worked

`[A,B,C]` overwritten with `[A,B,D]`:

Each cell is `committed + pins`:

| Step | rc[A] | rc[B] | rc[C] | rc[D] | Orphans |
|---|---|---|---|---|---|
| committed `[A,B,C]` | 1+0 | 1+0 | 1+0 | – | |
| ingest retains A, B, D | 1+1 | 1+1 | 1+0 | 0+1 | |
| blobs written | 1+1 | 1+1 | 1+0 | 0+1 | |
| `commit` converts pins | 2+0 | 2+0 | 1+0 | 1+0 | |
| `commit` releases `[A,B,C]` | **1+0** | **1+0** | **0+0** | 1+0 | `[C]` |

The last two rows are one critical section and, in RocksDB, one `WriteBatch`.

A and B go 1→2→1 and never touch zero. Under the naive "release old first" ordering they would
hit zero and blobs A and B would be unlinked while the new object referenced them.

**Tests:** `overwriteKeepsSharedChunks` is the named guard for that row. Plus repeated-hash
release, unbalanced-release throwing, cross-object sharing, empty-object commit, listing
semantics, and `invariantHoldsUnderConcurrentMutation` — 16 threads × 400 mixed ops over a
5-hash pool, then asserting `rc[h]` equals surviving chunk-list occurrences for every `h`.

---

## 6. `RocksDbMetadataStore`

The default implementation. Four column families mirror the interface's keyspaces:

| Column family | Key | Value |
|---|---|---|
| `objects` | UTF-8 object key | `MetadataCodec` object record |
| `chunk_refs` | raw 32-byte chunk hash | big-endian `i64` count of **committed** occurrences, objects and parts alike |
| `uploads` | raw 16-byte upload id | `MetadataCodec` upload record |
| `parts` | raw 16-byte upload id + big-endian `i32` part number | `MetadataCodec` part record |

Fixed-width part keys make an upload's parts one contiguous range in part-number order, read with
a prefix seek and an upper bound. Column families are created when missing, so a store from before
multipart uploads opens unchanged.

Pins are not stored here: they live in the same in-memory `PinTable` the in-memory store uses,
under the same lock, and the orphan decision reads both. `retain`, `getAndRetain` and `release`
therefore perform no RocksDB write at all, and `commit` folds the upload's pins into its batch.
A failed write restores the pins it removed, so the caller can still unwind. A restart begins with
no pins — correct, since no request survives it — so a crash mid-upload leaves blob files but no
stray reference count.

RocksDB requires the `default` column family to be opened even though nothing uses it.

### Why a lock *and* a `WriteBatch`

They provide different properties and neither replaces the other.

`WriteBatch` makes a mutation apply atomically across both column families, so a reader never sees
an object installed without its reference counts. What it does not do is make a read-modify-write
atomic: adjusting a count means reading it, adding, and writing back, so two threads could both
read 1 and both write 2. The `ReentrantReadWriteLock` closes that.

`TransactionDB` with `getForUpdate` would also close it, and was rejected: RocksDB is embedded and
therefore single-process by construction, so in-process locking is not merely sufficient but
complete, and adding a transaction layer would mean two concurrency-control mechanisms to reason
about instead of one. The lock also already exists for the in-memory implementation, so the two
stores share one concurrency model.

So: **the lock provides isolation, the batch provides atomic durable application.**

### Durability

`WriteOptions.setSync(true)` by default, so a metadata write is fsynced before it is acknowledged.
Combined with the blob's own `FileChannel.force(true)` before its rename, the whole write path is
durable before a `201` is sent — a response can never outlive the data it reports.

Because pins are in memory, ingest performs **one metadata fsync per object** — the commit's —
however many chunks it has, and a download performs none. Measured against the store directly
with sync on (512 retains of one hash plus a commit, the 2 GiB all-zeros shape): **~1.4 s before,
~5 ms after**, i.e. 513 fsyncs at ~2.7 ms each reduced to one. `onlyCommitWrites` pins this by
asserting RocksDB's sequence number does not move across retains, `getAndRetain` or `release`.

The rejected alternative was keeping durable retains with `sync-writes=false` and relying on the
WAL being a sequential log, so the commit's fsync would also persist the preceding retains. It
depends on WAL-rotation behaviour not verified here, and would still persist pins that a crash
then strands forever.

Blob writes are skipped for chunks already stored intact (§4), so a duplicate chunk costs no fsync
of either kind. Uploading new content still pays one blob fsync per distinct new chunk, but
overlapped with receiving the upload (§8.1).

### Listing

`RocksIterator` seeded with `seek(prefix)`, stopping at the first key that does not match, with an
`iterateUpperBound` so RocksDB ends the scan itself rather than the loop reading past the range.
The bound is the prefix with its last non-`0xFF` byte incremented; an empty or all-`0xFF` prefix
has no successor, so the scan runs to the end of the column family.

**Delimiters and `startAfter`** (both stores, asserted by the contract suite). The scan starts at
the prefix, or just after `startAfter` when that sorts at or after the prefix. With a delimiter,
a key containing it after the prefix becomes a common prefix: the key up to and including the
first such delimiter. The scan then **seeks past every key under that folder** (the folder with
its last byte, or for `TreeMap` its last char, incremented), so a folder of a million objects
costs one seek. Objects and folders count together against the limit; `nextStartAfter` is the
last entry returned, and a `startAfter` that a folder is a prefix of skips that whole folder, so a
page that ends on a folder resumes after it rather than returning it again. This is S3's
ListObjects model; the S3 gateway's continuation token is just `nextStartAfter`, base64url-encoded.

Keys are UTF-8 and RocksDB's default comparator is bytewise, which for UTF-8 is exactly code-point
order. That matches `TreeMap`'s ordering for every key in the Basic Multilingual Plane; the two
differ only for supplementary characters, where Java's `String.compareTo` compares UTF-16
surrogate pairs rather than code points.

### Lifecycle

`close()` releases the column family handles, then the database, then the options objects — in that
order, because the JNI layer must not free memory the native side still references. The bean
declares `destroyMethod = "close"` so Spring closes it on shutdown; leaking it would leave the
exclusive directory lock held and stop the next start.

Opening a directory another instance already holds fails with a message naming that cause, which
is what turns the single-instance constraint from documentation into an enforced invariant.

---

## 7. `MetadataCodec`

The durable value format. Object record:

```
u8    version                  (currently 1)
utf   key                      (length-prefixed modified UTF-8)
i64   size
utf   contentType
i64   createdAt epoch seconds
i32   createdAt nanos-of-second
i32   chunk count
32B   chunk hash, raw          x chunk count, in order
32B   etag, raw
```

**Version 2** appends an `i32` part count, for objects assembled from a multipart upload. It is
written only for those: every other object is still version 1, byte for byte, so a store that
never completes a multipart upload stays readable by older builds. A version 2 record with a part
count below 1 is refused as corrupt.

Upload record (keyed by upload id): `u8` version 1, `utf` key, `utf` contentType, `i64`+`i32`
createdAt, `i64`+`i32` updatedAt. Part record (keyed by upload id and number): `u8` version 1 or 2,
`i64` size, `i64`+`i32` createdAt, `i32` chunk count, 32 B per chunk hash, 32 B etag, and
in version 2 a 16 B MD5. Every part this build stores is version 2; version 1 still reads. Each has its
own version byte and refuses one it does not know.

**Version 3** appends, after the part count (which may then be 0), a `u8` MD5 flag and the 16-byte
MD5. The S3 API reports it as the ETag. Each record is written in the oldest version that can hold
it, but every object ingested by this build has an MD5, so a store written by it needs this build
or later to read.

The etag trails the chunk list so decoding is a single forward pass with no seeking. Reference
counts are a big-endian `i64` — eight bytes because a count is the number of chunk *occurrences*,
which for a large, highly duplicated store can exceed an int; big-endian so bytewise order matches
numeric order, which costs nothing and keeps values readable in a hex dump.

**Why not JSON.** These bytes must still decode after a library upgrade years from now. A JSON
mapper would tie the format to its own conventions — how it renders an `Instant`, how it treats
unknown or reordered fields, what changes next major version. An explicit codec makes the format
ours, and the leading version byte makes a change deliberate and detectable: an unknown version is
refused rather than misread, because a partial decode would surface later as a chunk list pointing
at blobs that do not exist.

It is also half the size. Chunk hashes dominate the payload at one per 4 MiB of object, and 32 raw
bytes beat 64 hex characters: a 1 TiB object needs ~8 MiB of hashes here versus ~17 MiB as hex.

---

## 8. `ObjectStorageService`

### 8.1 Ingest

```java
MessageDigest objectDigest = newSha256();
MessageDigest chunkDigest  = newSha256();   // LOCALS, never fields
List<String> retained = new ArrayList<>();
boolean committed = false;
try {
    long size = chunker.chunk(in, (buf, off, len) -> {
        objectDigest.update(buf, off, len);
        chunkDigest.update(buf, off, len);
        String hash = hex.formatHex(chunkDigest.digest());   // digest() resets
        metadata.retain(hash);        // pin BEFORE the blob exists
        retained.add(hash);
        writes.write(hash, buf, off, len);   // see "Pipelined blob writes" below
    });
    writes.awaitAll();                       // every blob durable and in place
    ObjectMetadata stored = new ObjectMetadata(key, size,
            hex.formatHex(objectDigest.digest()), contentType, Instant.now(clock), retained);
    unlinkOrphans(metadata.commit(stored));
    committed = true;
    return stored;
} finally {
    if (!committed) { writes.awaitQuietly(); unwind(key, retained); }
}
```

The code above has since become `storeThenCommit`, shared with multipart parts (§8.7), and it
keeps a third digest, the object's MD5, beside the two SHA-256s. `ingest` may also be given the
SHA-256 and MD5 the client declared (`X-DeepStorage-Expected-SHA256` / `-MD5` on the internal PUT,
which is how the S3 gateway enforces `x-amz-content-sha256` and `Content-MD5`). The committer
compares them once every blob is durable and **before** `commit`; a mismatch throws
`DigestMismatchException` (`400`, with `algorithm`), the upload unwinds like any other failure, and
the previous version of the key is untouched.

**Pipelined blob writes (`BlobWrites`).** For each chunk, on the upload thread:

1. Skip it if this upload has already handled the hash, so a run of identical chunks is written
   once.
2. Under the hash's stripe, `holds(hash, len)`? If it is already stored intact, done; the pin
   keeps it from being unlinked from now on.
3. Take one of `MAX_SYNCS_IN_FLIGHT` (4) slots, waiting if all are taken, then `stage` the blob.
   The chunker may now reuse its buffer.
4. On a virtual thread: `sync` outside any lock, then `publish` under the stripe, then release the
   slot.

`awaitAll` before the commit makes the guarantee unchanged: no `201`, and no committed metadata,
until every new blob is fsynced and renamed into place. A failure in any background step fails
the upload, after the others have finished. On any failure the unwind first waits for in-flight
blobs, so no rename can land after it has decided a hash is reclaimable. Memory is unchanged: an
in-flight blob holds a staging file, not a buffer. The stripe is now held only for the existence
check and the rename, never across an fsync.

Measured, 256 MiB of new content straight to chunk-service, with the fsync-free build as a
ceiling:

| | before | pipelined | ceiling (no fsync) |
|---|---|---|---|
| fixed | 0.65–0.80 s | 0.38–0.64 s | 0.37–0.48 s |
| content-defined | 0.92–0.98 s | 0.55–0.73 s | 0.52–0.66 s |

Why not group the fsyncs instead: on macOS a plain `fsync` per file plus one `F_FULLFSYNC` per
upload measured at ~2.7 ms per file against ~5.2 ms, but Java cannot issue `F_FULLFSYNC` without
native calls, and the trick does not apply on Linux. Overlapping is portable and reaches nearly
the same point.

**Tests:** `commitWaitsForDurableBlobs` holds every sync and asserts nothing is committed or
visible; `failedSyncFailsTheUpload` and `abortWaitsForInFlightBlobs` leave no metadata, blobs,
pins or staging files; `repeatedChunkStagedOnce`; `inFlightSyncsAreBounded`. The delete-race tests
(§8.4) pass unchanged against the split path.

Five things worth naming:

- **Both digests are locals.** A shared `MessageDigest` field would be mutated by every
  concurrent upload at once, producing hashes belonging to no object in particular. `digest()`
  resets the instance, so the per-chunk digest starts clean each time.
- **`retain` precedes `blobs.put`.** This is HLD §6.2 in code. The pin is in memory, so it costs
  no I/O, but it is visible to a concurrent delete at once.
- **The "already stored?" check and the rename into place hold the hash's stripe**
  (`ChunkLocks`), taken *after* the pin. See §8.4.
- **The commit waits for the pipeline.** `awaitAll` is what keeps "a `201` never outlives its
  data" true once fsyncs run on other threads.
- **The unwind is in a `finally`.** Retain-first makes it exact: the chunks written so far are
  pinned, so releasing precisely those pins identifies precisely the blobs to reclaim.

### 8.2 Failure handling

| Failure | Behaviour |
|---|---|
| Client disconnects mid-upload | `chunk` throws `IOException`; unwind releases pins, unlinks orphans; no metadata entry. Previous version of the key stays intact |
| `blobs.put` fails | Same path |
| `commit` throws | Same path — nothing was installed |
| `unwind` itself throws | Caught and logged at ERROR. It runs while an exception is already propagating; letting a second escape would replace the original cause |
| A chunk fails verification on read | Response aborted mid-body on both hops; blob quarantined after a re-check under its stripe; objects using it fail to read until the content is uploaded again |
| `unlinkOrphans` fails (including the re-check) | Logged at ERROR, request still succeeds. Metadata has already forgotten the chunk, so nothing can reach it — this leaks disk space but corrupts nothing |

**Tests:** `failedUploadLeavesNothingBehind`, `failedOverwriteLeavesPreviousVersionIntact`,
`failedUploadSharingChunksWithALiveObject` (the unwind must drop only its *own* references).

### 8.4 Unlinking orphans — re-check under the stripe

```java
for (String hash : orphans) {
    lockFor(hash) {
        if (metadata.isReferenced(hash)) continue;   // the list is stale: pinned again since
        blobs.deleteIfExists(hash);
    }
}
```

Every path that reclaims space — overwrite, delete, a download's `close`, an upload's unwind —
goes through this. The orphan list was computed under the metadata lock and is stale as soon as
that lock is released. The two interleavings that matter:

| Upload's pin lands… | Unlink sees | Upload's blob write | Outcome |
|---|---|---|---|
| before the re-check | referenced, skips the delete | before or after, either is fine | blob kept |
| after the re-check | unreferenced, deletes | must wait for the stripe, so runs after the delete | blob recreated |

Readers take no stripe: they pin chunks of a committed object, whose committed reference already
fails the re-check. Lock order is stripe → metadata lock; the metadata store never takes a stripe.

`ChunkLocks` is 256 `ReentrantLock`s indexed by the hash's mixed `hashCode`, so the table is
fixed-size and needs no cleanup. Distinct hashes sharing a stripe only serialise each other's blob
I/O. Two concurrent uploads of identical content now serialise their writes of each shared chunk —
which the planned skip-if-exists optimisation turns into a cheap check for the second one.

**Tests:** `reReferencedChunkSurvivesALateUnlink` holds a delete after it has its orphan list,
runs a whole upload of the same content, then lets the delete finish; `blobWriteWaitsForAnUnlinkThatAlreadyDecided`
holds an unlink after its re-check and asserts the upload's blob write does not run until it is
released. Both use latches, not sleeps, to force the interleaving, and both fail against the
previous code — the first with the exact data loss (`NoSuchFileException` reading the new object).

### 8.6 Integrity scrub — `IntegrityScrubber`

The sweep's mirror image. The sweep looks for blobs no metadata wants; the scrub looks for
metadata no blob satisfies. Reads already verify what they touch (§8.3), but archival data may
never be read, so damage could otherwise sit undetected until after the last good backup has
rotated out.

```java
for (page = committedChunksAfter(null, 1000); !page.isEmpty(); page = committedChunksAfter(last, 1000))
    for (hash : page)
        read the blob, hashing it, at no more than max-read-rate
          NoSuchFile  -> isDanglingReference(hash)  ? MISSING : fine (deleted mid-scan)
          mismatch    -> quarantineIfCorrupt(hash)  ? CORRUPT : fine (repaired mid-scan)
if (any MISSING or CORRUPT)
    page through objectsAfter(...) and collect the keys that reference them
```

- **Distinct committed hashes, not objects.** A chunk shared by a thousand objects is read
  once. Pinned-only hashes are not included, since an upload in flight may not have written its
  blob yet.
- **Paged, so the lock is held per page, never per scan.** `committedChunksAfter` and
  `objectsAfter` are new `MetadataStore` methods, covered by the contract suite. RocksDB serves
  them by seeking an iterator; the in-memory store by `tailMap`.
- **Every verdict is re-made under the hash's stripe.** `isDanglingReference` is "committed and
  absent" with unlinks and writes excluded, so a blob unlinked because its object was deleted
  mid-scan is not reported. `quarantineIfCorrupt` re-reads the file, so a blob repaired mid-scan
  is not moved.
- **Report, quarantine, never restore.** Corrupt blobs go to quarantine, where the next upload
  of their content repairs them. Missing blobs are reported, because there is no second copy to
  restore from. `ScrubReport` names up to 100 hashes of each kind and 100 affected keys; the
  counts are exact.
- **Throttled.** `max-read-rate` (64 MiB/s by default) caps reads so a full re-read does not
  starve foreground I/O. Measured: a 1 GiB store scrubs in 16.0 s at the default, exactly
  64 MiB/s, and in 0.8 s unthrottled (warm page cache).
- **Triggers.** Daily after a 1 h initial delay, and `POST /internal/maintenance/scrub`. One at a
  time. Safe with the in-memory engine, unlike the sweep, because it only checks what metadata
  commits to.

**Tests:** `IntegrityScrubberTest` (healthy, missing with affected objects, corrupt then repaired,
pinned-only not expected, paging across pages, disabled, throttle lower bound),
`danglingReference`, the endpoint over HTTP, and an `e2e.sh` section that corrupts one blob and
deletes another without reading anything, then checks the scrub names both and the three
affected objects, and is clean again after a re-upload.

### 8.5 Orphan sweep — `OrphanSweeper`

Reclamation is synchronous on delete and overwrite, so normally there is nothing to sweep. The
sweep catches what that path misses: blobs written by an upload that crashed before committing,
and unlinks that failed and were logged. Since pins are not persisted (§6), a crash strands only
files, never a count, which is what makes them findable by comparing disk against metadata.

```java
if (metadata is empty && any blob exists) return SKIPPED;           // misconfiguration guard
for (String hash : blobs.hashes()) {                                 // only well-placed blob files
    if (metadata.isReferenced(hash) || !storage.reclaimIfUnreferenced(hash)) kept++;
    else reclaimed++;
}
blobs.deleteStagingOlderThan(start - stagingGrace);
```

- **One deletion path.** `reclaimIfUnreferenced` is the stripe + re-check from §8.4, extracted;
  the post-mutation unlink and the sweep both call it. The unlocked `isReferenced` first is only
  a fast path for live blobs, which are the overwhelming majority.
- **It trusts metadata absolutely, so it refuses when metadata may be wrong.** The in-memory engine
  forgets every object on restart, so `StorageConfig` builds the sweeper disabled for it whatever
  the configuration says. And a RocksDB directory that points somewhere new opens as an empty
  store; empty metadata with blobs on disk is refused with a WARN rather than treated as "every
  blob is an orphan".
- **Only blobs are candidates.** `hashes()` reports a file only if its name is a valid hash *and*
  `pathFor(name)` is exactly where it sits, so a stray file in the blob tree is never deleted.
- **Staging grace.** A staging file younger than `staging-grace` (15 min) may be a write in
  progress. Removing one would not corrupt anything — its rename would fail and that upload would
  error — but it would fail a request for nothing.
- **One at a time.** An `AtomicBoolean` makes a concurrent request return `SKIPPED` ("another
  sweep is in progress") rather than queue or run alongside.
- **Triggers.** `@Scheduled` (initial delay 5 min, then 1 h after each run ends) and
  `POST /internal/maintenance/sweep`, which returns the `SweepReport` as JSON, always `200`.

**Tests:** `OrphanSweeperTest` (reclaim, keep a pinned in-flight blob, idempotence, staging
grace, the empty-metadata refusal, disabled, single-flight); `sweepUnlinkWaitsForNoOneAndBlocksTheWrite`
forces the sweep's unlink against a concurrent upload of the same content; the endpoint is driven
over HTTP in the integration test; and `durability.sh` kills chunk-service with `kill -9` during a
512 MiB upload, restarts it, and asserts the sweep reclaims exactly the stranded blobs.

### 8.3 Reads — `ObjectReadHandle`

```java
public interface ObjectReadHandle extends AutoCloseable {
    ObjectMetadata metadata();
    void writeTo(OutputStream out) throws IOException;
    @Override void close();      // releases the pins
}
```

`service.open(key)` returns a handle whose construction pinned the whole chunk list.
`close()` releases and is **idempotent** — a double release would corrupt the counts.

The handle exists so the service never imports the servlet API: the controller decides headers
and destination. `openReadSurvivesConcurrentDelete` deletes the object *while the handle is
open*, then asserts the bytes still stream correctly and the blobs are reclaimed on close.

**Verification.** `writeRange` hashes every chunk it reads from its first byte, and checks the
hash once it reaches the chunk's end: either the copy stopped short of its limit, or one more
`read()` returns EOF. A mismatch is a `CorruptChunkException`:

1. Logged at ERROR with the key, the hash, and what the bytes actually hash to.
2. `quarantineIfCorrupt(hash)` takes the hash's stripe, **re-reads the whole file** and moves it
   to `<root>/quarantine/` only if it still mismatches. The re-check covers a `put` that
   repaired the blob since, and guards against the reader's own verdict being wrong. Moving a
   good blob would make every object using it unreadable.
3. The exception propagates mid-stream. Both services' exception handlers see a committed
   response and rethrow rather than attempt a problem body, so the container aborts the
   connection on each hop. The client receives fewer bytes than `Content-Length` declared, and
   curl reports `(18) transfer closed with N bytes remaining`.

Why abort rather than refuse: by the time the bad chunk's last byte is read, its earlier bytes
are already on the wire. Refusing before sending would mean buffering each chunk, 4 MiB per
concurrent download, which the 256 MiB heap cannot carry beside the upload buffers. Or it would
mean reading every chunk twice. Truncation is the standard way HTTP signals a failed body once
headers are sent.

Why quarantine: the write path's intact check is a length check (§4), so a bit-flipped blob of
the right length would otherwise survive every re-upload. Once quarantined it is absent, so the
next upload of the same content writes a good copy, and every object referencing it reads again.
The bytes are kept, with a timestamp, as evidence.

What is not verified: a chunk a range enters or leaves partway. Verifying it would mean reading
all of it, up to 8 MiB extra for a range of a few bytes. `partialChunkIsNotVerified` pins this so
changing it is a decision. Cost of verification on a full read: within measurement noise (1 GiB
in ~1.03–1.13 s against ~1.02–1.05 s without), as SHA-256 keeps pace with the copy, so there is
no switch to turn it off.

---

### 8.7 Multipart uploads — `MultipartUploadService`

**Parts hold committed references.** A part is written by `ObjectStorageService.storeThenCommit`,
the pipeline `ingest` itself now delegates to: chunk, pin, stage, sync and publish each blob, then
hand over to a committer once every blob is durable. For a whole object the committer is
`commit`; for a part it is `commitPart`, which converts the pins into committed references held by
the part, in one batch that also stores the part record and moves the upload's `updatedAt`. Every
failure path, the unwind included, is therefore the one §8.2 already describes. Pins would not
do: they are lost on restart, which is exactly what a resumable upload must survive, and the sweep
would then reclaim acknowledged parts.

**Replacing a part** releases the old part's references in the same batch, so a retry of part 3
costs nothing beyond its own new chunks.

**Completion is one atomic step under the metadata lock.** `completeUpload(id, assemble)` reads the
upload and its parts, calls `assemble` with them, and writes one batch that:

1. installs the object, incrementing a reference per occurrence in its chunk list;
2. decrements every stored part's chunks, listed or not, so unlisted parts' chunks become orphans;
3. decrements the version of the key it replaces, as `commit` does;
4. deletes the upload and part records.

Increments come first, so a chunk the object takes from a part goes `n → n+1 → n` and is never
reported as an orphan. The store refuses an assembly whose key is not the upload's, or which
references a chunk more often than the parts hold it (`PartMetadata.requireDrawnFrom`): either
would count references against blobs nobody wrote.

`assemble` is the service's: it checks the listed part numbers are strictly ascending, that each is
stored, and that each ETag matches the stored part's, then concatenates the chunk lists and
computes the ETag. Running it under the lock is what makes the ETag check mean something. Checked
first and committed later, a concurrent re-upload of a part could land between the two, and the
object would contain bytes whose ETag the client never saw. It is pure computation (at most 10,000
digests of 32 bytes), so holding the lock for it costs little.

**The ETag** is `SHA-256(d1 ‖ d2 ‖ … ‖ dN)` over the listed parts' raw digests, stored with
`parts = N` and rendered `"sha256:<hex>-N"`. The suffix keeps it a strong, unique validator
(`If-Range` works unchanged) while saying plainly that it is not `sha256sum` of the object. The
alternative, a digest of the object's bytes, needs every byte read back during the completion
request.

The same scheme over the parts' MD5s, S3's own, is stored as the object's `md5` and shown only by the S3
API. A listed part may be named by either digest. If any part has no MD5 (stored before they were
recorded), the object gets none, and S3 shows the SHA-256 form.

**Ids and keys.** An upload id is 128 bits from `SecureRandom`, as 32 hex characters. Every request
names the key too, and `requireUpload` treats an id under the wrong key as not found, checked
before a part's body is read. A malformed id is simply absent in both stores; nothing parses it
further.

**Expiry.** `expireIdleUploads` runs on a schedule (`reap-interval`, default hourly), pages through
uploads, and aborts each one idle past `expire-after` (default 7 days) with
`abortUpload(id, u -> u.updatedAt() < cutoff)`. The predicate is evaluated under the lock, so an
upload that stores a part between being listed and being aborted survives. Idleness is measured
from the last part, so a slow upload that keeps making progress is never cut off.

**The sweep and the scrub.** Part chunks are committed, so `isReferenced` and `isCommitted` see
them: the sweep keeps their blobs and the scrub checks them. `metadataLooksMissing` counts an
upload in progress as metadata, so a store holding only uploads still sweeps. The scrub's
`affectedObjects` names objects only; a damaged part chunk is reported by hash, not by upload.

**Tests:** the multipart section of `MetadataStoreContractTest` (18 cases × 2 stores, plus a
16-thread invariant over objects and stored parts), `RocksDbMetadataStoreTest.Persistence`
(`uploadsSurviveRestart`, `abortIsDurable`, `partsAreScopedToTheirUpload`), `MultipartUploadServiceTest`
(25, real blobs), `OrphanSweeperTest.keepsMultipartParts`, `InternalUploadControllerIntegrationTest`.

## 9. HTTP layer

### 9.1 Public API (data-service)

| Method | Path | Success | Notes |
|---|---|---|---|
| `PUT` | `/objects/{*key}` | `201` + `ObjectSummary` | Raw body; overwrites |
| `GET` | `/objects/{*key}` | `200` + bytes | `Content-Type`, `Content-Length`, `ETag`, `Last-Modified`, `Accept-Ranges` |
| `GET` + `Range` | `/objects/{*key}` | `206` + bytes, or `416` | `Content-Range`; §9.5 |
| `HEAD` | `/objects/{*key}` | `200`, no body | Own mapping |
| `DELETE` | `/objects/{*key}` | `204` | `404` if absent |
| `GET` | `/objects?prefix=&limit=` | `200` + `ListObjectsResponse` | `limit` default 1000 |
| `POST` | `/objects/{*key}?uploads` | `201` + `MultipartUpload` | Request `Content-Type` becomes the object's |
| `PUT` | `/objects/{*key}?uploadId=&partNumber=` | `200` + `UploadedPart`, `ETag` | Raw body; replaces a part with the same number |
| `GET` | `/objects/{*key}?uploadId=` | `200` + `ListPartsResponse` | Parts in number order |
| `POST` | `/objects/{*key}?uploadId=` | `201` + `ObjectSummary`, `ETag` | JSON part list; `400` with `partNumber` for a bad one |
| `DELETE` | `/objects/{*key}?uploadId=` | `204` | Aborts |

Five routing details that each have a failure mode:

- **`HEAD` needs its own mapping.** Spring will otherwise service it from the `GET` handler and
  discard the body — on a proxy that means pulling the whole object across the network to
  produce headers it already had. `headDoesNotDownload` asserts `download` is never called.
- **`{*key}` captures a leading slash.** Under `PathPattern`, `/objects/docs/a.bin` yields
  `"/docs/a.bin"`. `ObjectKeys.normalize` strips it.
- **`GET /objects` vs `/objects/{*key}`** both match `/objects`. `PathPattern`'s specificity
  ordering puts the literal first; `listingWinsOverTheCatchAllRoute` asserts it rather than
  trusting it, because the failure would be a listing treated as a read of an empty key.
- **Form encodings are refused with 415.** Tomcat parses an
  `application/x-www-form-urlencoded` body into request parameters *before* a handler runs,
  leaving `getInputStream()` empty — so accepting one would store a zero-byte object and report
  success. This is also why `curl -d` must never be used against this API. Part `PUT`s are
  refused the same way.
- **The plain object routes declare `params = "!uploadId"`.** Without it a part `PUT` that
  forgot `partNumber` would match the object `PUT` and overwrite the object with one part's
  bytes; with it, no route matches and the request is a `400`. `partWithoutNumberIsRefused`
  asserts the object route is never reached.

### 9.2 Internal API (chunk-service)

Same verbs under `/internal/objects`, with the key as a **query parameter**
(`?key=<urlencoded>`) rather than in the path. On this hop we control both ends, and a query
parameter avoids container path handling entirely — no encoded-slash rejection, no normalisation
— for keys that are perfectly legal objects. The object's own content type travels in
`X-DeepStorage-Object-Content-Type`, because `Content-Type` on that request describes the body
(always `application/octet-stream`).

Multipart lives under `/internal/uploads`, again with `?key=`: `POST` (create, content type in the
same header), `PUT /{uploadId}/parts/{n}`, `GET /{uploadId}`, `POST /{uploadId}/complete` (JSON
body), `DELETE /{uploadId}`. The client builds the id into the path with `pathSegment`, so it is
percent-encoded as one segment and cannot reach another route (`uploadIdIsEncoded`).

### 9.5 Range reads

Resolved entirely in chunk-service. data-service forwards `Range` and `If-Range` as received,
then relays the status, `Content-Range` and `Accept-Ranges`. It passes a `416` through as a
status rather than raising it as an upstream error, because its `Content-Range: bytes */size`
is what tells the client how long the object is.

`RangeRequest.decide(range, ifRange, etag, size)` follows RFC 9110 §14:

| Request | Answer |
|---|---|
| `bytes=a-b`, `a-`, `-n` | `206`, last position clamped to `size-1`; a suffix longer than the object is all of it |
| first position ≥ size, `-0`, any range of an empty object | `416` + `Content-Range: bytes */size`, no body |
| several ranges, an unknown unit, malformed or `b < a` | `200`, the whole object — the RFC lets a server ignore `Range` |
| `If-Range` not byte-equal to the current strong ETag (stale, weak, or an HTTP-date) | `200`, the whole object |

Not serving `multipart/byteranges` is deliberate: clients that want several ranges can make
several requests, and the multipart framing would complicate a path that otherwise streams
straight from blobs. Positions are parsed as saturating longs, so `bytes=0-99999999999999999999`
is clamped rather than rejected as an overflow.

`ObjectReadHandle.writeRange(out, offset, length)` finds the start by **blob lengths**, not by
`offset / chunkSize`. It `stat`s each chunk before the range to skip it unopened, then seeks into
the first chunk it reads. This stores nothing new in metadata, which means no format change and no
migration, and it keeps working when content-defined chunking makes chunk sizes vary. The cost is
one `stat` per skipped chunk, at most 512 for a 2 GiB object. If that ever matters, the fix is to
record cumulative chunk offsets in the object record. Measured: the last 1 MiB of a 1 GiB object
takes ~5 ms through both services, against ~1 s for the whole object. `writeTo` is now simply
`writeRange(out, 0, size)`.

**Tests:** `RangeRequestTest` (32 cases of the decision table), `rangesMatchTheOriginalAcrossBoundaries`
(every range whose ends fall on, before or after a chunk boundary, against `Arrays.copyOfRange`),
`rangesAcrossRepeatedChunks`, the HTTP integration test, `ChunkServiceClientTest` for the relay,
and an `e2e.sh` section comparing ranges through both services against `dd` slices.

### 9.3 Key validation — `ObjectKeys`

Rejects: empty; over 1024 UTF-8 **bytes** (not chars); control characters (`< 0x20`,
`0x7F–0x9F`); empty segments (`//`, or more than one trailing `/`); `.` and `..` segments. **One
trailing `/` is allowed**: `photos/` is a folder marker, the empty object S3 clients create for a
folder.

**What actually happens for path-based keys.** The servlet container normalises the request path
before any application code runs, and its rules are the ones that apply. Measured on Tomcat
11.0.24:

| Request | Result |
|---|---|
| `/objects/a//b` | **400** — Tomcat rejects the empty segment |
| `/objects/a%2Fb` | **400** — Tomcat rejects the encoded slash |
| `/objects/a/./b` | **201**, stored as `a/b` — normalised away |
| `/objects/a/../b` | **201**, stored as `b` — resolved away |
| `/objects/trailing/` | **201** — a folder marker, key `trailing/` (was 400 before the S3 API) |

So the dot-segment rules never fire for path keys. They still matter: they guard the internal
hop, where the key is a query parameter and no normalisation applies (verified — chunk-service
returns 400 for `a//b`, `a/./b`, and `a/../b` as query values). There is no traversal risk either
way, because blobs are addressed by hash and never by key.

> **MockMvc is not a faithful stand-in for Tomcat here.** MockMvc collapses `//` and *preserves*
> `/../`; Tomcat does the opposite. These assertions therefore live in `scripts/e2e.sh` against a
> running server, and the slice test covers only container-independent cases. This was found by
> running the service, not by reading the code.

### 9.4 Error model

RFC 9457 `ProblemDetail` on both services (`spring.mvc.problemdetails.enabled: true`).

| Condition | Status |
|---|---|
| Missing object | `404` + `application/problem+json` |
| Invalid key | `400` |
| Form-encoded upload | `415` |
| chunk-service unreachable | `502` |
| Storage/transfer I/O failure | `500` |

data-service **forwards storage errors verbatim** — status, content type, and body — via
`UpstreamProblemException`. One source of truth for error shapes: a 404 reads identically at the
edge and inside. Error bodies are small by construction, so buffering them is safe.

---

### 9.6 S3-compatible API — `S3Gateway`

**Topology.** `S3ServerConfig` adds a second Tomcat connector (default port 9000) and registers
`S3Gateway`, a `OncePerRequestFilter` at the highest precedence. A request whose local port is the
S3 connector's (read per request from the connector, so port 0 works in tests) is handled entirely
by the gateway and never reaches Spring MVC; any other request passes straight through. The extra
connector gets none of `server.tomcat.*`, so `maxSwallowSize = -1` is set on it explicitly: an
error answered mid-upload must reach the client rather than reset the connection.

**Addressing.** Virtual-hosted when the `Host` header starts with `<bucket>.`, path style
otherwise. The path is percent-decoded once (a `+` stays a plus) and a trailing slash is kept as
part of the key. The bucket is the whole store, so S3 key `k` is native key `k`.

**SigV4 (`SigV4`).** Every request is verified before anything else. The canonical request is
rebuilt from what arrived: method; the path with each segment decoded and re-encoded once (S3
neither double-encodes nor normalises); the query decoded, re-encoded and sorted, with bare names
given empty values; the signed headers with values trimmed, inner spaces collapsed and repeats
comma-joined; the `SignedHeaders` list; and `x-amz-content-sha256` verbatim. The signing key is the
HMAC chain over date, the region the client signed for, `s3`, `aws4_request`; signatures are
compared in constant time. Required: `host` signed, `x-amz-content-sha256` present, the credential
date equal to `x-amz-date`'s, and that date within `max-clock-skew` (15 minutes). Refused with a
reason: anonymous, SigV2, presigned URLs. Verified against AWS's published S3 examples
(`SigV4Test`).

**What the body promised, enforced as it streams.** No upload body is buffered.

| Promise | Where it is checked |
|---|---|
| `x-amz-content-sha256: <hex>` | chunk-service, before commit (`X-DeepStorage-Expected-SHA256`) |
| `Content-MD5` | chunk-service, before commit (`X-DeepStorage-Expected-MD5`) |
| `UNSIGNED-PAYLOAD` | nothing to check |
| `STREAMING-AWS4-HMAC-SHA256-PAYLOAD[-TRAILER]` | `AwsChunkedInputStream`: each chunk's signature, chained from the request's, then the trailer's |
| `STREAMING-UNSIGNED-PAYLOAD-TRAILER` | `AwsChunkedInputStream`: the checksum trailer |
| `x-amz-checksum-<crc32\|crc32c\|crc64nvme\|sha1\|sha256>` header | `ChecksumVerifyingInputStream` |
| `x-amz-decoded-content-length` | `AwsChunkedInputStream`, against the bytes decoded |

The gateway-side checks all run **before the stream reports its end**, and a failure throws an
`S3StreamException` instead. That aborts the storage hop mid-body, so chunk-service sees a
truncated request, unwinds, and commits nothing. One more step is needed for this to hold: such
uploads go to chunk-service **without a declared length**. With a length, chunk-service would
read the last byte, reach end of stream and commit before the gateway's final check, such as
the last chunk's signature or the trailer, had run. Verified on the real stack: a byte flipped
in the last signed chunk is refused with nothing stored, although every byte had reached storage
(`scripts/s3.sh`).

**Operations.** ListBuckets; HeadBucket; GetBucketLocation; GetBucketVersioning (empty, so
unversioned); ListObjects v1 (`marker`/`NextMarker`) and v2 (`continuation-token`, `start-after`,
`KeyCount`), with `delimiter`, `max-keys` up to 1000, and `encoding-type=url` form-encoding keys
and prefixes the way the SDKs decode them; PutObject; GetObject with `Range`; HeadObject;
multipart upload (below); DeleteObject (missing is success); DeleteObjects (body bounded at 4 MiB, its hash, `Content-MD5`
and checksum verified before any key is deleted, parsed with DTDs and external entities off).
Everything else is `501 NotImplemented`, notably **CopyObject**: it is a PUT with an empty body
and an `x-amz-copy-source` header, and treating it as a PutObject would replace the target with
zero bytes.

**Multipart.** `POST ?uploads`, `PUT ?partNumber=&uploadId=`, `GET`, `POST` and `DELETE ?uploadId=` map onto the
native uploads (§8.7). A part's body takes the same path as an object's (`uploadBody`), so the table above
applies to it unchanged. The completion's XML is bounded at 4 MiB and parsed without DTDs; order is
checked here (`InvalidPartOrder`), ETags in storage under its lock (`InvalidPart`). On a completion an
`x-amz-checksum-*` header describes the assembled object, which would have to be read back to check, so
it is `501`, as are `If-Match`/`If-None-Match`: ignoring either would claim a guarantee not given.
`x-amz-mp-object-size` is checked against the listed parts first; a part replaced in between has another
ETag, so storage still refuses it. UploadPartCopy is `501`, or its empty body would store an empty part.
A `PUT` with `partNumber` but no `uploadId` is `400`. A completion repeated after it succeeded is
`NoSuchUpload`, because the upload record is gone.

**ETags and conditionals.** The S3 ETag is `"<md5>"`, or `"<md5>-N"` for multipart, when recorded, else the native ETag without
`sha256:` (64 hex, or `-N` for multipart), so no client mistakes it for an MD5. chunk-service sends
that ETag as `X-DeepStorage-Content-MD5` and accepts it in `If-Range`. `If-Match`, `If-None-Match`,
`If-Modified-Since` and `If-Unmodified-Since` are evaluated in RFC 9110's order against a HEAD.
For a ranged GET the range is then pinned to the checked version with `If-Range`, and a `200` in
reply (the object changed in between) becomes `412`. That keeps a resumed download from splicing a
range of a new object onto the old one.

**Conditional writes.** PutObject's `If-None-Match: *` and `If-Match` go to chunk-service as received and
become a `WriteCondition`, which `commit(metadata, check)` evaluates under the metadata lock against the
object being replaced. A check made any earlier would let two creates both find the key absent. It is
also tried before the body is read, only to refuse early. A refusal unwinds like any failed upload
(§8.2): `412`, or `404` when `If-Match` finds no object.

**Errors.** S3's XML `<Error>` with S3's codes, plus `x-amz-request-id` on every response:
`NoSuchKey` or `NoSuchUpload` from a storage 404, `BadDigest` / `XAmzContentSHA256Mismatch` from a digest mismatch,
`KeyTooLongError` / `InvalidArgument` for a bad key, `ServiceUnavailable` (503) when storage is
unreachable, `InternalError` otherwise. Only 500 and 503 are logged with a stack trace; refusals,
`501`s included, are expected traffic.

**Tests:** `SigV4Test` (AWS examples), `AwsChunkedInputStreamTest` (AWS's streaming example,
trailers, every failure before end of stream), `ChecksumsTest` (check values), `S3GatewayTest`
(routing, translation, conditionals, XXE), and `scripts/s3.sh` with boto3.

## 10. Streaming transport

**Keys travel as URI variables.** Every key on the storage hop is `queryParam("key", "{key}")` with
the key as a variable, never literal template text. Spring encodes literal template text only where
a character is illegal, so a `+` went through unencoded and Tomcat decoded it as a space:
`PUT /objects/a+b.txt` stored `a b.txt`, a bug present since Milestone 1 that S3 clients, which use
`+` freely, would hit at once. A variable is encoded in full (`keysAreEncodedStrictly`).

The single most failure-prone part of the design, so each choice is explicit.

```java
HttpClient httpClient = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(config.connectTimeout())
        .followRedirects(HttpClient.Redirect.NEVER)
        .build();
return builder.baseUrl(config.baseUrl())
        .requestFactory(new JdkClientHttpRequestFactory(httpClient))
        .build();
```

```java
return client.put()
        .uri(b -> b.path("/internal/objects").queryParam("key", key).build())
        .contentType(MediaType.APPLICATION_OCTET_STREAM)
        .headers(h -> { if (contentLength >= 0) h.setContentLength(contentLength); })
        .body(out -> body.transferTo(out))          // StreamingHttpOutputMessage.Body
        .exchange((req, res) -> requireSuccess(res).bodyTo(ObjectMetadata.class), false);
```

| Decision | Why |
|---|---|
| `JdkClientHttpRequestFactory`, pinned | `JdkClientHttpRequest extends AbstractStreamingClientHttpRequest` → streams. Boot's detection order (`httpComponents → jetty → reactor → jdk → simple`) would land on `jdk` anyway, but pinning removes the dependency on classpath order |
| **No interceptors** | `InterceptingClientHttpRequest extends AbstractBufferingClientHttpRequest` — one `ClientHttpRequestInterceptor` silently accumulates the whole body in a `ByteArrayOutputStream`, turning a 2 GiB upload into an OOM. Use `requestInitializer(...)` for header mutation. Observability is safe: applied inline by `DefaultRestClient`, not as an interceptor |
| **No read timeout** | `setReadTimeout` maps to `HttpRequest.Builder.timeout()`, a deadline for receiving the *response* — which only arrives after the body is fully sent. Any read timeout silently caps upload duration. The `HttpClient` is hand-built so `spring.http.clients.read-timeout` cannot reach it |
| `body(StreamingHttpOutputMessage.Body)` | Hands over the raw `OutputStream`, no message converter involved |
| **Not `InputStreamResource`** | `ResourceHttpMessageConverter` skips length computation via an exact-class check; subclassing it (natural, to supply a length) makes Spring call `contentLength()`, which drains the stream to count bytes and then sends nothing |
| `HTTP_1_1` forced | The JDK client defaults to HTTP/2; over cleartext that attempts an h2c upgrade per request, which Tomcat does not enable by default |
| `Content-Length` only from the container | Declaring a length then writing a different count makes the JDK throw. `getContentLengthLong()` is authoritative; `-1` → omit it and use chunked |

**Receiving side.** There is no request-body size cap for a plain `getInputStream()` read.
What does need setting:

| Setting | Value | Why |
|---|---|---|
| `server.tomcat.max-swallow-size` | `-1` | Caps how much of an unread body Tomcat discards before closing; at the 2 MiB default, rejecting a large upload resets the connection instead of delivering the error response |
| `server.tomcat.threads.max` | `32` (chunk-service) | One chunk-size buffer per in-flight upload thread → `threads.max × chunk-size` = 128 MiB. The 200-thread default would be 800 MiB |
| `server.compression.enabled` | `false` | Compressing a streamed response means buffering it |
| `ShallowEtagHeaderFilter` | **not registered** | It buffers whole responses to hash them |

**Download always carries `Content-Length`**, set via `setContentLengthLong(md.size())` before
the first byte, so a client can detect truncation instead of seeing a silently-partial success.
`ResponseEntity<Resource>` is avoided for this — writing the servlet response directly is both
clearer and free of the converter's length quirk.

---

## 11. Test strategy

| Suite | Count | What it pins |
|---|---|---|
| `ObjectKeysTest` | 28 | Leading-slash strip, dot/empty segments, control chars, UTF-8 byte cap, Unicode pass-through |
| `FixedSizeChunkerTest` | 21 | Boundary determinism across read granularities (the `readNBytes` guard), empty stream, buffer reuse, reassembly |
| `ContentDefinedChunkerTest` | 17 | Frozen boundaries, edit locality against fixed chunking, bounds, mean size, read-granularity independence, zeros dedup |
| `FileSystemBlobStoreTest` | 19 | Fan-out path, stage/sync/publish/discard, `size`, quarantine kept outside the swept tree, `hashes()` listing only well-placed blobs, stale-vs-fresh staging cleanup, offset/length slicing, idempotent `put`, **an intact blob is not rewritten** (file identity unchanged), **a truncated blob is repaired**, re-create after delete, no stray temp files, malformed-hash rejection, 8-thread concurrent `put` |
| `MetadataStoreContractTest` | 70 **× 2 stores** | **Overwrite orphan set**, `isCommitted` ignoring pins, paging committed chunks and objects, `isReferenced` seeing both halves of the count, occurrence symmetry, unbalanced release, release cannot drop a committed reference, commit requires a pin per occurrence, an in-flight pin outliving its last object, `getAndRetain` pinning, listing semantics, 16-thread refcount invariant; multipart: committed part references, replacement, atomic completion and its refusals, conditional abort, a 16-thread invariant over objects and parts; delimiter listing, folders counted once and skipped by seek, paging past a folder — asserted of the in-memory *and* RocksDB implementations |
| `RocksDbMetadataStoreTest.Persistence` | 14 | Objects, chunk order and repeats, and **reference counts** survive close/reopen; **pins do not**; only `commit` writes; durable delete and overwrite; listing after restart; exclusive directory lock; **an upload and its parts survive a restart and complete after it**; a durable abort; parts scoped to their upload; malformed ids absent |
| `MetadataCodecTest` | 36 | Field-for-field round trip, nanosecond precision, chunk order and repeats, Unicode keys, raw-byte hash sizing, version byte, refused unknown version, truncated and malformed records; version 2 multipart objects, **single-upload objects still version 1 byte for byte**, upload and part records; version 3 with an MD5, the oldest sufficient version chosen |
| `RangeRequestTest` | 32 | RFC 9110 single ranges, suffixes, clamping, saturation, unsatisfiable cases, ignored forms, `If-Range` strong comparison |
| `IntegrityScrubberTest` | 7 | Healthy, missing with affected objects, corrupt then repaired, pinned-only not expected, paging, disabled, throttle |
| `MultipartUploadServiceTest` | 25 | Real chunker + blob store + KV: out-of-order round trip, the composite ETag, parts durable before completion, retry replacement, unlisted parts and replaced objects reclaimed, dedup across parts, stale/missing/out-of-order refusals leaving the upload intact, both ETag forms, part-number bounds, uploads bound to their key, abort keeping shared blobs, **a part racing an abort unwinding to nothing**, ranges across part boundaries, idle expiry sparing active uploads, paging |
| `OrphanSweeperTest` | 9 | Keeps a multipart upload's part blobs with no object in the store, reclaims a stranded blob, keeps a pinned in-flight one, idempotent, staging grace, refuses on empty metadata, disabled, one sweep at a time |
| `ObjectStorageServiceTest` | 43 | Real chunker + blob store + KV together: round trip, **pipelined writes: commit waits for durability, a failed fsync or an abort unwinds cleanly, repeats staged once, in-flight bounded**, the same under content-defined chunking incl. ranges at every variable boundary and an edited copy adding ≤3 blobs, dangling-reference verdict, **a corrupt or truncated chunk failing the read, quarantined, repaired by re-upload**, a partial edge chunk served unverified, ranges at every chunk boundary and across repeated chunks, dedup, empty object, overwrite sharing, read-vs-delete, three unwind scenarios, **the unlink race forced from both sides**, and from the sweep; the MD5 recorded, declared digests accepted, and a mismatch unwound with the old version intact |
| `StoreLayoutTest` | 10 | New-store defaults, an unrecorded store with data staying fixed, adopting a recorded layout, **refusing a different one with the record unchanged**, a deliberate change, an unreadable record refused |
| `ChunkLocksTest` | 3 | Same hash → same stripe, spread across stripes, power-of-two stripe count |
| `ApiExceptionHandlerTest` (both services) | 2 + 3 | A failure after the response is committed is rethrown so the connection aborts |
| `InternalUploadControllerIntegrationTest` | 5 | Real HTTP under content-defined chunking: a full cycle in both framings with `If-Range` on the multipart ETag, `404` for unknown/wrong-key/malformed ids, `400` naming the part, abort reclaiming blobs |
| `InternalObjectControllerIntegrationTest` | 18 | Real HTTP: chunked vs fixed-length framing equivalence, `Content-Length` presence, problem+json, invalid keys, the sweep endpoint, `206`/`416`/`200` range answers and `If-Range`, a corrupt chunk aborting the download, the scrub endpoint, a folder-marker key, the S3 gateway's storage contract |
| `ObjectControllerTest` | 23 | Routing, key capture, HEAD not downloading, route precedence, error forwarding, `Range`/`If-Range` passed through; each multipart route, a part without `partNumber` refused, form-encoded parts refused |
| `ChunkServiceClientTest` | 13 | The storage hop forwards range headers and relays `206` and `416` with their `Content-Range`; multipart paths and bodies, the upload id confined to its segment, JSON without `parts` reading as a single upload; keys and listing parameters encoded in full |
| `SigV4Test` | 8 | **AWS's published S3 examples** (GET with a range, PUT with `$` sent raw or encoded and a signed `Date`, a bare `?lifecycle`, an unordered query), tampering, another secret or key, clock skew, anonymous/SigV2/presigned refused, canonical encoding |
| `AwsChunkedInputStreamTest` | 7 | **AWS's streaming example** (seed and three chunk signatures), a bad signature on the last data or final chunk, altered data, length and truncation, unsigned and signed trailers |
| `ChecksumsTest` | 4 | CRC32, CRC32C, CRC64/NVME, SHA-1, SHA-256 against check values; a wrong header checksum failing at end of stream |
| `S3GatewayTest` | 27 | Port routing, anonymous refused, ListBuckets, path vs virtual-hosted, digests passed down, bodies checked here sent without a length, CopyObject `501`; multipart: digests passed down, paging, escaped ETags, malformed and unsupported completions completing nothing, missing delete succeeding, error translation, the S3 ETag on GET, both list versions with url encoding and tokens, DeleteObjects and its hash check, XXE refused, conditionals and the pinned resumed range |
| **Total automated** | **514** | |
| `scripts/s3.sh` | 76 checks | boto3 against both live services: everything the S3 API supports, every payload mode, refused bodies leaving nothing stored, both list versions paged with and without folders, the `501`s |
| `scripts/e2e.sh` | 89 checks | Both services live: round trip, dedup, reclamation to zero blobs, container URI handling, ranges against `dd` slices, a flipped byte failing the download and repaired by re-upload, a scrub finding unread damage; a multipart upload end to end, its ETag recomputed independently, and an abort |
| `scripts/memory.sh` | 5 checks | Both services under `-Xmx256m`: 3 GiB of round trips byte-identical, no OOM, live heap under 64 MiB |
| `scripts/durability.sh` | 35 checks | Restarts chunk-service; asserts recovery, a multipart upload resumed across the restart, and that an unset `chunking` adopts the recorded layout while a different one is refused; kills it mid-upload and asserts the sweep reclaims exactly the stranded blobs; a second instance refuses the same root |

Three deliberate choices about *how* these test:

- **The metadata suite is a contract test, not two parallel suites.** The whole claim of adding
  persistence is that nothing observable changes, so every behaviour is asserted of both
  implementations from one source. Writing it this way immediately surfaced something a duplicated
  suite would have hidden: the original fixtures used symbolic hashes like `"A"`, which the
  in-memory map accepted and a store holding hashes as 32 raw bytes cannot. The fixtures were
  wrong about the domain — a chunk hash is a SHA-256 digest — and the contract test is what said so.

- **The integration test drives `java.net.http.HttpClient`, not a Spring test client**, because
  two of the properties under test are about the wire: that `BodyPublishers.ofInputStream`
  (chunked) and `ofByteArray` (fixed-length) produce an identical stored object, and that the
  download declares a real length.
- **`ObjectStorageServiceTest` uses the real collaborators, not mocks.** The behaviour worth
  testing is the *ordering* between chunker, blob store, and KV — which stubs would hide.

### The streaming proof

`scripts/memory.sh` (5 checks) starts both services with `-Xmx256m -XX:NativeMemoryTracking=summary`,
pushes a 2 GiB object of zeros and a 1 GiB random object through them, verifies both round trips
byte for byte, and asserts each process's **live heap** — heap in use after a forced full GC — is
under 64 MiB. A stray interceptor, an `InputStreamResource` mistake, or any accumulating
`byte[]` fails here and nowhere else; no unit test can catch it.

| Measure (after 3 GiB through both, `-Xmx256m`) | chunk-service | data-service |
|---|---|---|
| **Live heap** — heap in use after a full GC | **13 MiB** | **15 MiB** |
| Heap in use, garbage included | 24–33 MiB | 18–62 MiB |
| JVM committed (NMT: heap, GC, metaspace, code…) | 172–186 MiB | 173–198 MiB |
| macOS `phys_footprint` | 165–178 MiB | 167–168 MiB |

What the numbers mean, and which to trust:

- **Live heap is the property.** 13–15 MiB after moving objects 8–12× the heap, the same as at
  idle. It is asserted because it is the one number that would grow if something buffered.
- **Heap in use** includes garbage not yet collected. data-service's rises to ~60 MiB mid-run and
  G1 briefly expands its committed heap to ~150 MiB under the allocation rate, then gives it back.
  That is collector policy, not retention.
- **JVM committed** (NMT) is the honest total. It is mostly fixed: at idle chunk-service commits
  ~170 MiB, of which Java heap ~49, G1 structures ~49, metaspace ~30, code ~18, shared archive ~13.
  Serial GC was measured as an alternative and commits *more* (~350 MiB) for the same throughput,
  so G1 stays.
- **`ps` RSS on macOS is not a measure of use.** It excludes compressed pages. The figure this
  section used to quote — "RSS 23 MiB per process", measured 2026-09-28 — was that artifact.
  On 2026-11-29 the same workload read 91 MiB RSS against 186 MiB committed in one run and 238 MiB
  RSS in another, depending only on memory pressure. The script still prints RSS, labelled, so the
  discrepancy stays visible.

RocksDB's off-heap use does not move these numbers materially, because the metadata is tiny
relative to the data: 228 KB for a 2 GiB object.

The all-zeros fixture also collapses 512 chunks to a single blob with refcount 512, which survives
a restart and is reclaimed by `DELETE` — dedup and occurrence counting at a scale the unit tests do
not reach.

---

## 12. Configuration reference

### chunk-service

| Property | Default | Notes |
|---|---|---|
| `server.port` | `8081` | |
| `deepstorage.storage.root` | `./data` | Holds `blobs/`, `tmp/`, `quarantine/` and `metadata/` |
| `deepstorage.metadata.engine` | `rocksdb` | Or `memory`, which logs a warning because a restart then orphans every blob |
| `deepstorage.metadata.directory` | `<root>/metadata` | So a node's whole state lives under one root |
| `deepstorage.metadata.sync-writes` | `true` | fsync each metadata write before acknowledging it — one per uploaded object; pins are never written |
| `deepstorage.sweep.enabled` | `true` | Orphan sweep on a schedule; forced off for the in-memory engine (§8.5) |
| `deepstorage.sweep.initial-delay` / `interval` | `5m` / `1h` | Before the first sweep, and between the end of one and the start of the next |
| `deepstorage.sweep.staging-grace` | `15m` | Staging files younger than this are left alone |
| `deepstorage.scrub.enabled` | `true` | Integrity scrub on a schedule (§8.6) |
| `deepstorage.scrub.initial-delay` / `interval` | `1h` / `24h` | Before the first scrub, and between the end of one and the start of the next |
| `deepstorage.scrub.max-read-rate` | `64MB` | Per second; `0` removes the ceiling |
| `deepstorage.storage.chunking` | unset: recorded, or `content-defined` for a new store | `content-defined` (§3.1; `chunk-size` is then the maximum and must be a power of two) or `fixed`. A value differing from the record refuses to start (§3.2) |
| `deepstorage.storage.chunk-size` | unset: recorded, or `4MB` for a new store | Spring `DataSize`, binary units. Same rule as `chunking` |
| `deepstorage.storage.allow-layout-change` | `false` | Let a set `chunking`/`chunk-size` replace the recorded one; existing objects keep reading, but do not dedup against new uploads |
| `deepstorage.multipart.expire-after` | `7d` | Abort an upload once no part has been stored for this long (§8.7) |
| `deepstorage.multipart.reap-initial-delay` / `reap-interval` | `10m` / `1h` | Before the first expiry pass, and between the end of one and the start of the next |
| `server.tomcat.max-swallow-size` | `-1` | §10 |
| `server.tomcat.threads.max` | `32` | §10 |

### data-service

| Property | Default | Notes |
|---|---|---|
| `server.port` | `8080` | |
| `deepstorage.chunk-service.base-url` | `http://localhost:8081` | Trailing slash trimmed |
| `deepstorage.chunk-service.connect-timeout` | `5s` | TCP connect only — **no read timeout by design** (§10) |
| `server.tomcat.max-swallow-size` | `-1` | The S3 connector sets the same itself (§9.6) |
| `deepstorage.s3.enabled` | `false` | Serve the S3 API; requires the key pair, or startup fails |
| `deepstorage.s3.access-key` / `secret-key` | none | The single SigV4 credential |
| `deepstorage.s3.port` | `9000` | The S3 connector; `0` picks a free port |
| `deepstorage.s3.bucket` | `deepstorage` | Validated against S3 naming rules |
| `deepstorage.s3.region` | `us-east-1` | What GetBucketLocation reports; signatures use whatever region the client signed for |
| `deepstorage.s3.max-clock-skew` | `15m` | |

Boot 4 note: HTTP client properties are `spring.http.clients.*` (**plural**); the Boot 3.5
singular `spring.http.client.*` no longer exists. Not used here — the client is built in code.

---

## 13. Operational notes

- **Run exactly one chunk-service instance.** Now enforced rather than merely documented: RocksDB
  holds an exclusive lock on its directory, so a second instance on the same storage root exits at
  startup with a message naming the cause. data-service scales freely.
- **Restart is safe.** Objects and reference counts are recovered; the log line on startup reports
  how many of each. `scripts/durability.sh` is the check.
- **Back up `blobs/` and `metadata/` together, and be aware they are not snapshot-consistent
  unless writes are quiesced.** Metadata referencing a blob that a backup missed is unreadable;
  a blob with no metadata is merely wasted space.
- **Capacity:** each object costs one metadata entry plus one refcount entry per distinct chunk.
  Disk is `unique chunks × chunk-size`, so dedup gain rises with duplicate content.
- **Sizing memory:** budget ~200 MiB per process for the JVM and Spring (measured committed, idle
  or busy), plus `threads.max × chunk-size` for upload buffers (128 MiB at the defaults). Live
  heap stays at ~15 MiB whatever the object size. On macOS, size from `phys_footprint` or NMT, not
  `ps` RSS.
- **Reclaiming space** happens synchronously on overwrite and delete. A blob leaked by a crash
  between its write and its commit, or by an unlink that failed (logged at ERROR), is reclaimed by
  the next orphan sweep (§8.5) — hourly, or on demand with
  `curl -X POST localhost:8081/internal/maintenance/sweep`. A sweep that logs "metadata holds no
  objects but blobs exist" has refused to run: check `deepstorage.metadata.directory` before
  removing anything by hand.
- **Metadata size** is roughly 32 bytes per chunk plus a small per-object header, so ~8 KB per
  GiB of stored data at the 4 MiB chunk size. The 2 GiB proof measured 228 KB.
