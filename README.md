# DeepStorage

Chunked object storage on Spring Boot. An upload is split into fixed-size chunks, each stored
once under the hash of its content; an object is metadata plus an ordered list of chunk hashes.

Milestone 1 is a working closed loop: upload an object, read the identical bytes back, inspect
its metadata, list by prefix, delete it and have unreferenced chunks reclaimed.

## Services

| Module | Port | Responsibility |
|---|---|---|
| `data-service` | 8080, 9000 | Public API: the native one on 8080 and, when enabled, the S3-compatible one on 9000. Validates, streams the body through, forwards errors. Stateless. |
| `chunk-service` | 8081 | Chunking, blob storage, and the persistent metadata KV (RocksDB). The only process that touches disk. |
| `common` | — | The wire DTOs and key validation both share. |

```
        PUT /objects/{key}              PUT /internal/objects?key=
client ──────────────────► data-service ──────────────────────► chunk-service
        GET /objects/{key}    (:8080)                              (:8081)
                                                                     │
                                          Chunker ── BlobStore ── MetadataStore
                                        (4 MiB fixed)  (./data)   (RocksDB, ./data/metadata)
```

Neither process ever holds a whole object in memory. A 2 GiB upload flows
client → data-service → chunk-service → disk as a stream; see *Verifying* below for the test
that proves it.

## Running

Requires JDK 25. Maven comes from the wrapper.

```bash
./mvnw package

# terminal 1
java -jar chunk-service/target/chunk-service-*.jar --deepstorage.storage.root=/tmp/ds

# terminal 2
java -jar data-service/target/data-service-*.jar
```

## API

| Method | Path | Notes |
|---|---|---|
| `PUT` | `/objects/{key}` | Raw body. `201` + `ObjectSummary`. Overwrites. |
| `GET` | `/objects/{key}` | Bytes, with `Content-Type`, `Content-Length`, `ETag`, `Accept-Ranges: bytes` |
| `GET` + `Range: bytes=a-b` | `/objects/{key}` | `206` with `Content-Range`; `416` past the end. `a-`, `-n` and `If-Range` work; several ranges get the whole object |
| `HEAD` | `/objects/{key}` | Headers only |
| `DELETE` | `/objects/{key}` | `204`, or `404` if absent |
| `GET` | `/objects?prefix=&limit=` | `ListObjectsResponse` |
| `POST` | `/objects/{key}?uploads` | Starts a multipart upload. `201` + `{uploadId, …}`. The request's `Content-Type` becomes the object's |
| `PUT` | `/objects/{key}?uploadId=&partNumber=` | Raw body, one part (1–10,000). `200` + the part's `ETag`. Re-sending a part replaces it |
| `GET` | `/objects/{key}?uploadId=` | The parts stored so far, in order, for resuming |
| `POST` | `/objects/{key}?uploadId=` | Completes: JSON `{"parts":[{"partNumber":1,"etag":"…"},…]}`, ascending. `201` + `ObjectSummary` |
| `DELETE` | `/objects/{key}?uploadId=` | Aborts: discards the upload and its parts. `204` |

Keys may contain `/`, and may end with one: `photos/` is a folder marker, the empty object S3
clients create for a folder. The `ETag` is the SHA-256 of the whole object, as `"sha256:<hex>"`, except
for an object assembled from a multipart upload (see below). Errors are RFC 9457 problem
documents, forwarded from storage unchanged.

```bash
# Upload with -T (streams from disk). Never use curl -d: that sends a form encoding, which
# Tomcat parses into request parameters, leaving the handler an empty body. The API rejects
# form content types with 415 rather than silently storing nothing.
curl -X PUT -T report.bin -H 'Content-Type: application/octet-stream' \
     http://localhost:8080/objects/docs/report.bin

curl -o out.bin http://localhost:8080/objects/docs/report.bin
curl -I         http://localhost:8080/objects/docs/report.bin
curl            'http://localhost:8080/objects?prefix=docs/'
curl -X DELETE  http://localhost:8080/objects/docs/report.bin
```

### Multipart uploads

For large objects over unreliable links. Each part is stored durably as soon as its `PUT`
returns, so a failed part is retried on its own, parts can go up in parallel, and an upload
survives a restart of either service. A client that loses track asks which parts are stored.

```bash
id=$(curl -sS -X POST -H 'Content-Type: video/mp4' \
          'http://localhost:8080/objects/media/movie.mp4?uploads' | jq -r .uploadId)
split -b 64m movie.mp4 part.                        # part.aa, part.ab, ...
n=0; for f in part.*; do n=$((n+1))
  curl -sS -X PUT -T "$f" -H 'Content-Type: application/octet-stream' \
       "http://localhost:8080/objects/media/movie.mp4?uploadId=$id&partNumber=$n" | jq -c '{partNumber, etag}'
done | jq -s '{parts: .}' > parts.json
curl -sS -X POST -H 'Content-Type: application/json' --data-binary @parts.json \
     "http://localhost:8080/objects/media/movie.mp4?uploadId=$id"
```

- **Completing** names each part with the ETag its upload returned (bare hex, or the `ETag` header
  as sent). A part re-uploaded since, by a retry the client lost track of, fails the completion
  with `400` rather than being included unseen. Stored parts left out of the list are discarded.
- **The object's ETag** is `"sha256:<hex>-<parts>"`, where `<hex>` is the SHA-256 over the parts'
  raw SHA-256 digests in order: the same scheme S3 uses with MD5. It does not equal `sha256sum`
  of the object; hashing the object's own bytes would mean reading all of them back at completion.
- **Abandoned uploads** keep their parts' space until no part has been stored for
  `deepstorage.multipart.expire-after` (7 days), then are aborted automatically.
- An upload id is found only under the key it was started for; anything else is `404`.

## S3-compatible API

data-service can also speak S3, on a port of its own, so S3 tools (S3 Browser, Cyberduck, rclone,
the AWS CLI and SDKs) can use the store. It is one bucket, and the bucket is the whole store: an
object uploaded through S3 is the same object under `/objects/`, and the reverse.

```bash
java -jar data-service/target/data-service-*.jar --deepstorage.s3.enabled=true \
     --deepstorage.s3.access-key=mykey --deepstorage.s3.secret-key=mysecret
```

In the client: endpoint `http://<host>:9000`, the key pair above, bucket `deepstorage`, region
`us-east-1`. Path-style addressing (`/deepstorage/key`) always works; virtual-hosted style
(`deepstorage.<host>`) works when that name resolves to the server.

| Supported | Notes |
|---|---|
| ListBuckets, HeadBucket, GetBucketLocation, GetBucketVersioning | Versioning is always off |
| ListObjects (v1) and ListObjectsV2 | `prefix`, `delimiter` (folders), `max-keys` up to 1000, paging, `encoding-type=url` |
| PutObject | Signed or unsigned payloads, `aws-chunked` streaming bodies, `Content-MD5` and `x-amz-checksum-*` all verified before the object is stored. `If-None-Match: *` (create only) and `If-Match` |
| Multipart upload: Create, UploadPart, ListParts, Complete, Abort | Clients' default settings work. Parts are verified like PutObject bodies; no minimum part size. Same uploads as the native API's |
| GetObject, HeadObject | Ranges, `If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since` |
| DeleteObject, DeleteObjects | Deleting a missing key succeeds, as in S3 |

- **Authentication** is AWS Signature Version 4, checked on every request, with requests more than
  15 minutes from the server's clock refused. SigV2 and presigned URLs are refused.
- **ETags** are the MD5 of the object, as S3 clients expect, for anything uploaded from this
  version on. Objects stored earlier have no MD5 and show their SHA-256 instead (64 hex
  characters, so no client mistakes it for an MD5). Multipart objects
  show S3's `"<md5 of the parts' MD5s>-N"`.
- **Not implemented, answered `501 NotImplemented`:** CopyObject and UploadPartCopy (so rename
  and move), ListMultipartUploads, ACLs, tagging, versions, presigned URLs, and every other bucket
  configuration API. Objects are not limited in size.
- User metadata (`x-amz-meta-*`) and `Content-Encoding` are not stored.
- Plain HTTP only, like the rest of the service: put TLS in front if the network is not trusted,
  because SigV4 protects requests from tampering, not from being read.

## Configuration

| Property | Default | |
|---|---|---|
| `deepstorage.storage.root` | `./data` | chunk-service: holds `blobs/`, `tmp/` and `layout.properties` |
| `deepstorage.storage.chunking` | recorded; `content-defined` for a new store | chunk-service: `content-defined` (FastCDC; `chunk-size` is then the maximum and must be a power of two) or `fixed`. See *Store layout* |
| `deepstorage.storage.chunk-size` | recorded; `4MB` for a new store | chunk-service |
| `deepstorage.storage.allow-layout-change` | `false` | chunk-service: let a set `chunking` or `chunk-size` replace the recorded one |
| `deepstorage.metadata.engine` | `rocksdb` | chunk-service: `rocksdb` (persistent) or `memory` (lost on restart) |
| `deepstorage.metadata.directory` | `<storage root>/metadata` | chunk-service |
| `deepstorage.metadata.sync-writes` | `true` | chunk-service: fsync each metadata write before acknowledging it |
| `deepstorage.sweep.enabled` | `true` | chunk-service: periodic orphan sweep (never runs with the in-memory engine) |
| `deepstorage.sweep.interval` / `initial-delay` | `1h` / `5m` | chunk-service: delay between sweeps, and before the first |
| `deepstorage.sweep.staging-grace` | `15m` | chunk-service: staging files younger than this may belong to a write in progress |
| `deepstorage.scrub.enabled` / `interval` / `initial-delay` | `true` / `24h` / `1h` | chunk-service: integrity scrub of every committed blob |
| `deepstorage.scrub.max-read-rate` | `64MB` | chunk-service: ceiling on the scrub's reads per second; `0` for none |
| `deepstorage.multipart.expire-after` | `7d` | chunk-service: abort an upload once no part has been stored for this long |
| `deepstorage.multipart.reap-interval` / `reap-initial-delay` | `1h` / `10m` | chunk-service: delay between expiry passes, and before the first |
| `deepstorage.chunk-service.base-url` | `http://localhost:8081` | data-service |
| `deepstorage.s3.enabled` | `false` | data-service: serve the S3-compatible API; needs the key pair |
| `deepstorage.s3.access-key` / `secret-key` | none | data-service: the one credential S3 requests are signed with |
| `deepstorage.s3.port` | `9000` | data-service: the S3 API's own port |
| `deepstorage.s3.bucket` | `deepstorage` | data-service: the single bucket's name |
| `deepstorage.s3.region` | `us-east-1` | data-service: what GetBucketLocation reports |
| `deepstorage.s3.max-clock-skew` | `15m` | data-service: how far a request's signing time may be from the server's clock |
| `server.tomcat.threads.max` | `32` (chunk-service) | One chunk-size buffer per in-flight upload thread, so worst-case upload buffers are `threads.max × chunk-size` |

### Store layout

Uploads only deduplicate against content chunked the same way, so a store records its `chunking`
and `chunk-size` in `<root>/layout.properties` when it is created, and every start reads them back:

- **Leave both unset** and the recorded values are used. That is the normal case.
- **Set one that differs** and chunk-service refuses to start, naming both layouts. Stored objects
  would still read, since each object's chunk list is stored with it, but new uploads would stop
  sharing chunks with them, and the store would just grow faster without any error.
- **Switch deliberately** with `deepstorage.storage.allow-layout-change=true`. The new layout is
  recorded, and only new uploads use it.
- **New stores** are `content-defined` at 4 MiB. A store from before layouts were recorded (it
  holds data but has no `layout.properties`) is recorded as `fixed`, the only default it could
  have had, unless `chunking` is set.

## Verifying

```bash
./mvnw verify                      # 514 unit, slice, and integration tests
scripts/e2e.sh                     # 89 checks against two running services
scripts/s3.sh                      # 76 checks of the S3 API with boto3, the AWS SDK for Python
scripts/durability.sh              # 35 checks: metadata, the store layout and a multipart upload survive a restart; a kill -9 mid-upload is swept clean
scripts/memory.sh                  # 5 checks: 3 GiB through 256 MiB heaps leaves < 64 MiB live heap
```

`scripts/durability.sh` restarts chunk-service mid-run, so unlike the others it manages that
process itself; data-service must already be up. The sharp check in it is not that the objects
come back but that the *reference counts* do — if counts were lost and rebuilt as 1, deleting one
of two objects sharing a chunk would unlink a blob the other still needs.

`scripts/s3.sh` needs data-service started with the S3 API on (`--deepstorage.s3.enabled=true
--deepstorage.s3.access-key=testkey --deepstorage.s3.secret-key=testsecret`), and installs boto3
into a virtualenv under `$TMPDIR` on first use, which needs network access.

`scripts/e2e.sh` counts blobs at fixed 4 MiB offsets, so start chunk-service on a fresh root
with `--deepstorage.storage.chunking=fixed`; it refuses to run against a content-defined store.
It covers the round trip, deterministic chunking, dedup, empty objects,
overwrite, listing, error shapes, container URI handling, and blob reclamation. It counts blob
files on disk, so pass the storage root if it is not `/tmp/ds-e2e`:
`scripts/e2e.sh http://localhost:8080 /tmp/ds`.

**The streaming proof.** `scripts/memory.sh` starts both services with `-Xmx256m`, pushes a
2 GiB and a 1 GiB object through them, and checks each process retains less than 64 MiB of heap
afterwards. Anything that buffers the body — a stray `RestClient` interceptor, an
`InputStreamResource` mistake, a `byte[]` that accumulates — fails here and nowhere else.

| Measure (after 3 GiB through both, `-Xmx256m`) | chunk-service | data-service |
|---|---|---|
| **Live heap** — heap in use after a full GC | **13 MiB** | **15 MiB** |
| Heap in use, garbage included | 24–33 MiB | 18–62 MiB |
| JVM committed (NMT: heap, GC, metaspace, code…) | 172–186 MiB | 173–198 MiB |
| macOS `phys_footprint` | 165–178 MiB | 167–168 MiB |

The **live heap** is the streaming property: it does not grow with object size. Total memory is
dominated by fixed JVM and Spring overhead: chunk-service commits about 170 MiB *before any
traffic*, of which G1's own structures are about 50 MiB, metaspace 30 MiB and compiled code
18 MiB. Budget roughly 200 MiB per process plus `threads.max × chunk-size` of upload buffers.
Serial GC was tried and commits more (about 350 MiB) for the same throughput.

**Do not quote `ps` RSS on macOS.** It excludes pages the kernel has compressed, so under memory
pressure it reads far below real use. The "23 MiB resident" this README used to report was that
artifact: the same build measures about 170 MiB committed at idle, and one run here read 91 MiB
RSS against 186 MiB committed. `phys_footprint` counts compressed pages; NMT counts what the JVM
committed.

### Metadata durability, and what it costs

`sync-writes: true` fsyncs each metadata write, so a `201` can never outlive the metadata it
reports: the blob is already fsynced before its rename, so the whole write path is durable before
the response is sent.

Ingest pays **one metadata fsync per object**, not per chunk. The pins an upload takes on its
chunks as it goes are held in memory — they only have to outlive the request, and no request
outlives the process — and the commit turns them into durable references in the same atomic
write that installs the object. Downloads pin in memory too, so they write nothing at all.
Measured against the store directly, the metadata cost of a 512-chunk (2 GiB) ingest fell from
~1.4 s (513 fsyncs) to ~5 ms (one). See [docs/LLD.md](docs/LLD.md) §6 for why the pins stay
visible to concurrent deletes even though they are never persisted.

Blobs are fsynced too, but **only when they are new**. A chunk whose blob is already stored with
the right length is not rewritten, so duplicate content costs a `stat` rather than a write and a
full device flush per 4 MiB. A blob of the wrong length is rewritten, which repairs truncation.
Measured A/B against the previous build, three rounds each: the all-zeros 2 GiB upload went from
5.3–10.7 s to a steady 2.55 s, and re-uploading 1 GiB of random content under a new key from
3.7–6.6 s to 1.25–1.38 s.

New blobs are **pipelined**. Each is written to a staging file on the upload thread, and then
fsynced and renamed into place on a background thread while the next chunk is still arriving; the
commit waits for every one, so a `201` still never outlives its data. JDK 25's `force(true)` on
macOS is a full drive-cache flush (~5 ms per 4 MiB), so this is the expensive step being hidden.
Measured through both services on 256 MiB of new content: fixed chunking 0.78–0.79 s → 0.42 s,
content-defined 0.97–1.02 s → 0.59–0.62 s, close to the measured ceiling with fsync removed
entirely. On a heavily loaded machine (load average 5–8 on 8 cores) the gain shrinks, but it was
never slower.

## Documentation

| Document | Contents |
|---|---|
| [CHANGELOG.md](CHANGELOG.md) | What each commit delivered, and the ordered next steps |
| [docs/HLD.md](docs/HLD.md) | System context, components, data model, request flows, technology rationale, scaling envelope, roadmap |
| [docs/LLD.md](docs/LLD.md) | Interface contracts, algorithms, concurrency and locking, failure matrix, streaming transport details, test strategy, configuration and operational notes |

## Design notes

Three decisions carry most of the correctness, and each has a regression test named after it.

**The chunker uses `readNBytes`, not `read`.** `read` may return fewer bytes than requested
while the stream is still open, and over HTTP it routinely does. Sizing chunks by whatever
`read` returned would make boundaries depend on network packetisation, so the same content
uploaded twice would hash differently and dedup would silently stop working. `readNBytes`
blocks until the buffer is full or EOF, so boundaries depend only on byte offset.

**Chunks are pinned before their blobs are written, counted per occurrence.** A reference count
is the number of chunk-list occurrences across committed objects plus the number held by
in-flight operations, so zero means nothing can reach the blob. Retaining before writing is
what makes an overwrite safe: `[A,B,C]` → `[A,B,D]` re-retains A and B before releasing the old
list, so they go 1→2→1 and never touch zero. Releasing the old list first would unlink blobs the
new object needs. Counting occurrences rather than distinct hashes is what makes a repeated
chunk correct — 12 MiB of zeros is three references to one blob.

**One lock per mutation, no I/O inside it.** Object metadata and reference counts change
together, so a single `ReentrantReadWriteLock` guards both maps and the store returns the hashes
that reached zero instead of unlinking them itself. That keeps file I/O out of the critical
section and leaves the KV store a pure data structure — the seam a RocksDB `WriteBatch` will
occupy.

Reads pin too: a download opens blobs lazily, so without a pin a concurrent delete could unlink
chunk 7 after `Content-Length` had already been sent.

## Known limits

- **chunk-service must run as a single instance.** RocksDB is embedded and holds an exclusive
  lock on its directory, so a second instance pointed at the same storage root fails to start
  rather than corrupting anything — the constraint is enforced, not just documented. Sharing the
  storage tier needs a networked metadata service or key-space sharding. data-service scales
  freely.
- **Every new blob still gets its own full fsync**, overlapped with the upload but not avoided,
  so uploading new content pays for durability per distinct new chunk. Duplicates and metadata
  cost no extra fsync.
- **Orphans from a crash are reclaimed by a sweep, not immediately.** A crash between writing a
  blob and committing its object leaves the blob on disk until the next orphan sweep (hourly by
  default, or `POST /internal/maintenance/sweep` on chunk-service). The sweep refuses to run if
  the metadata store is empty while blobs exist, since that usually means a misconfigured metadata
  directory; such blobs need removing by hand.
- **Reads verify chunks, but cannot un-send them.** Every chunk a download reads in full is
  hashed as it streams; a mismatch aborts the response (the client sees a body shorter than its
  `Content-Length`) and moves the blob to `<root>/quarantine/`, so the next upload of that content
  repairs it. Until then, objects using that chunk fail to read. The first and last chunk of a
  range, when the range covers them only partly, are sent unverified.
- **A daily integrity scrub finds damage before anyone reads it.** It re-hashes every committed
  blob (throttled to 64 MiB/s by default), quarantines corrupt ones, reports missing ones, and names
  the objects to re-upload. Run it now with `curl -X POST localhost:8081/internal/maintenance/scrub`.
  A missing blob can only be reported, not restored: there is no second copy to restore it from.
- No authentication on the native API (the S3 API requires SigV4), no replication. Only single byte ranges are served as
  `206`; a multi-range request gets the whole object.
- **New stores use content-defined chunking**, so an edited object re-chunks only around the
  edit. A store from before layouts were recorded stays on fixed chunking (see *Store layout*):

  | 256 MiB object, then a copy with 1 byte inserted at offset 1000 | `fixed` | `content-defined` |
  |---|---|---|
  | Blobs for the original | 64 | 113 |
  | **Blobs the edited copy added** | **65** (all new) | **1** |
  | Upload of 256 MiB of new content, through both services | 0.42 s | 0.59–0.62 s |
  | Download of 1 GiB | same | same |

  The trade-off is more, smaller chunks (average ~2.3 MiB at a 4 MiB maximum), so uploads of new
  content are ~40% slower than fixed: partly the extra fsyncs, partly the scan itself (~1.6 GiB/s).
  That is still faster than fixed chunking was before blob fsyncs were pipelined. For a store of
  content that is written once and never edited, `fixed` is the faster choice. Set it when
  creating the store; changing it later is refused unless `allow-layout-change` is set.
- The servlet container normalises the request path before any application code runs, and its
  rules are the ones that apply: Tomcat rejects `//` and `%2F` in a path with 400, and resolves
  `.` and `..` segments away, so `PUT /objects/a/../b` stores key `b`. Send canonical keys. Key
  validation still rejects empty keys, empty and dot segments, control characters, and keys over
  1024 UTF-8 bytes — it is what guards the internal hop, where the key is a query parameter.
- A crash immediately after a blob's atomic rename can lose the directory entry: Java has no
  portable parent-directory fsync. Worth fixing alongside metadata durability, not before.
