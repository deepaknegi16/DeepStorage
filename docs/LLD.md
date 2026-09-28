# DeepStorage — Low Level Design

**Status:** Milestone 1 implemented and verified · **Version:** 0.1.0-SNAPSHOT · **Last updated:** 2026-09-28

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
│       ├── ObjectKeys            normalise / validate; pure
│       └── InternalHeaders       header name constants for the internal hop
├── chunk-service/                Spring Boot app, :8081
│   └── com.deepstorage.chunk
│       ├── config/               StorageProperties, StorageConfig
│       ├── chunk/                ChunkSink, Chunker, FixedSizeChunker
│       ├── blob/                 BlobStore, FileSystemBlobStore
│       ├── metadata/             MetadataStore, InMemoryMetadataStore
│       ├── service/              ObjectStorageService, ObjectReadHandle
│       └── web/                  InternalObjectController, ApiExceptionHandler,
│                                 ObjectNotFoundException
├── data-service/                 Spring Boot app, :8080
│   └── com.deepstorage.data
│       ├── config/               DeepStorageProperties, ChunkServiceClientConfig
│       ├── client/               ChunkServiceClient, UpstreamProblemException
│       └── web/                  ObjectController, ApiExceptionHandler
└── scripts/e2e.sh
```

`common` declares no `spring-boot-maven-plugin`; the parent holds it only in
`<pluginManagement>`, so `common` stays a plain jar while each service opts in and produces a
boot jar.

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
    void put(String hash, byte[] buf, int off, int len) throws IOException;  // idempotent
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
    ListPage list(String prefix, int limit);

    void retain(String hash);                            // rc++ (ingest, per chunk discovered)
    List<String> release(List<String> hashes);           // rc-- per occurrence → orphans
    List<String> commit(ObjectMetadata metadata);        // install; release PREVIOUS list → orphans
    Optional<DeleteResult> delete(String key);
}
```

Two design points:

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

---

## 4. `FileSystemBlobStore`

Layout under `deepstorage.storage.root`:

```
<root>/blobs/ab/cd/abcd…<64 hex>     one file per chunk
<root>/tmp/<hash>.<uuid>.tmp         write staging
```

`put` sequence:

1. `FileChannel.open(tmp, CREATE_NEW, WRITE)`, write the slice, **`force(true)`**.
2. `Files.createDirectories(target.getParent())`.
3. `Files.move(tmp, target, REPLACE_EXISTING, ATOMIC_MOVE)`.
4. `finally` → `Files.deleteIfExists(tmp)` (only present if step 1 or 3 threw).

Why each detail:

- **Staging under the same root**, not the system temp directory: `ATOMIC_MOVE` only works within
  one filesystem, and `/tmp` is frequently a different one.
- **Atomic rename** means a reader never observes a partially-written blob, so a hash always
  addresses content that matches it.
- **`REPLACE_EXISTING`** makes a concurrent write of the same hash harmless — both writers
  produced byte-identical content, so whichever rename lands last is still correct.
- **Always write, never skip on `exists()`** — `put` becomes idempotent and self-healing for a
  few hundred microseconds of redundant I/O.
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
private final Map<String, Integer> chunkRefs = new TreeMap<>();   // invariant: every value ≥ 1
private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
```

**`TreeMap`, not `HashMap`** — prefix listings become an ordered range scan (`tailMap(prefix)`,
breaking at the first non-match), so cost is proportional to matches rather than to store size,
and results come out sorted. That is also the shape a RocksDB iterator gives, so the listing
semantics survive the swap.

**One `ReentrantReadWriteLock` guards both maps.** A `ConcurrentHashMap` per map would not be
enough: every mutation touches both. Write lock: `retain`, `release`, `commit`, `delete`,
`getAndRetain`. Read lock: `get`, `list`, and the test-visible accessors.

### `releaseLocked` — the reclamation rule

```java
for (String hash : hashes) {
    Integer current = chunkRefs.get(hash);
    if (current == null) throw new IllegalStateException("retain/release unbalanced: " + hash);
    if (current == 1) { chunkRefs.remove(hash); orphaned.add(hash); }   // no zero-valued entries
    else              { chunkRefs.put(hash, current - 1); }
}
```

Iterating the list means a hash appearing twice is released twice — occurrence symmetry (HLD
§6.2). Underflow **throws** rather than drifting: a store that quietly loses count would report
live blobs as reclaimable. Call sites that unwind a failed upload guard the throw so it cannot
mask an original error (§6.2 below).

### `commit`

```java
ObjectMetadata previous = objects.put(metadata.key(), metadata);
return previous == null ? List.of() : releaseLocked(previous.chunkHashes());
```

It deliberately does **not** release the new object's chunks — those retains, taken during
ingest, *become* its committed references.

### Refcount state, worked

`[A,B,C]` overwritten with `[A,B,D]`:

| Step | rc[A] | rc[B] | rc[C] | rc[D] | Orphans |
|---|---|---|---|---|---|
| committed `[A,B,C]` | 1 | 1 | 1 | – | |
| ingest retains A, B, D | 2 | 2 | 1 | 1 | |
| blobs written | 2 | 2 | 1 | 1 | |
| `commit` releases `[A,B,C]` | **1** | **1** | **0** | 1 | `[C]` |

A and B go 1→2→1 and never touch zero. Under the naive "release old first" ordering they would
hit zero and blobs A and B would be unlinked while the new object referenced them.

**Tests:** `overwriteKeepsSharedChunks` is the named guard for that row. Plus repeated-hash
release, unbalanced-release throwing, cross-object sharing, empty-object commit, listing
semantics, and `invariantHoldsUnderConcurrentMutation` — 16 threads × 400 mixed ops over a
5-hash pool, then asserting `rc[h]` equals surviving chunk-list occurrences for every `h`.

---

## 6. `ObjectStorageService`

### 6.1 Ingest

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
        blobs.put(hash, buf, off, len);
    });
    ObjectMetadata stored = new ObjectMetadata(key, size,
            hex.formatHex(objectDigest.digest()), contentType, Instant.now(clock), retained);
    unlinkOrphans(metadata.commit(stored));
    committed = true;
    return stored;
} finally {
    if (!committed) unwind(key, retained);
}
```

Three things worth naming:

- **Both digests are locals.** A shared `MessageDigest` field would be mutated by every
  concurrent upload at once, producing hashes belonging to no object in particular. `digest()`
  resets the instance, so the per-chunk digest starts clean each time.
- **`retain` precedes `blobs.put`.** This is HLD §6.2 in code.
- **The unwind is in a `finally`.** Retain-first makes it exact: the chunks written so far are
  pinned, so releasing precisely those pins identifies precisely the blobs to reclaim.

### 6.2 Failure handling

| Failure | Behaviour |
|---|---|
| Client disconnects mid-upload | `chunk` throws `IOException`; unwind releases pins, unlinks orphans; no metadata entry. Previous version of the key stays intact |
| `blobs.put` fails | Same path |
| `commit` throws | Same path — nothing was installed |
| `unwind` itself throws | Caught and logged at ERROR. It runs while an exception is already propagating; letting a second escape would replace the original cause |
| `unlinkOrphans` fails | Logged at ERROR, request still succeeds. Metadata has already forgotten the chunk, so nothing can reach it — this leaks disk space but corrupts nothing |

**Tests:** `failedUploadLeavesNothingBehind`, `failedOverwriteLeavesPreviousVersionIntact`,
`failedUploadSharingChunksWithALiveObject` (the unwind must drop only its *own* references).

### 6.3 Reads — `ObjectReadHandle`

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

---

## 7. HTTP layer

### 7.1 Public API (data-service)

| Method | Path | Success | Notes |
|---|---|---|---|
| `PUT` | `/objects/{*key}` | `201` + `ObjectSummary` | Raw body; overwrites |
| `GET` | `/objects/{*key}` | `200` + bytes | `Content-Type`, `Content-Length`, `ETag`, `Last-Modified` |
| `HEAD` | `/objects/{*key}` | `200`, no body | Own mapping |
| `DELETE` | `/objects/{*key}` | `204` | `404` if absent |
| `GET` | `/objects?prefix=&limit=` | `200` + `ListObjectsResponse` | `limit` default 1000 |

Four routing details that each have a failure mode:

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
  success. This is also why `curl -d` must never be used against this API.

### 7.2 Internal API (chunk-service)

Same verbs under `/internal/objects`, with the key as a **query parameter**
(`?key=<urlencoded>`) rather than in the path. On this hop we control both ends, and a query
parameter avoids container path handling entirely — no encoded-slash rejection, no normalisation
— for keys that are perfectly legal objects. The object's own content type travels in
`X-DeepStorage-Object-Content-Type`, because `Content-Type` on that request describes the body
(always `application/octet-stream`).

### 7.3 Key validation — `ObjectKeys`

Rejects: empty; over 1024 UTF-8 **bytes** (not chars); control characters (`< 0x20`,
`0x7F–0x9F`); empty segments (`//`, trailing `/`); `.` and `..` segments.

**What actually happens for path-based keys.** The servlet container normalises the request path
before any application code runs, and its rules are the ones that apply. Measured on Tomcat
11.0.24:

| Request | Result |
|---|---|
| `/objects/a//b` | **400** — Tomcat rejects the empty segment |
| `/objects/a%2Fb` | **400** — Tomcat rejects the encoded slash |
| `/objects/a/./b` | **201**, stored as `a/b` — normalised away |
| `/objects/a/../b` | **201**, stored as `b` — resolved away |
| `/objects/trailing/` | **400** — reaches `ObjectKeys` and is rejected |

So the dot-segment rules never fire for path keys. They still matter: they guard the internal
hop, where the key is a query parameter and no normalisation applies (verified — chunk-service
returns 400 for `a//b`, `a/./b`, and `a/../b` as query values). There is no traversal risk either
way, because blobs are addressed by hash and never by key.

> **MockMvc is not a faithful stand-in for Tomcat here.** MockMvc collapses `//` and *preserves*
> `/../`; Tomcat does the opposite. These assertions therefore live in `scripts/e2e.sh` against a
> running server, and the slice test covers only container-independent cases. This was found by
> running the service, not by reading the code.

### 7.4 Error model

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

## 8. Streaming transport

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

## 9. Test strategy

| Suite | Count | What it pins |
|---|---|---|
| `ObjectKeysTest` | 21 | Leading-slash strip, dot/empty segments, control chars, UTF-8 byte cap, Unicode pass-through |
| `FixedSizeChunkerTest` | 21 | Boundary determinism across read granularities (the `readNBytes` guard), empty stream, buffer reuse, reassembly |
| `FileSystemBlobStoreTest` | 11 | Fan-out path, offset/length slicing, idempotent `put`, re-create after delete, no stray temp files, malformed-hash rejection, 8-thread concurrent `put` |
| `InMemoryMetadataStoreTest` | 29 | **Overwrite orphan set**, occurrence symmetry, unbalanced release, `getAndRetain` pinning, listing semantics, 16-thread refcount invariant |
| `ObjectStorageServiceTest` | 17 | Real chunker + blob store + KV together: round trip, dedup, empty object, overwrite sharing, read-vs-delete, three unwind scenarios |
| `InternalObjectControllerIntegrationTest` | 11 | Real HTTP: chunked vs fixed-length framing equivalence, `Content-Length` presence, problem+json, invalid keys |
| `ObjectControllerTest` | 14 | Routing, key capture, HEAD not downloading, route precedence, error forwarding |
| **Total automated** | **124** | |
| `scripts/e2e.sh` | 42 checks | Both services live: round trip, dedup, reclamation to zero blobs, container URI handling |

Two deliberate choices about *how* these test:

- **The integration test drives `java.net.http.HttpClient`, not a Spring test client**, because
  two of the properties under test are about the wire: that `BodyPublishers.ofInputStream`
  (chunked) and `ofByteArray` (fixed-length) produce an identical stored object, and that the
  download declares a real length.
- **`ObjectStorageServiceTest` uses the real collaborators, not mocks.** The behaviour worth
  testing is the *ordering* between chunker, blob store, and KV — which stubs would hide.

### The streaming proof

```bash
java -Xmx256m -XX:+ExitOnOutOfMemoryError -jar chunk-service/target/chunk-service-*.jar \
     --deepstorage.storage.root=/tmp/ds-mem &
java -Xmx256m -XX:+ExitOnOutOfMemoryError -jar data-service/target/data-service-*.jar &
dd if=/dev/zero of=/tmp/big.bin bs=1m count=2048
curl -X PUT -T /tmp/big.bin -H 'Content-Type: application/octet-stream' \
     http://localhost:8080/objects/big.bin
curl -o /tmp/big.out http://localhost:8080/objects/big.bin && cmp /tmp/big.bin /tmp/big.out
```

Measured 2026-09-28: **2 GiB up in 8.65 s, down in 5.68 s, byte-identical, RSS 23 MiB per
process, zero OOM events.** A stray interceptor, an `InputStreamResource` mistake, or any
accumulating `byte[]` fails here and nowhere else — no unit test can catch it.

The all-zeros fixture also collapses 512 chunks to a single blob with refcount 512, which
`DELETE` reclaims — dedup and occurrence counting at a scale the unit tests do not reach.

---

## 10. Configuration reference

### chunk-service

| Property | Default | Notes |
|---|---|---|
| `server.port` | `8081` | |
| `deepstorage.storage.root` | `./data` | Holds `blobs/` and `tmp/` |
| `deepstorage.storage.chunk-size` | `4MB` | Spring `DataSize`, binary units. Changing it does not rewrite existing objects — each records its own chunk list, so old objects keep reading correctly |
| `server.tomcat.max-swallow-size` | `-1` | §8 |
| `server.tomcat.threads.max` | `32` | §8 |

### data-service

| Property | Default | Notes |
|---|---|---|
| `server.port` | `8080` | |
| `deepstorage.chunk-service.base-url` | `http://localhost:8081` | Trailing slash trimmed |
| `deepstorage.chunk-service.connect-timeout` | `5s` | TCP connect only — **no read timeout by design** (§8) |
| `server.tomcat.max-swallow-size` | `-1` | |

Boot 4 note: HTTP client properties are `spring.http.clients.*` (**plural**); the Boot 3.5
singular `spring.http.client.*` no longer exists. Not used here — the client is built in code.

---

## 11. Operational notes

- **Run exactly one chunk-service instance.** Metadata and blobs are process-local; a second
  replica serves a disjoint view of storage. data-service scales freely.
- **Restart loses all metadata** and leaves every blob on disk orphaned. Until persistence
  lands, treat a restart as a reset and clear the storage root.
- **Capacity:** each object costs one metadata entry plus one refcount entry per distinct chunk.
  Disk is `unique chunks × chunk-size`, so dedup gain rises with duplicate content.
- **Sizing memory:** `threads.max × chunk-size` for upload buffers, plus metadata. The 2 GiB
  proof shows steady state is ~23 MiB RSS.
- **Reclaiming space** happens synchronously on overwrite and delete. There is no background GC,
  so a leaked blob (logged at ERROR when `unlinkOrphans` fails) stays until manually removed —
  a sweep comparing `blobs/` against the KV is future work, and needs persistence first.
