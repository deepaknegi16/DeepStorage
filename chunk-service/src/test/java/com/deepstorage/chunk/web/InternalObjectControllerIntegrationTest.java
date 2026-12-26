package com.deepstorage.chunk.web;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Drives the running service over real HTTP with {@link HttpClient} rather than a Spring test
 * client, because two of the properties worth checking are about the wire itself: that a
 * chunked-encoding body and a fixed-length body of the same content produce identical stored
 * objects, and that the download carries a real {@code Content-Length}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class InternalObjectControllerIntegrationTest {

    private static final int CHUNK = 64 * 1024;
    private static Path storageRoot;

    @DynamicPropertySource
    static void storage(DynamicPropertyRegistry registry) throws IOException {
        storageRoot = Files.createTempDirectory("deepstorage-it");
        registry.add("deepstorage.storage.root", () -> storageRoot.toString());
        registry.add("deepstorage.storage.chunk-size", () -> CHUNK + "B");
        // The tests reason about chunk boundaries at fixed offsets.
        registry.add("deepstorage.storage.chunking", () -> "fixed");
    }

    @Value("${local.server.port}")
    int port;

    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    // --- helpers -----------------------------------------------------------------------------

    private URI uri(String path, String key) {
        String query = key == null ? "" : "?key=" + URLEncoder.encode(key, StandardCharsets.UTF_8);
        return URI.create("http://localhost:" + port + "/internal/objects" + path + query);
    }

    /** PUT with a known Content-Length. */
    private HttpResponse<String> putFixedLength(String key, byte[] content, String contentType)
            throws Exception {
        return http.send(request(key, HttpRequest.BodyPublishers.ofByteArray(content), contentType),
                HttpResponse.BodyHandlers.ofString());
    }

    /** PUT with no Content-Length, so the JDK client uses chunked transfer-encoding. */
    private HttpResponse<String> putChunked(String key, byte[] content) throws Exception {
        return http.send(request(key,
                        HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(content)), null),
                HttpResponse.BodyHandlers.ofString());
    }

    /**
     * The publisher decides the framing: ofByteArray reports a length and gets Content-Length,
     * ofInputStream reports -1 and gets chunked transfer-encoding.
     */
    private HttpRequest request(String key, HttpRequest.BodyPublisher body, String contentType) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri("", key))
                .header("Content-Type", "application/octet-stream")
                .PUT(body);
        if (contentType != null) {
            builder.header("X-DeepStorage-Object-Content-Type", contentType);
        }
        return builder.build();
    }

    private HttpResponse<byte[]> get(String key) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("", key)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    private HttpResponse<byte[]> head(String key) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("", key)).method("HEAD",
                HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private HttpResponse<String> delete(String key) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("", key)).DELETE().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> list(String query) throws Exception {
        return http.send(HttpRequest.newBuilder(
                        URI.create("http://localhost:" + port + "/internal/objects/list" + query)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private Set<String> blobHashes() throws IOException {
        Path blobs = storageRoot.resolve("blobs");
        try (Stream<Path> files = Files.walk(blobs)) {
            return files.filter(Files::isRegularFile)
                    .map(p -> p.getFileName().toString())
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
        }
    }

    private static byte[] random(int size, long seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        return b;
    }

    private static String sha256Hex(byte[] content) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
    }

    private static String etagOf(HttpResponse<?> response) {
        return response.headers().firstValue("ETag").orElseThrow();
    }

    private void deleteAll(String... keys) throws Exception {
        for (String key : keys) {
            delete(key);
        }
    }

    // --- tests -------------------------------------------------------------------------------

    @Test
    @DisplayName("a multi-chunk object round-trips byte for byte with a real Content-Length")
    void roundTrip() throws Exception {
        String key = "docs/round-trip.bin";
        byte[] content = random(3 * CHUNK + 1, 1);

        HttpResponse<String> put = putFixedLength(key, content, "application/octet-stream");
        assertEquals(201, put.statusCode());
        assertTrue(put.body().contains("\"size\":" + content.length), put.body());

        HttpResponse<byte[]> get = get(key);
        assertEquals(200, get.statusCode());
        assertArrayEqualsWithDigest(content, get.body());
        assertEquals(String.valueOf(content.length),
                get.headers().firstValue("Content-Length").orElseThrow(),
                "the download must declare its length so a client can detect truncation");
        assertEquals("\"sha256:" + sha256Hex(content) + "\"", etagOf(get));

        deleteAll(key);
    }

    /**
     * The end-to-end check that chunk boundaries come from byte offsets, not from however the
     * transport happened to frame the body. If the chunker used read() instead of readNBytes(),
     * the chunked upload would produce a different blob set and a different ETag.
     */
    @Test
    @DisplayName("chunked and fixed-length uploads of the same bytes produce identical storage")
    void framingDoesNotAffectStorage() throws Exception {
        byte[] content = random(3 * CHUNK + 17, 2);

        putFixedLength("fixed.bin", content, "application/octet-stream");
        Set<String> afterFixed = blobHashes();
        String fixedEtag = etagOf(get("fixed.bin"));

        putChunked("chunked.bin", content);

        assertEquals(afterFixed, blobHashes(), "chunked framing must not create different blobs");
        assertEquals(fixedEtag, etagOf(get("chunked.bin")));
        assertArrayEqualsWithDigest(content, get("chunked.bin").body());

        deleteAll("fixed.bin", "chunked.bin");
    }

    @Test
    @DisplayName("identical content under two keys shares one blob set")
    void dedupesAcrossKeys() throws Exception {
        byte[] content = random(2 * CHUNK, 3);

        putFixedLength("copies/one.bin", content, "application/octet-stream");
        Set<String> afterFirst = blobHashes();
        putFixedLength("copies/two.bin", content, "application/octet-stream");

        assertEquals(2, afterFirst.size());
        assertEquals(afterFirst, blobHashes(), "the second upload must add no blobs");

        // Deleting one key leaves the other byte-for-byte intact.
        assertEquals(204, delete("copies/one.bin").statusCode());
        assertEquals(afterFirst, blobHashes());
        assertArrayEqualsWithDigest(content, get("copies/two.bin").body());

        assertEquals(204, delete("copies/two.bin").statusCode());
        assertEquals(Set.of(), blobHashes(), "the last reference going should reclaim every blob");
    }

    @Test
    @DisplayName("overwriting keeps the blobs the new version still shares")
    void overwriteKeepsSharedBlobs() throws Exception {
        byte[] original = random(3 * CHUNK, 4);
        byte[] edited = original.clone();
        edited[2 * CHUNK] = (byte) ~original[2 * CHUNK];   // only the third chunk differs

        putFixedLength("shared.bin", original, "application/octet-stream");
        putFixedLength("report.bin", original, "application/octet-stream");
        Set<String> originalBlobs = blobHashes();

        putFixedLength("report.bin", edited, "application/octet-stream");

        assertArrayEqualsWithDigest(edited, get("report.bin").body());
        assertArrayEqualsWithDigest(original, get("shared.bin").body(),
                "shared.bin must be unaffected by the overwrite of report.bin");
        assertTrue(blobHashes().containsAll(originalBlobs),
                "no blob still referenced by shared.bin may be unlinked");
        assertNotEquals(etagOf(get("report.bin")), etagOf(get("shared.bin")));

        deleteAll("shared.bin", "report.bin");
        assertEquals(Set.of(), blobHashes());
    }

    @Test
    @DisplayName("an empty object works across PUT, GET, HEAD and DELETE")
    void emptyObject() throws Exception {
        String key = "empty.txt";

        assertEquals(201, putFixedLength(key, new byte[0], "text/plain").statusCode());
        assertEquals(Set.of(), blobHashes(), "an empty object must not create a blob");

        HttpResponse<byte[]> get = get(key);
        assertEquals(200, get.statusCode(), "an empty object exists; it is not a 404");
        assertEquals(0, get.body().length);
        assertEquals("0", get.headers().firstValue("Content-Length").orElseThrow());
        assertTrue(get.headers().firstValue("Content-Type").orElseThrow().startsWith("text/plain"));

        HttpResponse<byte[]> head = head(key);
        assertEquals(200, head.statusCode());
        assertEquals("0", head.headers().firstValue("Content-Length").orElseThrow());

        assertEquals(204, delete(key).statusCode());
    }

    @Test
    @DisplayName("HEAD reports metadata and sends no body")
    void headSendsNoBody() throws Exception {
        String key = "head.bin";
        byte[] content = random(2 * CHUNK, 5);
        putFixedLength(key, content, "image/png");

        HttpResponse<byte[]> head = head(key);

        assertEquals(200, head.statusCode());
        assertEquals(0, head.body().length);
        assertEquals(String.valueOf(content.length),
                head.headers().firstValue("Content-Length").orElseThrow());
        assertTrue(head.headers().firstValue("Content-Type").orElseThrow().startsWith("image/png"));
        assertEquals("\"sha256:" + sha256Hex(content) + "\"", etagOf(head));

        deleteAll(key);
    }

    @Test
    @DisplayName("the object's content type survives the round trip")
    void contentTypeIsPreserved() throws Exception {
        putFixedLength("data.csv", "a,b\n1,2\n".getBytes(StandardCharsets.UTF_8), "text/csv;charset=UTF-8");

        assertTrue(get("data.csv").headers().firstValue("Content-Type").orElseThrow()
                .startsWith("text/csv"));

        deleteAll("data.csv");
    }

    @Test
    @DisplayName("an upload without a declared object content type defaults to octet-stream")
    void defaultsContentType() throws Exception {
        putChunked("untyped.bin", random(128, 6));

        assertTrue(get("untyped.bin").headers().firstValue("Content-Type").orElseThrow()
                .startsWith("application/octet-stream"));

        deleteAll("untyped.bin");
    }

    @Test
    @DisplayName("listing is ordered, prefix-exact, and reports truncation")
    void listing() throws Exception {
        byte[] small = random(16, 7);
        for (String key : List.of("docs/a", "docs/a.bin", "docs/b.bin", "docs2/c.bin", "images/d.bin")) {
            putFixedLength(key, small, "application/octet-stream");
        }

        String all = list("?prefix=&limit=100").body();
        assertTrue(all.indexOf("docs/a\"") < all.indexOf("docs/a.bin"), "listings must be ordered: " + all);
        assertTrue(all.contains("\"truncated\":false"), all);

        String docs = list("?prefix=" + URLEncoder.encode("docs/", StandardCharsets.UTF_8) + "&limit=100").body();
        assertTrue(docs.contains("docs/a.bin") && docs.contains("docs/b.bin"), docs);
        assertFalse(docs.contains("docs2/c.bin"), "a prefix must not leak into a sibling prefix: " + docs);
        assertFalse(docs.contains("chunkHashes"), "listings must not expose chunk hashes: " + docs);

        assertTrue(list("?prefix=&limit=2").body().contains("\"truncated\":true"));
        assertEquals(400, list("?prefix=&limit=0").statusCode());

        deleteAll("docs/a", "docs/a.bin", "docs/b.bin", "docs2/c.bin", "images/d.bin");
    }

    @Test
    @DisplayName("a missing key is a 404 problem+json on GET, HEAD and DELETE")
    void missingKey() throws Exception {
        HttpResponse<byte[]> get = get("nope.bin");
        assertEquals(404, get.statusCode());
        assertTrue(get.headers().firstValue("Content-Type").orElseThrow().contains("application/problem+json"),
                get.headers().map().toString());
        assertTrue(new String(get.body(), StandardCharsets.UTF_8).contains("nope.bin"));

        assertEquals(404, head("nope.bin").statusCode());
        assertEquals(404, delete("nope.bin").statusCode());
    }

    @Test
    @DisplayName("a structurally invalid key is rejected with 400 rather than stored")
    void invalidKeyRejected() throws Exception {
        for (String bad : List.of("", "a/../b", "a//b", "trailing//")) {
            assertEquals(400, putFixedLength(bad, new byte[8], "application/octet-stream").statusCode(),
                    "should reject key: " + bad);
        }
    }

    @Test
    @DisplayName("the S3 gateway's contract: MD5 header, If-Range on the MD5 ETag, declared digests, delimiter listing")
    void s3GatewayContract() throws Exception {
        byte[] content = random(2 * CHUNK + 3, 51);
        String md5 = HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(content));
        assertEquals(201, putFixedLength("s3c/dir/a.bin", content, null).statusCode());

        HttpResponse<byte[]> head = head("s3c/dir/a.bin");
        assertEquals(md5, head.headers().firstValue("X-DeepStorage-Content-MD5").orElseThrow());
        HttpResponse<byte[]> range = http.send(HttpRequest.newBuilder(uri("", "s3c/dir/a.bin"))
                .header("Range", "bytes=0-9").header("If-Range", "\"" + md5 + "\"").GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(206, range.statusCode(), "the S3 ETag names the same version as the native one");

        HttpResponse<String> refused = http.send(HttpRequest.newBuilder(uri("", "s3c/dir/b.bin"))
                .header("Content-Type", "application/octet-stream")
                .header("X-DeepStorage-Expected-SHA256", "0".repeat(64))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(content)).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(400, refused.statusCode());
        assertTrue(refused.body().contains("\"algorithm\":\"sha256\""), refused.body());
        assertEquals(404, head("s3c/dir/b.bin").statusCode(), "a refused upload is not stored");

        HttpResponse<String> listing = list("?prefix=s3c/&delimiter=/&limit=10");
        assertTrue(listing.body().contains("\"commonPrefixes\":[\"s3c/dir/\"]"), listing.body());
        deleteAll("s3c/dir/a.bin");
    }

    @Test
    @DisplayName("a key with one trailing slash is a folder marker, stored like any other key")
    void folderMarker() throws Exception {
        assertEquals(201, putFixedLength("albums/2026/", new byte[0], "application/x-directory").statusCode());
        assertEquals(200, head("albums/2026/").statusCode());
        assertEquals(204, delete("albums/2026/").statusCode());
    }

    private static void assertArrayEqualsWithDigest(byte[] expected, byte[] actual) throws Exception {
        assertArrayEqualsWithDigest(expected, actual, "content mismatch");
    }

    /** Compares by digest first so a failure message is a hash pair, not two megabytes of bytes. */
    private static void assertArrayEqualsWithDigest(byte[] expected, byte[] actual, String message)
            throws Exception {
        assertEquals(expected.length, actual.length, message + ": length");
        assertEquals(sha256Hex(expected), sha256Hex(actual), message + ": digest");
    }

    /**
     * The on-demand sweep over real HTTP: plants a blob as a crash would leave it, with no object
     * referencing it, and checks the endpoint reclaims it without touching a live object.
     */
    @Test
    @DisplayName("POST /internal/maintenance/sweep reclaims a stranded blob and reports it")
    void sweepEndpointReclaimsStrandedBlob() throws Exception {
        byte[] live = new byte[CHUNK + 1];
        new Random(7).nextBytes(live);
        assertEquals(201, putFixedLength("sweep/live.bin", live, null).statusCode());

        byte[] strandedContent = "stranded by a crash".getBytes(StandardCharsets.UTF_8);
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(strandedContent));
        Path stranded = storageRoot.resolve("blobs").resolve(hash.substring(0, 2))
                .resolve(hash.substring(2, 4)).resolve(hash);
        Files.createDirectories(stranded.getParent());
        Files.write(stranded, strandedContent);

        HttpResponse<String> response = http.send(HttpRequest.newBuilder(
                        URI.create("http://localhost:" + port + "/internal/maintenance/sweep"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("\"status\":\"COMPLETED\""), response.body());
        assertFalse(Files.exists(stranded), "the stranded blob should be reclaimed");
        assertEquals(200, get("sweep/live.bin").statusCode());

        // The storage root is shared by every test in this class, and others count blobs.
        assertEquals(204, delete("sweep/live.bin").statusCode());
    }

    private HttpResponse<byte[]> getWith(String key, String... headers) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("", key)).headers(headers).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    /** One object, every kind of range answer, over the real wire. */
    @Test
    @DisplayName("Range: 206 with Content-Range, 416 past the end, 200 for what it ignores")
    void rangeRequests() throws Exception {
        byte[] content = new byte[2 * CHUNK + 100];
        new Random(11).nextBytes(content);
        String key = "range/report.bin";
        assertEquals(201, putFixedLength(key, content, null).statusCode());
        int size = content.length;

        // Spanning a chunk boundary.
        HttpResponse<byte[]> partial = getWith(key, "Range", "bytes=" + (CHUNK - 10) + "-" + (CHUNK + 9));
        assertEquals(206, partial.statusCode());
        assertEquals("bytes " + (CHUNK - 10) + "-" + (CHUNK + 9) + "/" + size,
                partial.headers().firstValue("Content-Range").orElseThrow());
        assertEquals("20", partial.headers().firstValue("Content-Length").orElseThrow());
        assertEquals("bytes", partial.headers().firstValue("Accept-Ranges").orElseThrow());
        assertTrue(java.util.Arrays.equals(java.util.Arrays.copyOfRange(content, CHUNK - 10, CHUNK + 10), partial.body()));

        HttpResponse<byte[]> suffix = getWith(key, "Range", "bytes=-100");
        assertEquals(206, suffix.statusCode());
        assertTrue(java.util.Arrays.equals(java.util.Arrays.copyOfRange(content, size - 100, size), suffix.body()));

        HttpResponse<byte[]> pastEnd = getWith(key, "Range", "bytes=" + size + "-");
        assertEquals(416, pastEnd.statusCode());
        assertEquals("bytes */" + size, pastEnd.headers().firstValue("Content-Range").orElseThrow());
        assertEquals(0, pastEnd.body().length);

        HttpResponse<byte[]> multi = getWith(key, "Range", "bytes=0-1,5-9");
        assertEquals(200, multi.statusCode(), "several ranges are served as the whole object");
        assertEquals(size, multi.body().length);

        String etag = partial.headers().firstValue("ETag").orElseThrow();
        assertEquals(206, getWith(key, "Range", "bytes=0-9", "If-Range", etag).statusCode());
        assertEquals(200, getWith(key, "Range", "bytes=0-9", "If-Range", "\"sha256:stale\"").statusCode(),
                "a stale If-Range must get the current version whole");

        HttpResponse<Void> head = http.send(HttpRequest.newBuilder(uri("", key))
                .method("HEAD", HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.discarding());
        assertEquals("bytes", head.headers().firstValue("Accept-Ranges").orElseThrow());

        assertEquals(204, delete(key).statusCode());
    }

    /**
     * Over the real wire, a corrupt chunk must surface as a failed download. Content-Length is
     * already sent, so the server aborts the body and the client sees it end early.
     */
    @Test
    @DisplayName("a corrupt chunk aborts the download instead of completing it")
    void corruptChunkAbortsTheDownload() throws Exception {
        byte[] content = new byte[2 * CHUNK];
        new Random(13).nextBytes(content);
        String key = "corrupt/report.bin";
        String body = putFixedLength(key, content, null).body();
        java.util.regex.Matcher first = java.util.regex.Pattern.compile("\"chunkHashes\":\\[\"([0-9a-f]{64})\"").matcher(body);
        assertTrue(first.find(), body);
        String hash = first.group(1);
        Path blob = storageRoot.resolve("blobs").resolve(hash.substring(0, 2)).resolve(hash.substring(2, 4)).resolve(hash);
        byte[] bytes = Files.readAllBytes(blob);
        bytes[10] ^= 0x01;
        Files.write(blob, bytes);

        assertThrows(IOException.class, () -> get(key),
                "the client must see an incomplete body, not a 200 with corrupt bytes");

        putFixedLength("corrupt/copy.bin", content, null);   // repairs the quarantined chunk
        HttpResponse<byte[]> repaired = get(key);
        assertEquals(200, repaired.statusCode());
        assertTrue(java.util.Arrays.equals(content, repaired.body()));
        assertEquals(204, delete(key).statusCode());
        assertEquals(204, delete("corrupt/copy.bin").statusCode());
    }

    @Test
    @DisplayName("POST /internal/maintenance/scrub verifies the store and reports it healthy")
    void scrubEndpointReportsHealthyStore() throws Exception {
        byte[] content = new byte[CHUNK + 1];
        new Random(17).nextBytes(content);
        assertEquals(201, putFixedLength("scrub/a.bin", content, null).statusCode());

        HttpResponse<String> response = http.send(HttpRequest.newBuilder(
                        URI.create("http://localhost:" + port + "/internal/maintenance/scrub"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("\"status\":\"COMPLETED\""), response.body());
        assertTrue(response.body().contains("\"missingCount\":0"), response.body());
        assertTrue(response.body().contains("\"corruptCount\":0"), response.body());
        assertEquals(204, delete("scrub/a.bin").statusCode());
    }

    @Test
    @DisplayName("a conditional PUT: 201 to create, 412 for an existing or changed object, 404 when If-Match finds none")
    void conditionalPut() throws Exception {
        String key = "cond/k.bin";
        assertEquals(404, putWith(key, "If-Match", "*").statusCode());
        assertEquals(201, putWith(key, "If-None-Match", "*").statusCode());
        HttpResponse<String> exists = putWith(key, "If-None-Match", "*");
        assertEquals(412, exists.statusCode());
        assertTrue(exists.body().contains("\"title\":\"Precondition failed\""), exists.body());
        assertEquals(412, putWith(key, "If-Match", "\"nope\"").statusCode());
        assertEquals(201, putWith(key, "If-Match", head(key).headers().firstValue("ETag").orElseThrow()).statusCode());
        assertEquals(400, putWith(key, "If-None-Match", "\"nope\"").statusCode());
        assertEquals(204, delete(key).statusCode());
    }

    private HttpResponse<String> putWith(String key, String header, String value) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("", key)).header(header, value)
                .PUT(HttpRequest.BodyPublishers.ofByteArray(new byte[]{1, 2, 3})).build(), HttpResponse.BodyHandlers.ofString());
    }
}
