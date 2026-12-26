package com.deepstorage.chunk.web;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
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
import java.util.Random;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The internal multipart API over real HTTP, against the RocksDB engine: JSON in both
 * directions, streamed part bodies in both framings, and the problem documents for each refusal.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class InternalUploadControllerIntegrationTest {

    private static final int CHUNK = 64 * 1024;
    private static Path storageRoot;

    @DynamicPropertySource
    static void storage(DynamicPropertyRegistry registry) throws IOException {
        storageRoot = Files.createTempDirectory("deepstorage-mp-it");
        registry.add("deepstorage.storage.root", () -> storageRoot.toString());
        registry.add("deepstorage.storage.chunk-size", () -> CHUNK + "B");
    }

    @Value("${local.server.port}")
    int port;

    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    private URI uri(String path, String key) {
        return URI.create("http://localhost:" + port + path + "?key=" + URLEncoder.encode(key, StandardCharsets.UTF_8));
    }

    private HttpResponse<String> send(HttpRequest request) throws Exception {
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private String initiate(String key, String contentType) throws Exception {
        HttpResponse<String> response = send(HttpRequest.newBuilder(uri("/internal/uploads", key))
                .header("X-DeepStorage-Object-Content-Type", contentType)
                .POST(HttpRequest.BodyPublishers.noBody()).build());
        assertEquals(201, response.statusCode(), response.body());
        return field(response.body(), "uploadId");
    }

    private HttpResponse<String> putPart(String key, String uploadId, int number, byte[] content, boolean chunked)
            throws Exception {
        HttpRequest.BodyPublisher body = chunked
                ? HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(content))
                : HttpRequest.BodyPublishers.ofByteArray(content);
        return send(HttpRequest.newBuilder(uri("/internal/uploads/" + uploadId + "/parts/" + number, key))
                .header("Content-Type", "application/octet-stream").PUT(body).build());
    }

    private HttpResponse<String> complete(String key, String uploadId, String json) throws Exception {
        return send(HttpRequest.newBuilder(uri("/internal/uploads/" + uploadId + "/complete", key))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json)).build());
    }

    private HttpResponse<byte[]> get(String key) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("/internal/objects", key)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    private static String field(String json, String name) {
        Matcher m = Pattern.compile("\"" + name + "\":\"?([^\",}]*)").matcher(json);
        assertTrue(m.find(), () -> name + " missing from " + json);
        return m.group(1);
    }

    private static byte[] random(int size, long seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        return b;
    }

    private static byte[] sha256(byte[] content) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(content);
    }

    @Test
    @DisplayName("initiate, parts in both framings, list, complete, and read back byte for byte")
    void fullCycle() throws Exception {
        String key = "videos/2026/movie one.mp4";
        byte[] p1 = random(2 * CHUNK + 5, 1);
        byte[] p2 = random(CHUNK / 3, 2);
        String id = initiate(key, "video/mp4");

        HttpResponse<String> second = putPart(key, id, 2, p2, true);
        HttpResponse<String> first = putPart(key, id, 1, p1, false);
        assertEquals(200, first.statusCode(), first.body());
        assertEquals(200, second.statusCode(), second.body());
        String e1 = field(first.body(), "etag");
        assertEquals(HexFormat.of().formatHex(sha256(p1)), e1);

        HttpResponse<String> parts = send(HttpRequest.newBuilder(uri("/internal/uploads/" + id, key)).GET().build());
        assertEquals(200, parts.statusCode());
        assertTrue(parts.body().indexOf("\"partNumber\":1") < parts.body().indexOf("\"partNumber\":2"),
                parts.body());

        HttpResponse<String> done = complete(key, id, "{\"parts\":[{\"partNumber\":1,\"etag\":\"" + e1
                + "\"},{\"partNumber\":2,\"etag\":\"\\\"sha256:" + field(second.body(), "etag") + "\\\"\"}]}");
        assertEquals(201, done.statusCode(), done.body());
        assertEquals("2", field(done.body(), "parts"));

        ByteArrayOutputStream whole = new ByteArrayOutputStream();
        whole.writeBytes(p1);
        whole.writeBytes(p2);
        HttpResponse<byte[]> read = get(key);
        assertEquals(200, read.statusCode());
        assertArrayEquals(whole.toByteArray(), read.body());
        assertEquals("video/mp4", read.headers().firstValue("Content-Type").orElseThrow());
        String composite = HexFormat.of().formatHex(sha256(
                java.nio.ByteBuffer.allocate(64).put(sha256(p1)).put(sha256(p2)).array()));
        assertEquals("\"sha256:" + composite + "-2\"", read.headers().firstValue("ETag").orElseThrow());

        HttpResponse<String> listing = send(HttpRequest.newBuilder(URI.create(
                "http://localhost:" + port + "/internal/objects/list?prefix=videos/")).GET().build());
        assertTrue(listing.body().contains("\"parts\":2"), listing.body());

        HttpResponse<String> range = send(HttpRequest.newBuilder(uri("/internal/objects", key))
                .header("Range", "bytes=" + (p1.length - 2) + "-" + (p1.length + 1))
                .header("If-Range", "\"sha256:" + composite + "-2\"").GET().build());
        assertEquals(206, range.statusCode(), "If-Range matches the multipart ETag");
    }

    @Test
    @DisplayName("an unknown upload, a wrong key, and a malformed id are 404 problem documents")
    void notFound() throws Exception {
        String id = initiate("mine.bin", "application/octet-stream");

        for (HttpResponse<String> response : new HttpResponse[]{
                putPart("theirs.bin", id, 1, new byte[3], false),
                putPart("mine.bin", "0".repeat(32), 1, new byte[3], false),
                send(HttpRequest.newBuilder(uri("/internal/uploads/not-an-id", "mine.bin")).GET().build()),
                send(HttpRequest.newBuilder(uri("/internal/uploads/" + id, "theirs.bin")).DELETE().build())}) {
            assertEquals(404, response.statusCode(), response.body());
            assertEquals("application/problem+json", response.headers().firstValue("Content-Type").orElseThrow());
            assertTrue(response.body().contains("\"title\":\"Upload not found\""), response.body());
        }
    }

    @Test
    @DisplayName("a bad part list is a 400 naming the part; a bad part number is a 400")
    void badRequests() throws Exception {
        String id = initiate("k.bin", "application/octet-stream");
        assertEquals(200, putPart("k.bin", id, 1, new byte[5], false).statusCode());

        HttpResponse<String> mismatch = complete("k.bin", id, "{\"parts\":[{\"partNumber\":1,\"etag\":\"00\"}]}");
        assertEquals(400, mismatch.statusCode());
        assertTrue(mismatch.body().contains("\"title\":\"Invalid part\""), mismatch.body());
        assertTrue(mismatch.body().contains("\"partNumber\":1"), mismatch.body());

        assertEquals(400, complete("k.bin", id, "{\"parts\":[]}").statusCode());
        assertEquals(400, putPart("k.bin", id, 0, new byte[1], false).statusCode());
        assertEquals(400, putPart("k.bin", id, 10_001, new byte[1], false).statusCode());
    }

    @Test
    @DisplayName("abort is 204, after which the upload is gone and its blobs reclaimed")
    void abort() throws Exception {
        long before = blobCount();
        String id = initiate("gone.bin", "application/octet-stream");
        assertEquals(200, putPart("gone.bin", id, 1, random(3 * CHUNK, 77), false).statusCode());
        assertTrue(blobCount() > before, "the part's blobs are on disk");

        assertEquals(204, send(HttpRequest.newBuilder(uri("/internal/uploads/" + id, "gone.bin")).DELETE().build())
                .statusCode());

        assertEquals(404, send(HttpRequest.newBuilder(uri("/internal/uploads/" + id, "gone.bin")).GET().build())
                .statusCode());
        assertEquals(before, blobCount(), "and reclaimed by the abort");
    }

    private long blobCount() throws IOException {
        Path blobs = storageRoot.resolve("blobs");
        if (Files.notExists(blobs)) {
            return 0;
        }
        try (var files = Files.walk(blobs)) {
            return files.filter(Files::isRegularFile).count();
        }
    }

    @Test
    @DisplayName("the S3 gateway's contract: declared digests enforced, MD5s reported, the composite MD5 ETag on reads")
    void s3Contract() throws Exception {
        String key = "s3.bin";
        byte[] p1 = random(CHUNK + 5, 11);
        byte[] p2 = random(9, 12);
        MessageDigest md5 = MessageDigest.getInstance("MD5");
        byte[] m1 = md5.digest(p1);
        byte[] m2 = md5.digest(p2);
        String id = initiate(key, "application/octet-stream");

        HttpResponse<String> refused = send(HttpRequest.newBuilder(uri("/internal/uploads/" + id + "/parts/1", key))
                .header("X-DeepStorage-Expected-MD5", HexFormat.of().formatHex(m2))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(p1)).build());
        assertEquals(400, refused.statusCode());
        assertTrue(refused.body().contains("\"algorithm\":\"md5\""), refused.body());

        assertEquals(HexFormat.of().formatHex(m1), field(putPart(key, id, 1, p1, false).body(), "md5"));
        assertEquals(200, putPart(key, id, 2, p2, false).statusCode());
        assertEquals(201, complete(key, id, "{\"parts\":[{\"partNumber\":1,\"etag\":\"" + HexFormat.of().formatHex(m1)
                + "\"},{\"partNumber\":2,\"etag\":\"" + HexFormat.of().formatHex(m2) + "\"}]}").statusCode());

        md5.update(m1);
        String composite = HexFormat.of().formatHex(md5.digest(m2)) + "-2";
        assertEquals(composite, get(key).headers().firstValue("X-DeepStorage-Content-MD5").orElseThrow());
        assertEquals(206, send(HttpRequest.newBuilder(uri("/internal/objects", key)).header("Range", "bytes=0-1")
                .header("If-Range", "\"" + composite + "\"").GET().build()).statusCode());
    }
}
