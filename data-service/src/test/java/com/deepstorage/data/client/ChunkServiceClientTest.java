package com.deepstorage.data.client;

import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.UploadedPart;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.content;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.headerDoesNotExist;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;

/**
 * The storage hop's range handling against a stubbed chunk-service: what goes up, and what of
 * the answer comes back to the caller.
 */
class ChunkServiceClientTest {

    private static final String URL = "http://chunk/internal/objects?key=report.bin";

    private MockRestServiceServer server;
    private ChunkServiceClient client;

    @BeforeEach
    void setUp() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://chunk");
        server = MockRestServiceServer.bindTo(builder).build();
        client = new ChunkServiceClient(builder.build());
    }

    @Test
    @DisplayName("forwards Range and If-Range, and relays 206 with its Content-Range and body")
    void relaysPartialContent() throws Exception {
        server.expect(requestTo(URL))
                .andExpect(method(HttpMethod.GET))
                .andExpect(header(HttpHeaders.RANGE, "bytes=2-4"))
                .andExpect(header(HttpHeaders.IF_RANGE, "\"sha256:abc\""))
                .andRespond(withStatus(HttpStatus.PARTIAL_CONTENT)
                        .header(HttpHeaders.CONTENT_RANGE, "bytes 2-4/10")
                        .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                        .header(HttpHeaders.ETAG, "\"sha256:abc\"")
                        .body("cde"));
        MockHttpServletResponse response = new MockHttpServletResponse();

        client.download("report.bin", "bytes=2-4", "\"sha256:abc\"", response);

        server.verify();
        assertEquals(206, response.getStatus());
        assertEquals("bytes 2-4/10", response.getHeader(HttpHeaders.CONTENT_RANGE));
        assertEquals("bytes", response.getHeader(HttpHeaders.ACCEPT_RANGES));
        assertEquals("cde", response.getContentAsString());
    }

    @Test
    @DisplayName("relays 416 as a status with Content-Range, not as an upstream error")
    void relaysUnsatisfiable() throws Exception {
        server.expect(requestTo(URL))
                .andRespond(withStatus(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                        .header(HttpHeaders.CONTENT_RANGE, "bytes */10"));
        MockHttpServletResponse response = new MockHttpServletResponse();

        client.download("report.bin", "bytes=50-", null, response);

        assertEquals(416, response.getStatus());
        assertEquals("bytes */10", response.getHeader(HttpHeaders.CONTENT_RANGE));
        assertEquals(0, response.getContentAsByteArray().length);
    }

    @Test
    @DisplayName("sends no range headers when the caller sent none, and relays 200")
    void plainDownload() throws Exception {
        server.expect(requestTo(URL))
                .andExpect(headerDoesNotExist(HttpHeaders.RANGE))
                .andExpect(headerDoesNotExist(HttpHeaders.IF_RANGE))
                .andRespond(withStatus(HttpStatus.OK).body("0123456789"));
        MockHttpServletResponse response = new MockHttpServletResponse();

        client.download("report.bin", null, null, response);

        assertEquals(200, response.getStatus());
        assertNull(response.getHeader(HttpHeaders.CONTENT_RANGE));
        assertEquals("0123456789", response.getContentAsString());
    }

    // --- multipart -----------------------------------------------------------------------------

    private static final String ID = "0123456789abcdef0123456789abcdef";
    private static final String JSON = "application/json";

    @Test
    @DisplayName("initiate POSTs with the object's content type in its own header")
    void initiate() {
        server.expect(requestTo("http://chunk/internal/uploads?key=a%2Fb%20c.mp4"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("X-DeepStorage-Object-Content-Type", "video/mp4"))
                .andRespond(withStatus(HttpStatus.CREATED).header(HttpHeaders.CONTENT_TYPE, JSON).body(
                        "{\"uploadId\":\"" + ID + "\",\"key\":\"a/b c.mp4\",\"contentType\":\"video/mp4\","
                                + "\"createdAt\":\"2026-12-01T00:00:00Z\",\"updatedAt\":\"2026-12-01T00:00:00Z\"}"));

        MultipartUpload upload = client.initiateUpload("a/b c.mp4", "video/mp4");

        server.verify();
        assertEquals(ID, upload.uploadId());
    }

    @Test
    @DisplayName("a part goes to its own path segment, with the container's length")
    void uploadPart() {
        server.expect(requestTo("http://chunk/internal/uploads/" + ID + "/parts/7?key=k.bin"))
                .andExpect(method(HttpMethod.PUT))
                .andExpect(header(HttpHeaders.CONTENT_LENGTH, "3"))
                .andExpect(content().string("abc"))
                .andRespond(withStatus(HttpStatus.OK).header(HttpHeaders.CONTENT_TYPE, JSON).body(
                        "{\"partNumber\":7,\"size\":3,\"etag\":\"ab\",\"createdAt\":\"2026-12-01T00:00:00Z\"}"));

        UploadedPart part = client.uploadPart("k.bin", ID, 7, 3, new java.io.ByteArrayInputStream("abc".getBytes()));

        server.verify();
        assertEquals(7, part.partNumber());
    }

    @Test
    @DisplayName("an upload id cannot escape its path segment")
    void uploadIdIsEncoded() {
        server.expect(requestTo("http://chunk/internal/uploads/..%2Fobjects?key=k.bin"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));

        org.junit.jupiter.api.Assertions.assertThrows(UpstreamProblemException.class,
                () -> client.listParts("k.bin", "../objects"));
        server.verify();
    }

    @Test
    @DisplayName("complete POSTs the part list as JSON and reads back the multipart object")
    void complete() {
        server.expect(requestTo("http://chunk/internal/uploads/" + ID + "/complete?key=k.bin"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(content().json("{\"parts\":[{\"partNumber\":1,\"etag\":\"aa\"}]}"))
                .andRespond(withStatus(HttpStatus.CREATED).header(HttpHeaders.CONTENT_TYPE, JSON).body(
                        "{\"key\":\"k.bin\",\"size\":3,\"etag\":\"cc\",\"contentType\":\"x/y\","
                                + "\"createdAt\":\"2026-12-01T00:00:00Z\",\"chunkHashes\":[],\"parts\":1}"));

        ObjectMetadata object = client.completeUpload("k.bin", ID, new CompleteMultipartUploadRequest(
                java.util.List.of(new CompleteMultipartUploadRequest.Part(1, "aa"))));

        server.verify();
        assertEquals(1, object.parts());
        assertEquals("\"sha256:cc-1\"", object.toSummary().etagHeader());
    }

    @Test
    @DisplayName("an object from a build without the parts field reads as a single upload")
    void missingPartsFieldMeansSingleUpload() {
        server.expect(requestTo("http://chunk/internal/uploads/" + ID + "/complete?key=k.bin"))
                .andRespond(withStatus(HttpStatus.CREATED).header(HttpHeaders.CONTENT_TYPE, JSON).body(
                        "{\"key\":\"k.bin\",\"size\":3,\"etag\":\"cc\",\"contentType\":\"x/y\","
                                + "\"createdAt\":\"2026-12-01T00:00:00Z\",\"chunkHashes\":[]}"));

        ObjectMetadata object = client.completeUpload("k.bin", ID, new CompleteMultipartUploadRequest(java.util.List.of()));

        assertEquals(0, object.parts());
    }

    @Test
    @DisplayName("abort DELETEs the upload")
    void abort() {
        server.expect(requestTo("http://chunk/internal/uploads/" + ID + "?key=k.bin"))
                .andExpect(method(HttpMethod.DELETE))
                .andRespond(withStatus(HttpStatus.NO_CONTENT));

        client.abortUpload("k.bin", ID);

        server.verify();
    }

    @Test
    @DisplayName("keys are encoded in full: a '+' reaches storage as a plus, not a space")
    void keysAreEncodedStrictly() {
        server.expect(requestTo("http://chunk/internal/objects?key=a%2Bb%20%26c%3D%7B1%7D.txt"))
                .andExpect(method(HttpMethod.DELETE))
                .andRespond(withStatus(HttpStatus.NO_CONTENT));

        client.delete("a+b &c={1}.txt");

        server.verify();
    }

    @Test
    @DisplayName("listing parameters are encoded in full, and absent ones are not sent")
    void listParameters() {
        server.expect(requestTo("http://chunk/internal/objects/list?prefix=a%2Bb%2F&limit=5&startAfter=a%2Bb%2Fx&delimiter=%2F"))
                .andRespond(withStatus(HttpStatus.OK).header(HttpHeaders.CONTENT_TYPE, JSON)
                        .body("{\"prefix\":\"a+b/\",\"objects\":[],\"truncated\":false,\"commonPrefixes\":[\"a+b/c/\"]}"));
        server.expect(requestTo("http://chunk/internal/objects/list?prefix=&limit=1"))
                .andRespond(withStatus(HttpStatus.OK).header(HttpHeaders.CONTENT_TYPE, JSON)
                        .body("{\"prefix\":\"\",\"objects\":[],\"truncated\":false}"));

        assertEquals(java.util.List.of("a+b/c/"), client.list("a+b/", 5, "a+b/x", "/").commonPrefixes());
        assertEquals(java.util.List.of(), client.list("", 1).commonPrefixes(), "absent from an older build: empty");
        server.verify();
    }

    @Test
    @DisplayName("a part carries the digests storage must enforce")
    void uploadPartWithDigests() {
        server.expect(requestTo("http://chunk/internal/uploads/" + ID + "/parts/7?key=k.bin"))
                .andExpect(header("X-DeepStorage-Expected-SHA256", "aa"))
                .andExpect(header("X-DeepStorage-Expected-MD5", "bb"))
                .andRespond(withStatus(HttpStatus.OK).header(HttpHeaders.CONTENT_TYPE, JSON).body(
                        "{\"partNumber\":7,\"size\":3,\"etag\":\"ab\",\"createdAt\":\"2026-12-01T00:00:00Z\",\"md5\":\"bb\"}"));

        UploadedPart part = client.uploadPart("k.bin", ID, 7, 3,
                new java.io.ByteArrayInputStream("abc".getBytes()), "aa", "bb");

        server.verify();
        assertEquals("\"bb\"", part.s3Etag());
    }

    @Test
    @DisplayName("an upload carries its conditions to storage")
    void uploadConditions() {
        server.expect(requestTo("http://chunk/internal/objects?key=k"))
                .andExpect(header(HttpHeaders.IF_MATCH, "\"a\""))
                .andExpect(header(HttpHeaders.IF_NONE_MATCH, "*"))
                .andRespond(withStatus(HttpStatus.PRECONDITION_FAILED));

        org.junit.jupiter.api.Assertions.assertThrows(UpstreamProblemException.class, () -> client.upload("k", null, 0,
                new java.io.ByteArrayInputStream(new byte[0]), null, null, "\"a\"", "*"));
        server.verify();
    }
}
