package com.deepstorage.data.s3;

import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.ListObjectsResponse;
import com.deepstorage.common.api.ListPartsResponse;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.ObjectSummary;
import com.deepstorage.common.api.UploadedPart;
import com.deepstorage.data.client.ChunkServiceClient;
import com.deepstorage.data.client.UpstreamProblemException;
import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Routing, translation and refusals, with storage mocked. Requests are signed by a test signer;
 * that the signing itself matches AWS is {@link SigV4Test}'s job, against AWS's own examples.
 */
class S3GatewayTest {

    private static final Instant NOW = Instant.parse("2026-12-20T10:00:00Z");
    private static final int S3_PORT = 9000;
    private static final String KEY = "testkey";
    private static final String SECRET = "testsecret";

    private ChunkServiceClient storage;
    private S3Gateway gateway;

    @BeforeEach
    void setUp() {
        storage = mock(ChunkServiceClient.class);
        S3Properties properties = new S3Properties(true, S3_PORT, "deepstorage", "us-east-1", KEY, SECRET,
                Duration.ofMinutes(15));
        gateway = new S3Gateway(properties, storage, () -> S3_PORT, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    // --- signing helper -------------------------------------------------------------------------

    private static MockHttpServletRequest request(String method, String path, String query) {
        MockHttpServletRequest request = new MockHttpServletRequest(method, path);
        request.setQueryString(query);
        request.setLocalPort(S3_PORT);
        request.addHeader("Host", "localhost:9000");
        return request;
    }

    /** Signs host, x-amz-content-sha256, x-amz-date and any x-amz-* or content-md5 headers already set. */
    private static MockHttpServletRequest signed(MockHttpServletRequest request, String payloadHash) {
        String amzDate = SigV4.formatAmzDate(NOW);
        request.addHeader("x-amz-date", amzDate);
        request.addHeader("x-amz-content-sha256", payloadHash);
        List<String> names = java.util.Collections.list(request.getHeaderNames()).stream()
                .map(n -> n.toLowerCase(java.util.Locale.ROOT))
                .filter(n -> n.equals("host") || n.startsWith("x-amz-") || n.equals("content-md5"))
                .distinct().sorted().toList();
        StringBuilder headers = new StringBuilder();
        for (String name : names) {
            headers.append(name).append(':').append(request.getHeader(name).strip()).append('\n');
        }
        String signedHeaders = String.join(";", names);
        String canonical = request.getMethod() + "\n" + SigV4.canonicalUri(request.getRequestURI()) + "\n"
                + SigV4.canonicalQuery(request.getQueryString()) + "\n" + headers + "\n" + signedHeaders + "\n" + payloadHash;
        String scope = amzDate.substring(0, 8) + "/us-east-1/s3/aws4_request";
        String signature = HexFormat.of().formatHex(SigV4.hmac(SigV4.signingKey(SECRET, amzDate.substring(0, 8), "us-east-1"),
                "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + SigV4.sha256Hex(canonical)));
        request.addHeader("Authorization", "AWS4-HMAC-SHA256 Credential=" + KEY + "/" + scope
                + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature);
        return request;
    }

    private static MockHttpServletRequest signed(MockHttpServletRequest request) {
        return signed(request, SigV4.EMPTY_SHA256);
    }

    private MockHttpServletResponse send(MockHttpServletRequest request) throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        gateway.doFilter(request, response, mock(FilterChain.class));
        return response;
    }

    private static ObjectMetadata stored(String key, String md5) {
        return new ObjectMetadata(key, 3, "ab".repeat(32), "text/plain", NOW, List.of(), 0, md5);
    }

    private static String xml(MockHttpServletResponse response) throws Exception {
        return response.getContentAsString(StandardCharsets.UTF_8);
    }

    // --- tests ----------------------------------------------------------------------------------

    @Test
    @DisplayName("a request on another port is passed on untouched")
    void otherPortPassesThrough() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/objects/k");
        request.setLocalPort(8080);
        FilterChain chain = mock(FilterChain.class);
        MockHttpServletResponse response = new MockHttpServletResponse();

        gateway.doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verifyNoInteractions(storage);
    }

    @Test
    @DisplayName("an unsigned request is a 403 AccessDenied in S3's XML, and touches nothing")
    void unsigned() throws Exception {
        MockHttpServletResponse response = send(request("GET", "/", null));

        assertEquals(403, response.getStatus());
        assertTrue(xml(response).contains("<Code>AccessDenied</Code>"), xml(response));
        assertTrue(response.getHeader("x-amz-request-id") != null);
        verifyNoInteractions(storage);
    }

    @Test
    @DisplayName("GET / lists the one bucket")
    void listBuckets() throws Exception {
        MockHttpServletResponse response = send(signed(request("GET", "/", null)));

        assertEquals(200, response.getStatus());
        assertTrue(xml(response).contains("<Name>deepstorage</Name>"), xml(response));
        assertTrue(xml(response).contains("xmlns=\"" + S3Xml.NAMESPACE + "\""));
    }

    @Test
    @DisplayName("path style and virtual-hosted style reach the same key; another bucket is NoSuchBucket")
    void addressing() throws Exception {
        send(signed(request("HEAD", "/deepstorage/dir/a%20b+c.txt", null)));
        verify(storage).headers("dir/a b+c.txt");

        MockHttpServletRequest virtual = new MockHttpServletRequest("HEAD", "/dir/v.txt");
        virtual.setLocalPort(S3_PORT);
        virtual.addHeader("Host", "deepstorage.localhost:9000");
        send(signed(virtual));
        verify(storage).headers("dir/v.txt");

        MockHttpServletResponse other = send(signed(request("GET", "/elsewhere/k", null)));
        assertEquals(404, other.getStatus());
        assertTrue(xml(other).contains("<Code>NoSuchBucket</Code>"));
    }

    @Test
    @DisplayName("PUT with a signed payload hash asks storage to enforce it, keeps the length, and answers the MD5 ETag")
    void putSignedPayload() throws Exception {
        byte[] body = "abc".getBytes(StandardCharsets.UTF_8);
        String sha = SigV4.sha256Hex(body);
        when(storage.upload(eq("photos/"), eq("text/plain"), eq(3L), any(InputStream.class), eq(sha), isNull(), any(), any()))
                .thenReturn(stored("photos/", "900150983cd24fb0d6963f7d28e17f72"));
        MockHttpServletRequest request = request("PUT", "/deepstorage/photos/", null);
        request.setContent(body);
        request.setContentType("text/plain");

        MockHttpServletResponse response = send(signed(request, sha));

        assertEquals(200, response.getStatus(), xml(response));
        assertEquals("\"900150983cd24fb0d6963f7d28e17f72\"", response.getHeader("ETag"));
    }

    @Test
    @DisplayName("Content-MD5 is decoded and passed down; a malformed one is InvalidDigest")
    void contentMd5() throws Exception {
        byte[] body = "abc".getBytes(StandardCharsets.UTF_8);
        byte[] md5 = MessageDigest.getInstance("MD5").digest(body);
        when(storage.upload(anyString(), any(), anyLong(), any(InputStream.class), isNull(), eq(HexFormat.of().formatHex(md5)), any(), any()))
                .thenReturn(stored("k", HexFormat.of().formatHex(md5)));
        MockHttpServletRequest request = request("PUT", "/deepstorage/k", null);
        request.setContent(body);
        request.addHeader("Content-MD5", Base64.getEncoder().encodeToString(md5));
        assertEquals(200, send(signed(request, "UNSIGNED-PAYLOAD")).getStatus());

        MockHttpServletRequest bad = request("PUT", "/deepstorage/k", null);
        bad.setContent(body);
        bad.addHeader("Content-MD5", "not base64!");
        MockHttpServletResponse response = send(signed(bad, "UNSIGNED-PAYLOAD"));
        assertEquals(400, response.getStatus());
        assertTrue(xml(response).contains("<Code>InvalidDigest</Code>"));
    }

    @Test
    @DisplayName("a body checked here (checksum header, aws-chunked) goes to storage without a length")
    void bodiesCheckedHereAreSentChunked() throws Exception {
        when(storage.upload(anyString(), any(), anyLong(), any(InputStream.class), any(), any(), any(), any()))
                .thenReturn(stored("k", null));
        MockHttpServletRequest withChecksum = request("PUT", "/deepstorage/k", null);
        withChecksum.setContent("abc".getBytes(StandardCharsets.UTF_8));
        withChecksum.addHeader("x-amz-checksum-crc32", "NSRBwg==");
        send(signed(withChecksum, "UNSIGNED-PAYLOAD"));

        MockHttpServletRequest chunked = request("PUT", "/deepstorage/k", null);
        chunked.setContent("0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        chunked.addHeader("x-amz-trailer", "x-amz-checksum-crc32");
        chunked.addHeader("x-amz-decoded-content-length", "0");
        send(signed(chunked, "STREAMING-UNSIGNED-PAYLOAD-TRAILER"));

        verify(storage, org.mockito.Mockito.times(2))
                .upload(eq("k"), any(), eq(-1L), any(InputStream.class), isNull(), isNull(), any(), any());
    }

    @Test
    @DisplayName("CopyObject and unsupported subresources are 501, never mistaken for a PutObject")
    void notImplemented() throws Exception {
        MockHttpServletRequest copy = request("PUT", "/deepstorage/target", null);
        copy.addHeader("x-amz-copy-source", "/deepstorage/source");
        MockHttpServletResponse response = send(signed(copy));
        assertEquals(501, response.getStatus());
        assertTrue(xml(response).contains("CopyObject"), xml(response));

        assertEquals(501, send(signed(request("GET", "/deepstorage/k", "acl"))).getStatus());
        assertEquals(501, send(signed(request("GET", "/deepstorage", "policy"))).getStatus());
        verify(storage, never()).upload(anyString(), any(), anyLong(), any(InputStream.class), any(), any(), any(), any());
    }

    @Test
    @DisplayName("deleting a missing key succeeds, as in S3")
    void deleteMissing() throws Exception {
        doThrow(new UpstreamProblemException(HttpStatus.NOT_FOUND, MediaType.APPLICATION_PROBLEM_JSON, "{}".getBytes()))
                .when(storage).delete("gone");

        assertEquals(204, send(signed(request("DELETE", "/deepstorage/gone", null))).getStatus());
    }

    @Test
    @DisplayName("storage errors become S3 codes: 404 NoSuchKey, a digest mismatch BadDigest, unreachable 503")
    void errorTranslation() throws Exception {
        doThrow(new UpstreamProblemException(HttpStatus.NOT_FOUND, MediaType.APPLICATION_PROBLEM_JSON, "{}".getBytes()))
                .when(storage).download(eq("gone"), any(), any(), any(ChunkServiceClient.DownloadHandler.class));
        MockHttpServletResponse missing = send(signed(request("GET", "/deepstorage/gone", null)));
        assertEquals(404, missing.getStatus());
        assertTrue(xml(missing).contains("<Code>NoSuchKey</Code>"));

        when(storage.headers("gone")).thenThrow(new UpstreamProblemException(HttpStatus.NOT_FOUND,
                MediaType.APPLICATION_PROBLEM_JSON, "{}".getBytes()));
        MockHttpServletResponse head = send(signed(request("HEAD", "/deepstorage/gone", null)));
        assertEquals(404, head.getStatus());
        assertEquals(0, head.getContentAsByteArray().length, "HEAD carries no body");

        when(storage.upload(anyString(), any(), anyLong(), any(InputStream.class), any(), any(), any(), any()))
                .thenThrow(new UpstreamProblemException(HttpStatus.BAD_REQUEST, MediaType.APPLICATION_PROBLEM_JSON,
                        "{\"title\":\"Digest mismatch\",\"algorithm\":\"md5\"}".getBytes()));
        MockHttpServletResponse digest = send(signed(request("PUT", "/deepstorage/k", null), "UNSIGNED-PAYLOAD"));
        assertTrue(xml(digest).contains("<Code>BadDigest</Code>"), xml(digest));

        when(storage.list(anyString(), org.mockito.ArgumentMatchers.anyInt(), any(), any()))
                .thenThrow(new org.springframework.web.client.ResourceAccessException("refused"));
        assertEquals(503, send(signed(request("GET", "/deepstorage", "list-type=2"))).getStatus());
    }

    @Test
    @DisplayName("GET serves the body with the S3 ETag, not the native one")
    void getObject() throws Exception {
        doAnswer(invocation -> {
            HttpHeaders headers = new HttpHeaders();
            headers.setETag("\"sha256:" + "cd".repeat(32) + "\"");
            headers.set("X-DeepStorage-Content-MD5", "0".repeat(32));
            headers.setContentLength(3);
            invocation.<ChunkServiceClient.DownloadHandler>getArgument(3)
                    .handle(200, headers, new ByteArrayInputStream("xyz".getBytes()));
            return null;
        }).when(storage).download(eq("k"), any(), any(), any(ChunkServiceClient.DownloadHandler.class));

        MockHttpServletResponse response = send(signed(request("GET", "/deepstorage/k", null)));

        assertEquals("xyz", response.getContentAsString());
        assertEquals("\"" + "0".repeat(32) + "\"", response.getHeader("ETag"));
    }

    @Test
    @DisplayName("ListObjectsV2: url encoding, folders, a continuation token that resumes where the page ended")
    void listV2() throws Exception {
        when(storage.list("", 2, null, "/")).thenReturn(new ListObjectsResponse("",
                List.of(new ObjectSummary("a b+c.txt", 3, "ef".repeat(32), "text/plain", NOW, 0, "1".repeat(32))),
                true, List.of("dir/"), "dir/"));

        MockHttpServletResponse response = send(signed(request("GET", "/deepstorage",
                "list-type=2&delimiter=%2F&max-keys=2&encoding-type=url")));
        String body = xml(response);

        assertTrue(body.contains("<Key>a+b%2Bc.txt</Key>"), body);
        assertTrue(body.contains("<CommonPrefixes><Prefix>dir%2F</Prefix></CommonPrefixes>"), body);
        assertTrue(body.contains("<KeyCount>2</KeyCount>"), body);
        assertTrue(body.contains("<IsTruncated>true</IsTruncated>"), body);
        assertTrue(body.contains("<ETag>\"" + "1".repeat(32) + "\"</ETag>"), body);
        String token = body.replaceAll("(?s).*<NextContinuationToken>([^<]*)</NextContinuationToken>.*", "$1");

        when(storage.list("", 2, "dir/", "/")).thenReturn(new ListObjectsResponse("", List.of(), false));
        send(signed(request("GET", "/deepstorage", "list-type=2&delimiter=%2F&max-keys=2&continuation-token=" + token)));
        verify(storage).list("", 2, "dir/", "/");
    }

    @Test
    @DisplayName("ListObjects v1 uses marker and NextMarker; max-keys=0 asks storage nothing")
    void listV1() throws Exception {
        when(storage.list("p/", 1000, "p/a", null)).thenReturn(new ListObjectsResponse("p/",
                List.of(new ObjectSummary("p/b", 1, "ab".repeat(32), "x/y", NOW)), true, List.of(), "p/b"));

        String body = xml(send(signed(request("GET", "/deepstorage/", "prefix=p%2F&marker=p%2Fa"))));
        assertTrue(body.contains("<Marker>p/a</Marker>"), body);
        assertTrue(body.contains("<NextMarker>p/b</NextMarker>"), body);
        assertTrue(body.contains("<ETag>\"" + "ab".repeat(32) + "\"</ETag>"), "no MD5: the 64-hex SHA-256 form");

        send(signed(request("GET", "/deepstorage", "max-keys=0")));
        verify(storage, never()).list(eq(""), org.mockito.ArgumentMatchers.anyInt(), any(), any());
    }

    @Test
    @DisplayName("DeleteObjects deletes each key, counts a missing one as deleted, and checks the body's hash first")
    void deleteObjects() throws Exception {
        doThrow(new UpstreamProblemException(HttpStatus.NOT_FOUND, MediaType.APPLICATION_PROBLEM_JSON, "{}".getBytes()))
                .when(storage).delete("missing");
        byte[] body = "<Delete><Object><Key>a</Key></Object><Object><Key>missing</Key></Object></Delete>"
                .getBytes(StandardCharsets.UTF_8);
        MockHttpServletRequest request = request("POST", "/deepstorage", "delete");
        request.setContent(body);

        String result = xml(send(signed(request, SigV4.sha256Hex(body))));

        assertTrue(result.contains("<Deleted><Key>a</Key></Deleted><Deleted><Key>missing</Key></Deleted>"), result);

        MockHttpServletRequest forged = request("POST", "/deepstorage", "delete");
        forged.setContent(body);
        MockHttpServletResponse refused = send(signed(forged, SigV4.sha256Hex("something else")));
        assertTrue(xml(refused).contains("<Code>XAmzContentSHA256Mismatch</Code>"), xml(refused));
        verify(storage).delete("a");   // once, from the first request only
    }

    @Test
    @DisplayName("a DeleteObjects body with a DTD is refused, not expanded")
    void noXxe() throws Exception {
        byte[] body = ("<?xml version=\"1.0\"?><!DOCTYPE d [<!ENTITY x SYSTEM \"file:///etc/passwd\">]>"
                + "<Delete><Object><Key>&x;</Key></Object></Delete>").getBytes(StandardCharsets.UTF_8);
        MockHttpServletRequest request = request("POST", "/deepstorage", "delete");
        request.setContent(body);

        MockHttpServletResponse response = send(signed(request, SigV4.sha256Hex(body)));

        assertEquals(400, response.getStatus());
        assertTrue(xml(response).contains("<Code>MalformedXML</Code>"), xml(response));
        verify(storage, never()).delete(anyString());
    }

    @Test
    @DisplayName("GetBucketLocation and HeadBucket answer for the configured region")
    void bucketInfo() throws Exception {
        assertTrue(xml(send(signed(request("GET", "/deepstorage", "location")))).contains("<LocationConstraint"));
        assertEquals("us-east-1", send(signed(request("HEAD", "/deepstorage", null))).getHeader("x-amz-bucket-region"));
        assertEquals(409, send(signed(request("PUT", "/deepstorage", null))).getStatus());
    }

    private static HttpHeaders objectHeaders(String md5) {
        HttpHeaders headers = new HttpHeaders();
        headers.setETag("\"sha256:" + "cd".repeat(32) + "\"");
        headers.set("X-DeepStorage-Content-MD5", md5);
        headers.setLastModified(NOW);
        headers.setContentLength(3);
        return headers;
    }

    @Test
    @DisplayName("If-Match that fails is 412 and fetches no body; If-None-Match that matches is 304")
    void preconditions() throws Exception {
        when(storage.headers("k")).thenReturn(objectHeaders("1".repeat(32)));

        MockHttpServletRequest stale = request("GET", "/deepstorage/k", null);
        stale.addHeader("If-Match", "\"" + "2".repeat(32) + "\"");
        MockHttpServletResponse failed = send(signed(stale));
        assertEquals(412, failed.getStatus());
        assertTrue(xml(failed).contains("<Code>PreconditionFailed</Code>"));

        MockHttpServletRequest fresh = request("GET", "/deepstorage/k", null);
        fresh.addHeader("If-None-Match", "\"" + "1".repeat(32) + "\"");
        MockHttpServletResponse notModified = send(signed(fresh));
        assertEquals(304, notModified.getStatus());
        assertEquals("\"" + "1".repeat(32) + "\"", notModified.getHeader("ETag"));

        MockHttpServletRequest since = request("HEAD", "/deepstorage/k", null);
        since.addHeader("If-Modified-Since", java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME.format(NOW.atZone(ZoneOffset.UTC)));
        assertEquals(304, send(signed(since)).getStatus(), "not modified since its own Last-Modified");

        verify(storage, never()).download(anyString(), any(), any(), any(ChunkServiceClient.DownloadHandler.class));
    }

    @Test
    @DisplayName("a resumed range is pinned to the version If-Match checked; a replacement in between is 412")
    void resumedRangeIsPinned() throws Exception {
        when(storage.headers("k")).thenReturn(objectHeaders("1".repeat(32)));
        doAnswer(invocation -> {
            assertEquals("\"sha256:" + "cd".repeat(32) + "\"", invocation.getArgument(2), "pinned by If-Range");
            // Replaced since the check: storage ignores the range and sends the whole new object.
            invocation.<ChunkServiceClient.DownloadHandler>getArgument(3)
                    .handle(200, objectHeaders("9".repeat(32)), new ByteArrayInputStream("new".getBytes()));
            return null;
        }).when(storage).download(eq("k"), eq("bytes=1-2"), any(), any(ChunkServiceClient.DownloadHandler.class));
        MockHttpServletRequest resume = request("GET", "/deepstorage/k", null);
        resume.addHeader("Range", "bytes=1-2");
        resume.addHeader("If-Match", "\"" + "1".repeat(32) + "\"");

        MockHttpServletResponse response = send(signed(resume));

        assertEquals(412, response.getStatus());
        assertTrue(xml(response).contains("PreconditionFailed"), "never a range of a different object");
    }

    // --- multipart upload -----------------------------------------------------------------------

    private static final String ID = "0123456789abcdef0123456789abcdef";
    private static final String M1 = "1".repeat(32);
    private static final String M2 = "2".repeat(32);

    private static UploadedPart part(int number, long size, String md5) {
        return new UploadedPart(number, size, "ab".repeat(32), NOW, md5);
    }

    private static UpstreamProblemException problem(HttpStatus status, String title) {
        return new UpstreamProblemException(status, MediaType.APPLICATION_PROBLEM_JSON,
                ("{\"title\":\"" + title + "\",\"detail\":\"d\"}").getBytes(StandardCharsets.UTF_8));
    }

    private MockHttpServletResponse complete(String body, String... headers) throws Exception {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        MockHttpServletRequest request = request("POST", "/deepstorage/big.bin", "uploadId=" + ID);
        request.setContent(bytes);
        for (int i = 0; i < headers.length; i += 2) {
            request.addHeader(headers[i], headers[i + 1]);
        }
        return send(signed(request, SigV4.sha256Hex(bytes)));
    }

    private static String partXml(int number, String etag) {
        return "<Part><ETag>" + etag + "</ETag><PartNumber>" + number + "</PartNumber></Part>";
    }

    private static void assertError(int status, String code, MockHttpServletResponse response) throws Exception {
        assertEquals(status, response.getStatus(), xml(response));
        assertTrue(xml(response).contains("<Code>" + code + "</Code>"), xml(response));
    }

    @Test
    @DisplayName("CreateMultipartUpload passes the content type down and answers the upload id")
    void createMultipart() throws Exception {
        when(storage.initiateUpload("big.bin", "video/mp4"))
                .thenReturn(new MultipartUpload(ID, "big.bin", "video/mp4", NOW, NOW));
        MockHttpServletRequest request = request("POST", "/deepstorage/big.bin", "uploads=");
        request.setContentType("video/mp4");

        String result = xml(send(signed(request)));

        assertTrue(result.contains("<InitiateMultipartUploadResult"), result);
        assertTrue(result.contains("<Bucket>deepstorage</Bucket><Key>big.bin</Key><UploadId>" + ID + "</UploadId>"), result);
    }

    @Test
    @DisplayName("UploadPart passes the signed hash and Content-MD5 down, and answers the part's MD5 ETag")
    void uploadPart() throws Exception {
        byte[] body = "abc".getBytes(StandardCharsets.UTF_8);
        byte[] md5 = MessageDigest.getInstance("MD5").digest(body);
        String md5Hex = HexFormat.of().formatHex(md5);
        String sha = SigV4.sha256Hex(body);
        when(storage.uploadPart(eq("big.bin"), eq(ID), eq(7), eq(3L), any(InputStream.class), eq(sha), eq(md5Hex)))
                .thenReturn(part(7, 3, md5Hex));
        MockHttpServletRequest request = request("PUT", "/deepstorage/big.bin", "partNumber=7&uploadId=" + ID);
        request.setContent(body);
        request.addHeader("Content-MD5", Base64.getEncoder().encodeToString(md5));

        MockHttpServletResponse response = send(signed(request, sha));

        assertEquals(200, response.getStatus(), xml(response));
        assertEquals("\"" + md5Hex + "\"", response.getHeader("ETag"));
    }

    @Test
    @DisplayName("a part with a checksum header is checked here, so it goes to storage without a length")
    void partCheckedHereIsSentChunked() throws Exception {
        when(storage.uploadPart(anyString(), anyString(), anyInt(), anyLong(), any(InputStream.class), any(), any()))
                .thenAnswer(invocation -> {
                    invocation.<InputStream>getArgument(4).readAllBytes();
                    return part(1, 3, M1);
                });
        MockHttpServletRequest request = request("PUT", "/deepstorage/big.bin", "partNumber=1&uploadId=" + ID);
        request.setContent("abc".getBytes(StandardCharsets.UTF_8));
        request.addHeader("x-amz-checksum-crc32", "AAAAAA==");

        assertError(400, "BadDigest", send(signed(request, "UNSIGNED-PAYLOAD")));
        verify(storage).uploadPart(eq("big.bin"), eq(ID), eq(1), eq(-1L), any(InputStream.class), isNull(), isNull());
    }

    @Test
    @DisplayName("a malformed part request never stores an object, and UploadPartCopy never stores an empty part")
    void badPartRequests() throws Exception {
        assertError(400, "InvalidArgument", send(signed(request("PUT", "/deepstorage/k", "partNumber=1"))));
        for (String query : List.of("uploadId=" + ID, "uploadId=" + ID + "&partNumber=0",
                "uploadId=" + ID + "&partNumber=10001", "uploadId=" + ID + "&partNumber=x")) {
            assertError(400, "InvalidArgument", send(signed(request("PUT", "/deepstorage/k", query))));
        }
        assertError(404, "NoSuchUpload", send(signed(request("PUT", "/deepstorage/k", "uploadId=&partNumber=1"))));
        MockHttpServletRequest copy = request("PUT", "/deepstorage/k", "partNumber=1&uploadId=" + ID);
        copy.addHeader("x-amz-copy-source", "/deepstorage/other");
        assertError(501, "NotImplemented", send(signed(copy)));
        assertError(501, "NotImplemented", send(signed(request("GET", "/deepstorage/k", "partNumber=2"))));

        verifyNoInteractions(storage);
    }

    @Test
    @DisplayName("ListParts pages by part number")
    void listParts() throws Exception {
        when(storage.listParts("big.bin", ID)).thenReturn(new ListPartsResponse(ID, "big.bin",
                List.of(part(1, 5, M1), part(3, 6, M2), part(9, 7, null))));

        String first = xml(send(signed(request("GET", "/deepstorage/big.bin", "max-parts=2&uploadId=" + ID))));
        assertTrue(first.contains("<NextPartNumberMarker>3</NextPartNumberMarker><MaxParts>2</MaxParts>"
                + "<IsTruncated>true</IsTruncated>"), first);
        assertTrue(first.contains("<PartNumber>1</PartNumber>") && first.contains("<PartNumber>3</PartNumber>"), first);
        assertTrue(first.contains(M1) && !first.contains("<PartNumber>9</PartNumber>"), first);

        String second = xml(send(signed(request("GET", "/deepstorage/big.bin", "part-number-marker=3&uploadId=" + ID))));
        assertTrue(second.contains("<IsTruncated>false</IsTruncated><Part><PartNumber>9</PartNumber>"), second);

        String none = xml(send(signed(request("GET", "/deepstorage/big.bin", "max-parts=0&uploadId=" + ID))));
        assertTrue(none.contains("<IsTruncated>false</IsTruncated>"), "or a client would page forever: " + none);
    }

    @Test
    @DisplayName("CompleteMultipartUpload reads escaped and bare ETags, and answers the composite MD5 ETag")
    void completeMultipart() throws Exception {
        when(storage.completeUpload(eq("big.bin"), eq(ID), any())).thenReturn(
                new ObjectMetadata("big.bin", 11, "ab".repeat(32), "x/y", NOW, List.of(), 2, "3".repeat(32)));
        when(storage.listParts("big.bin", ID)).thenReturn(new ListPartsResponse(ID, "big.bin",
                List.of(part(1, 5, M1), part(2, 6, M2), part(3, 100, M2))));

        MockHttpServletResponse response = complete("<CompleteMultipartUpload xmlns=\"" + S3Xml.NAMESPACE + "\">"
                + partXml(1, "&quot;" + M1 + "&#34;") + partXml(2, M2) + "</CompleteMultipartUpload>",
                "x-amz-mp-object-size", "11");

        assertEquals(200, response.getStatus(), xml(response));
        assertTrue(xml(response).contains("3".repeat(32) + "-2"), xml(response));
        verify(storage).completeUpload("big.bin", ID, new CompleteMultipartUploadRequest(List.of(
                new CompleteMultipartUploadRequest.Part(1, "\"" + M1 + "\""), new CompleteMultipartUploadRequest.Part(2, M2))));
    }

    @Test
    @DisplayName("a completion that is malformed, or asks for a check this server cannot make, completes nothing")
    void refusedCompletions() throws Exception {
        String open = "<CompleteMultipartUpload>";
        String close = "</CompleteMultipartUpload>";
        String valid = open + partXml(1, M1) + close;
        when(storage.listParts("big.bin", ID)).thenReturn(new ListPartsResponse(ID, "big.bin", List.of(part(1, 5, M1))));

        assertError(400, "InvalidPartOrder", complete(open + partXml(2, M2) + partXml(1, M1) + close));
        assertError(400, "InvalidPartOrder", complete(open + partXml(1, M1) + partXml(1, M1) + close));
        assertError(400, "MalformedXML", complete(open + close));
        assertError(400, "MalformedXML", complete(open + "<Part><PartNumber>1</PartNumber></Part>" + close));
        assertError(400, "MalformedXML", complete(open + "<Part><PartNumber>x</PartNumber><ETag>e</ETag></Part>" + close));
        assertError(400, "MalformedXML", complete("<!DOCTYPE d [<!ENTITY x SYSTEM \"file:///etc/passwd\">]>"
                + open + partXml(1, "&x;") + close));
        assertError(400, "InvalidRequest", complete(valid, "x-amz-mp-object-size", "6"));
        assertError(501, "NotImplemented", complete(valid, "If-None-Match", "*"));
        assertError(501, "NotImplemented", complete(valid, "x-amz-checksum-crc32", "AAAAAA=="));

        verify(storage, never()).completeUpload(anyString(), anyString(), any());
    }

    @Test
    @DisplayName("Abort is 204 and never deletes the object; storage's refusals become NoSuchUpload and InvalidPart")
    void abortAndErrors() throws Exception {
        assertEquals(204, send(signed(request("DELETE", "/deepstorage/k", "uploadId=" + ID))).getStatus());
        verify(storage).abortUpload("k", ID);
        assertError(404, "NoSuchUpload", send(signed(request("DELETE", "/deepstorage/k", "uploadId="))));
        verify(storage, never()).delete(anyString());

        doThrow(problem(HttpStatus.NOT_FOUND, "Upload not found")).when(storage).abortUpload("gone", ID);
        assertError(404, "NoSuchUpload", send(signed(request("DELETE", "/deepstorage/gone", "uploadId=" + ID))));

        when(storage.completeUpload(anyString(), anyString(), any())).thenThrow(problem(HttpStatus.BAD_REQUEST, "Invalid part"));
        assertError(400, "InvalidPart", complete("<CompleteMultipartUpload>" + partXml(1, M1) + "</CompleteMultipartUpload>"));
    }

    @Test
    @DisplayName("a conditional PutObject hands its conditions to storage, and a refusal is 412 PreconditionFailed")
    void conditionalPut() throws Exception {
        when(storage.upload(anyString(), any(), anyLong(), any(InputStream.class), any(), any(), isNull(), eq("*")))
                .thenThrow(problem(HttpStatus.PRECONDITION_FAILED, "Precondition failed"));
        MockHttpServletRequest create = request("PUT", "/deepstorage/k", null);
        create.addHeader("If-None-Match", "*");
        assertError(412, "PreconditionFailed", send(signed(create)));

        when(storage.upload(anyString(), any(), anyLong(), any(InputStream.class), any(), any(), eq("\"" + M1 + "\""), isNull()))
                .thenReturn(stored("k", M2));
        MockHttpServletRequest replace = request("PUT", "/deepstorage/k", null);
        replace.addHeader("If-Match", "\"" + M1 + "\"");
        assertEquals(200, send(signed(replace)).getStatus());

        MockHttpServletRequest unsupported = request("PUT", "/deepstorage/k", null);
        unsupported.addHeader("If-None-Match", "\"" + M1 + "\"");
        assertError(501, "NotImplemented", send(signed(unsupported)));
    }
}
