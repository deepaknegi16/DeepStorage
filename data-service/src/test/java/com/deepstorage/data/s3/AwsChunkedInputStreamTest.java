package com.deepstorage.data.s3;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The signed-chunk cases use AWS's documented streaming-upload example (66,560 bytes of 'a' in a
 * 64 KiB and a 1 KiB chunk); the trailer cases build bodies the way the SDKs frame them.
 */
class AwsChunkedInputStreamTest {

    private static final String SEED = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9";
    private static final String SIG1 = "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648";
    private static final String SIG2 = "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497";
    private static final String SIG_FINAL = "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9";

    /** The example's request, verified for real, so the chunk chain starts from a checked seed. */
    private static SigV4.Verified awsExampleSigning() {
        MockHttpServletRequest request = new MockHttpServletRequest("PUT", "/examplebucket/chunkObject.txt");
        request.addHeader("Host", "s3.amazonaws.com");
        request.addHeader("x-amz-date", "20130524T000000Z");
        request.addHeader("x-amz-storage-class", "REDUCED_REDUNDANCY");
        request.addHeader("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD");
        request.addHeader("Content-Encoding", "aws-chunked");
        request.addHeader("x-amz-decoded-content-length", "66560");
        request.addHeader("Content-Length", "66824");
        request.addHeader("Authorization", "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,"
                + "SignedHeaders=content-encoding;content-length;host;x-amz-content-sha256;x-amz-date;"
                + "x-amz-decoded-content-length;x-amz-storage-class,Signature=" + SEED);
        return new SigV4(SigV4Test.ACCESS_KEY, SigV4Test.SECRET_KEY, Duration.ofMinutes(15))
                .verify(request, SigV4Test.SIGNED_AT);
    }

    private static byte[] awsExampleBody(String sig1, String sig2, String sigFinal, int secondChunk) {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes(("10000;chunk-signature=" + sig1 + "\r\n").getBytes(StandardCharsets.US_ASCII));
        body.writeBytes(a(65536));
        body.writeBytes(("\r\n" + Integer.toHexString(secondChunk) + ";chunk-signature=" + sig2 + "\r\n")
                .getBytes(StandardCharsets.US_ASCII));
        body.writeBytes(a(secondChunk));
        body.writeBytes(("\r\n0;chunk-signature=" + sigFinal + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        return body.toByteArray();
    }

    private static byte[] a(int n) {
        byte[] bytes = new byte[n];
        Arrays.fill(bytes, (byte) 'a');
        return bytes;
    }

    private static byte[] drain(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1000];   // not a divisor of either chunk, so reads straddle boundaries
        for (int n; (n = in.read(buf)) >= 0; ) {
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    private static String code(Exception e) {
        return ((S3StreamException) e).error().code();
    }

    @Test
    @DisplayName("AWS example: a signed aws-chunked body decodes, every chunk signature checked")
    void awsStreamingExample() throws IOException {
        SigV4.Verified signing = awsExampleSigning();
        assertEquals(SEED, signing.signature());

        byte[] decoded = drain(new AwsChunkedInputStream(new ByteArrayInputStream(awsExampleBody(SIG1, SIG2, SIG_FINAL, 1024)),
                AwsChunkedInputStream.Mode.SIGNED, signing, 66560, null));

        assertArrayEquals(a(66560), decoded);
    }

    @Test
    @DisplayName("a bad signature on the last data chunk or on the final chunk fails before end of stream")
    void badSignatureFailsBeforeEnd() {
        SigV4.Verified signing = awsExampleSigning();
        for (byte[] body : new byte[][]{
                awsExampleBody(SIG1, SIG1, SIG_FINAL, 1024),
                awsExampleBody(SIG1, SIG2, SIG1, 1024)}) {
            AwsChunkedInputStream in = new AwsChunkedInputStream(new ByteArrayInputStream(body),
                    AwsChunkedInputStream.Mode.SIGNED, signing, 66560, null);
            assertEquals("SignatureDoesNotMatch", code(assertThrows(S3StreamException.class, () -> drain(in))));
        }
    }

    @Test
    @DisplayName("altered data under an otherwise valid chunk signature is caught")
    void alteredData() {
        byte[] body = awsExampleBody(SIG1, SIG2, SIG_FINAL, 1024);
        body[100] = 'b';
        AwsChunkedInputStream in = new AwsChunkedInputStream(new ByteArrayInputStream(body),
                AwsChunkedInputStream.Mode.SIGNED, awsExampleSigning(), 66560, null);
        assertEquals("SignatureDoesNotMatch", code(assertThrows(S3StreamException.class, () -> drain(in))));
    }

    @Test
    @DisplayName("a decoded length that disagrees with x-amz-decoded-content-length, or a truncated body, fails")
    void lengthAndTruncation() {
        AwsChunkedInputStream wrongLength = new AwsChunkedInputStream(
                new ByteArrayInputStream(awsExampleBody(SIG1, SIG2, SIG_FINAL, 1024)),
                AwsChunkedInputStream.Mode.SIGNED, awsExampleSigning(), 66561, null);
        assertEquals("IncompleteBody", code(assertThrows(S3StreamException.class, () -> drain(wrongLength))));

        byte[] body = awsExampleBody(SIG1, SIG2, SIG_FINAL, 1024);
        AwsChunkedInputStream truncated = new AwsChunkedInputStream(
                new ByteArrayInputStream(Arrays.copyOf(body, 40_000)),
                AwsChunkedInputStream.Mode.SIGNED, awsExampleSigning(), 66560, null);
        assertEquals("IncompleteBody", code(assertThrows(S3StreamException.class, () -> drain(truncated))));
    }

    // --- trailers ------------------------------------------------------------------------------

    private static byte[] unsignedTrailerBody(byte[] data, String trailerName, String trailerValue) {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        int half = data.length / 2;
        for (byte[] chunk : new byte[][]{Arrays.copyOfRange(data, 0, half), Arrays.copyOfRange(data, half, data.length)}) {
            body.writeBytes((Integer.toHexString(chunk.length) + "\r\n").getBytes(StandardCharsets.US_ASCII));
            body.writeBytes(chunk);
            body.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
        }
        body.writeBytes(("0\r\n" + trailerName + ":" + trailerValue + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        return body.toByteArray();
    }

    private static String crc32Base64(byte[] data) {
        Checksums.Running crc = Checksums.start("crc32");
        crc.update(data, 0, data.length);
        return crc.base64();
    }

    @Test
    @DisplayName("STREAMING-UNSIGNED-PAYLOAD-TRAILER: unsigned chunks, CRC32 trailer checked")
    void unsignedTrailer() throws IOException {
        byte[] data = "hello, trailer world".repeat(500).getBytes(StandardCharsets.UTF_8);
        SigV4.Verified signing = awsExampleSigning();

        byte[] decoded = drain(new AwsChunkedInputStream(
                new ByteArrayInputStream(unsignedTrailerBody(data, "x-amz-checksum-crc32", crc32Base64(data))),
                AwsChunkedInputStream.Mode.UNSIGNED_TRAILER, signing, data.length, "x-amz-checksum-crc32"));
        assertArrayEquals(data, decoded);

        AwsChunkedInputStream bad = new AwsChunkedInputStream(
                new ByteArrayInputStream(unsignedTrailerBody(data, "x-amz-checksum-crc32", "AAAAAA==")),
                AwsChunkedInputStream.Mode.UNSIGNED_TRAILER, signing, data.length, "x-amz-checksum-crc32");
        assertEquals("BadDigest", code(assertThrows(S3StreamException.class, () -> drain(bad))));

        AwsChunkedInputStream missing = new AwsChunkedInputStream(
                new ByteArrayInputStream(unsignedTrailerBody(data, "x-amz-checksum-sha256", "AAAA")),
                AwsChunkedInputStream.Mode.UNSIGNED_TRAILER, signing, data.length, "x-amz-checksum-crc32");
        assertEquals("InvalidRequest", code(assertThrows(S3StreamException.class, () -> drain(missing))));
    }

    @Test
    @DisplayName("STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER: chunks and the trailer signed in one chain")
    void signedTrailer() throws IOException {
        SigV4.Verified signing = awsExampleSigning();
        byte[] data = "signed trailer payload".getBytes(StandardCharsets.UTF_8);
        String crc = crc32Base64(data);

        String chunkSig = chunkSignature(signing, signing.signature(), data);
        String finalSig = chunkSignature(signing, chunkSig, new byte[0]);
        String trailerSig = HexFormat.of().formatHex(SigV4.hmac(signing.signingKey(),
                "AWS4-HMAC-SHA256-TRAILER\n" + signing.amzDate() + "\n" + signing.scope() + "\n" + finalSig + "\n"
                        + SigV4.sha256Hex("x-amz-checksum-crc32:" + crc + "\n")));
        String good = Integer.toHexString(data.length) + ";chunk-signature=" + chunkSig + "\r\n"
                + new String(data, StandardCharsets.US_ASCII) + "\r\n0;chunk-signature=" + finalSig + "\r\n"
                + "x-amz-checksum-crc32:" + crc + "\r\nx-amz-trailer-signature:" + trailerSig + "\r\n\r\n";

        assertArrayEquals(data, drain(new AwsChunkedInputStream(
                new ByteArrayInputStream(good.getBytes(StandardCharsets.US_ASCII)),
                AwsChunkedInputStream.Mode.SIGNED_TRAILER, signing, data.length, "x-amz-checksum-crc32")));

        String forgedTrailer = good.replace(trailerSig, SIG1);
        AwsChunkedInputStream forged = new AwsChunkedInputStream(
                new ByteArrayInputStream(forgedTrailer.getBytes(StandardCharsets.US_ASCII)),
                AwsChunkedInputStream.Mode.SIGNED_TRAILER, signing, data.length, "x-amz-checksum-crc32");
        assertEquals("SignatureDoesNotMatch", code(assertThrows(S3StreamException.class, () -> drain(forged))));
    }

    private static String chunkSignature(SigV4.Verified signing, String previous, byte[] data) {
        return HexFormat.of().formatHex(SigV4.hmac(signing.signingKey(), "AWS4-HMAC-SHA256-PAYLOAD\n"
                + signing.amzDate() + "\n" + signing.scope() + "\n" + previous + "\n" + SigV4.EMPTY_SHA256 + "\n"
                + SigV4.sha256Hex(data)));
    }

    @Test
    @DisplayName("the streaming markers map to their modes, and nothing else does")
    void modes() {
        assertEquals(AwsChunkedInputStream.Mode.SIGNED, AwsChunkedInputStream.modeFor("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"));
        assertEquals(AwsChunkedInputStream.Mode.UNSIGNED_TRAILER, AwsChunkedInputStream.modeFor("STREAMING-UNSIGNED-PAYLOAD-TRAILER"));
        assertEquals(null, AwsChunkedInputStream.modeFor("UNSIGNED-PAYLOAD"));
    }
}
