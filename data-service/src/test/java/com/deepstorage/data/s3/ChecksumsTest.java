package com.deepstorage.data.s3;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Each algorithm against its published check value for "123456789". */
class ChecksumsTest {

    private static final byte[] CHECK = "123456789".getBytes(StandardCharsets.US_ASCII);

    private static String of(String algorithm) {
        Checksums.Running running = Checksums.start(algorithm);
        running.update(CHECK, 0, 4);
        running.update(CHECK, 4, CHECK.length - 4);   // split, so incremental update is exercised
        return running.base64();
    }

    private static String base64OfHex(String hex) {
        return Base64.getEncoder().encodeToString(java.util.HexFormat.of().parseHex(hex));
    }

    @Test
    @DisplayName("CRC32, CRC32C and CRC64/NVME match their check values")
    void crcs() {
        assertEquals(base64OfHex("cbf43926"), of("crc32"));
        assertEquals(base64OfHex("e3069283"), of("crc32c"));
        assertEquals(base64OfHex("ae8b14860a799888"), of("crc64nvme"));
    }

    @Test
    @DisplayName("SHA-1 and SHA-256 are the plain digests")
    void digests() {
        assertEquals(base64OfHex("f7c3bc1d808e04732adf679965ccc34ca7ae3441"), of("sha1"));
        assertEquals(base64OfHex("15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225"), of("sha256"));
    }

    @Test
    @DisplayName("header names map to algorithms; the type and algorithm headers are not checksums")
    void headerNames() {
        assertEquals("crc32", Checksums.algorithmOf("X-Amz-Checksum-CRC32"));
        assertNull(Checksums.algorithmOf("x-amz-checksum-type"));
        assertNull(Checksums.algorithmOf("x-amz-checksum-algorithm"));
        assertNull(Checksums.algorithmOf("content-md5"));
        assertEquals("InvalidRequest", assertThrows(S3Exception.class, () -> Checksums.start("md4")).code());
    }

    @Test
    @DisplayName("a plain body with a wrong checksum header fails when it ends, not before")
    void verifyingStream() throws IOException {
        new ChecksumVerifyingInputStream(new ByteArrayInputStream(CHECK), "crc32", of("crc32"))
                .transferTo(OutputStream.nullOutputStream());
        S3StreamException thrown = assertThrows(S3StreamException.class, () ->
                new ChecksumVerifyingInputStream(new ByteArrayInputStream(CHECK), "crc32", "AAAAAA==")
                        .transferTo(OutputStream.nullOutputStream()));
        assertEquals("BadDigest", thrown.error().code());
    }
}
