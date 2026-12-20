package com.deepstorage.data.s3;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Locale;
import java.util.zip.CRC32;
import java.util.zip.CRC32C;
import java.util.zip.Checksum;

/**
 * The flexible checksums S3 clients send, as {@code x-amz-checksum-<algorithm>} headers or
 * trailers: base64 of the big-endian checksum of the object's bytes. AWS SDKs send CRC32 by default.
 */
final class Checksums {

    private Checksums() {
    }

    /** A running checksum of one algorithm. */
    interface Running {
        void update(byte[] buf, int off, int len);

        /** Base64 of the result, as the header carries it. */
        String base64();
    }

    /** @return the algorithm named by a header such as {@code x-amz-checksum-crc32}, or null if it is not one */
    static String algorithmOf(String headerName) {
        String lower = headerName.toLowerCase(Locale.ROOT);
        return lower.startsWith("x-amz-checksum-") && !lower.equals("x-amz-checksum-type")
                && !lower.equals("x-amz-checksum-algorithm")
                ? lower.substring("x-amz-checksum-".length()) : null;
    }

    /** @throws S3Exception if the algorithm is not one S3 defines */
    static Running start(String algorithm) {
        return switch (algorithm) {
            case "crc32" -> crc(new CRC32(), 4);
            case "crc32c" -> crc(new CRC32C(), 4);
            case "crc64nvme" -> new Crc64Nvme();
            case "sha1" -> digest("SHA-1");
            case "sha256" -> digest("SHA-256");
            default -> throw S3Exception.invalidRequest("Unknown checksum algorithm: " + algorithm);
        };
    }

    private static Running crc(Checksum checksum, int bytes) {
        return new Running() {
            @Override
            public void update(byte[] buf, int off, int len) {
                checksum.update(buf, off, len);
            }

            @Override
            public String base64() {
                return Base64.getEncoder().encodeToString(bigEndian(checksum.getValue(), bytes));
            }
        };
    }

    private static Running digest(String name) {
        MessageDigest md;
        try {
            md = MessageDigest.getInstance(name);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(name + " is required by every Java platform", e);
        }
        return new Running() {
            @Override
            public void update(byte[] buf, int off, int len) {
                md.update(buf, off, len);
            }

            @Override
            public String base64() {
                return Base64.getEncoder().encodeToString(md.digest());
            }
        };
    }

    private static byte[] bigEndian(long value, int bytes) {
        byte[] out = new byte[bytes];
        for (int i = bytes - 1; i >= 0; i--) {
            out[i] = (byte) value;
            value >>>= 8;
        }
        return out;
    }

    /**
     * CRC-64/NVME (reflected polynomial 0x9A6C9329AC4BC9B5, initial and final XOR all ones), which the
     * JDK does not provide. Table-driven, a byte at a time: fast enough for a checksum that is
     * computed while the same bytes are also SHA-256'd downstream.
     */
    static final class Crc64Nvme implements Running {
        private static final long[] TABLE = new long[256];

        static {
            for (int i = 0; i < 256; i++) {
                long crc = i;
                for (int bit = 0; bit < 8; bit++) {
                    crc = (crc & 1) != 0 ? (crc >>> 1) ^ 0x9A6C9329AC4BC9B5L : crc >>> 1;
                }
                TABLE[i] = crc;
            }
        }

        private long crc = ~0L;

        @Override
        public void update(byte[] buf, int off, int len) {
            for (int i = off; i < off + len; i++) {
                crc = TABLE[(int) ((crc ^ buf[i]) & 0xFF)] ^ (crc >>> 8);
            }
        }

        long value() {
            return ~crc;
        }

        @Override
        public String base64() {
            return Base64.getEncoder().encodeToString(bigEndian(value(), 8));
        }
    }
}
