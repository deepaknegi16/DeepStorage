package com.deepstorage.data.s3;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Locale;

/**
 * Passes a plain body through, checking it against an {@code x-amz-checksum-*} header. The check
 * runs before end of stream is reported, so a mismatch aborts the storage hop and nothing commits;
 * see {@link AwsChunkedInputStream} for why that ordering is what matters.
 */
final class ChecksumVerifyingInputStream extends FilterInputStream {

    private final String algorithm;
    private final String expected;
    private final Checksums.Running running;
    private boolean verified;

    ChecksumVerifyingInputStream(InputStream in, String algorithm, String expectedBase64) {
        super(in);
        this.algorithm = algorithm;
        this.expected = expectedBase64.strip();
        this.running = Checksums.start(algorithm);
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] buf, int off, int len) throws IOException {
        int n = in.read(buf, off, len);
        if (n > 0) {
            running.update(buf, off, n);
        } else if (n < 0 && !verified) {
            verified = true;
            if (!expected.equals(running.base64())) {
                throw new S3StreamException(new S3Exception(400, "BadDigest", "The " + algorithm.toUpperCase(Locale.ROOT)
                        + " you specified did not match the calculated checksum."));
            }
        }
        return n;
    }

    @Override
    public long skip(long n) {
        throw new UnsupportedOperationException("a verified body must be read, not skipped");
    }

    @Override
    public boolean markSupported() {
        return false;
    }
}
