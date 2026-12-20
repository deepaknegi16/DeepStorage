package com.deepstorage.data.s3;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Decodes an {@code aws-chunked} request body to the object's bytes, verifying it as it goes.
 *
 * <pre>
 *   hex-size[;chunk-signature=sig] CRLF  data  CRLF      repeated
 *   0[;chunk-signature=sig] CRLF                         the final, empty chunk
 *   [name:value CRLF ...]                                trailers: a checksum, and its signature
 *   CRLF
 * </pre>
 *
 * Three framings, named by {@code x-amz-content-sha256}:
 * <ul>
 *   <li>{@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD}: every chunk is signed, each signature chained
 *       from the previous one, starting from the request's own.</li>
 *   <li>{@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER}: the same, plus a signed checksum
 *       trailer.</li>
 *   <li>{@code STREAMING-UNSIGNED-PAYLOAD-TRAILER}: unsigned chunks and a checksum trailer, which
 *       recent AWS SDKs send by default.</li>
 * </ul>
 *
 * <h2>When failures surface</h2>
 * A chunk's signature can only be checked once the chunk has been read, by which time its bytes
 * have been passed on. That is safe because nothing is committed until the stream ends cleanly:
 * every check, including the final chunk's signature, the checksum trailer and the decoded length,
 * runs before {@code read} reports end of stream. A failure throws an {@link S3StreamException}
 * instead, the storage hop is aborted mid-body, and the upload is unwound.
 */
final class AwsChunkedInputStream extends InputStream {

    enum Mode { SIGNED, SIGNED_TRAILER, UNSIGNED_TRAILER }

    private static final int MAX_LINE = 4096;
    private static final HexFormat HEX = HexFormat.of();

    private final InputStream in;
    private final Mode mode;
    private final SigV4.Verified signing;
    private final long decodedLength;
    /** Lowercase trailer header name announced in {@code x-amz-trailer}, or null. */
    private final String trailerName;
    private final Checksums.Running checksum;

    private String previousSignature;
    private long chunkRemaining;
    private String chunkSignature;
    private MessageDigest chunkDigest;
    private long decoded;
    private boolean done;

    /**
     * @param decodedLength {@code x-amz-decoded-content-length}, or -1 if not given
     * @param trailer       {@code x-amz-trailer}, or null
     */
    AwsChunkedInputStream(InputStream in, Mode mode, SigV4.Verified signing, long decodedLength, String trailer) {
        this.in = in;
        this.mode = mode;
        this.signing = signing;
        this.decodedLength = decodedLength;
        this.trailerName = trailer == null || trailer.isBlank() ? null : trailer.strip().toLowerCase(Locale.ROOT);
        if (mode != Mode.SIGNED && trailerName == null) {
            throw S3Exception.invalidRequest("A trailer payload needs an x-amz-trailer header.");
        }
        String algorithm = trailerName == null ? null : Checksums.algorithmOf(trailerName);
        if (trailerName != null && algorithm == null) {
            throw S3Exception.invalidRequest("Unsupported trailer: " + trailer);
        }
        this.checksum = algorithm == null ? null : Checksums.start(algorithm);
        this.previousSignature = signing.signature();
    }

    static Mode modeFor(String payloadHash) {
        return switch (payloadHash) {
            case "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" -> Mode.SIGNED;
            case "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" -> Mode.SIGNED_TRAILER;
            case "STREAMING-UNSIGNED-PAYLOAD-TRAILER" -> Mode.UNSIGNED_TRAILER;
            default -> null;
        };
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] buf, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        while (!done && chunkRemaining == 0) {
            nextChunk();
        }
        if (done) {
            return -1;
        }
        int n = in.read(buf, off, (int) Math.min(len, chunkRemaining));
        if (n < 0) {
            throw fail(400, "IncompleteBody", "The request body ended inside a chunk.");
        }
        if (chunkDigest != null) {
            chunkDigest.update(buf, off, n);
        }
        if (checksum != null) {
            checksum.update(buf, off, n);
        }
        chunkRemaining -= n;
        decoded += n;
        if (chunkRemaining == 0) {
            endChunk();
        }
        return n;
    }

    /** Reads the next chunk header; on the final chunk, verifies everything that is left. */
    private void nextChunk() throws IOException {
        String header = readLine();
        int semicolon = header.indexOf(';');
        String sizeHex = semicolon < 0 ? header : header.substring(0, semicolon);
        long size;
        try {
            size = Long.parseLong(sizeHex.strip(), 16);
        } catch (NumberFormatException e) {
            throw fail(400, "InvalidRequest", "Malformed aws-chunked chunk header.");
        }
        if (size < 0) {
            throw fail(400, "InvalidRequest", "Malformed aws-chunked chunk size.");
        }
        chunkSignature = null;
        if (semicolon >= 0) {
            String extension = header.substring(semicolon + 1).strip();
            if (extension.startsWith("chunk-signature=")) {
                chunkSignature = extension.substring("chunk-signature=".length());
            }
        }
        boolean signed = mode != Mode.UNSIGNED_TRAILER;
        if (signed && chunkSignature == null) {
            throw fail(403, "SignatureDoesNotMatch", "A chunk of a signed aws-chunked body has no signature.");
        }
        chunkDigest = signed ? sha256() : null;
        chunkRemaining = size;
        if (size > 0) {
            return;
        }
        // The final chunk: its signature covers no data.
        if (signed) {
            verifyChunkSignature();
        }
        if (mode == Mode.SIGNED) {
            expectEmptyLine();
        } else {
            readTrailers();
        }
        if (decodedLength >= 0 && decoded != decodedLength) {
            throw fail(400, "IncompleteBody", "The body decoded to " + decoded
                    + " bytes, but x-amz-decoded-content-length says " + decodedLength + ".");
        }
        done = true;
    }

    private void endChunk() throws IOException {
        expectEmptyLine();   // the CRLF after a chunk's data
        if (mode != Mode.UNSIGNED_TRAILER) {
            verifyChunkSignature();
        }
    }

    private void verifyChunkSignature() throws S3StreamException {
        String stringToSign = "AWS4-HMAC-SHA256-PAYLOAD\n" + signing.amzDate() + "\n" + signing.scope() + "\n"
                + previousSignature + "\n" + SigV4.EMPTY_SHA256 + "\n" + HEX.formatHex(chunkDigest.digest());
        String expected = HEX.formatHex(SigV4.hmac(signing.signingKey(), stringToSign));
        if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII),
                chunkSignature.toLowerCase(Locale.ROOT).getBytes(StandardCharsets.US_ASCII))) {
            throw new S3StreamException(S3Exception.signatureMismatch());
        }
        previousSignature = expected;
    }

    /** "name:value" lines up to the blank one: the checksum, then, if signed, its signature. */
    private void readTrailers() throws IOException {
        Map<String, String> trailers = new LinkedHashMap<>();
        String trailerSignature = null;
        for (String line = readLine(); !line.isEmpty(); line = readLine()) {
            int colon = line.indexOf(':');
            if (colon <= 0) {
                throw fail(400, "InvalidRequest", "Malformed trailer line.");
            }
            String name = line.substring(0, colon).strip().toLowerCase(Locale.ROOT);
            String value = line.substring(colon + 1).strip();
            if (name.equals("x-amz-trailer-signature")) {
                trailerSignature = value;
            } else {
                trailers.put(name, value);
            }
        }
        String declared = trailers.get(trailerName);
        if (declared == null) {
            throw fail(400, "InvalidRequest", "The body did not carry the trailer x-amz-trailer announced: " + trailerName);
        }
        if (mode == Mode.SIGNED_TRAILER) {
            if (trailerSignature == null) {
                throw fail(403, "SignatureDoesNotMatch", "The trailer of a signed aws-chunked body has no signature.");
            }
            StringBuilder canonical = new StringBuilder();
            trailers.forEach((name, value) -> canonical.append(name).append(':').append(value).append('\n'));
            String stringToSign = "AWS4-HMAC-SHA256-TRAILER\n" + signing.amzDate() + "\n" + signing.scope() + "\n"
                    + previousSignature + "\n" + SigV4.sha256Hex(canonical.toString());
            String expected = HEX.formatHex(SigV4.hmac(signing.signingKey(), stringToSign));
            if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII),
                    trailerSignature.toLowerCase(Locale.ROOT).getBytes(StandardCharsets.US_ASCII))) {
                throw new S3StreamException(S3Exception.signatureMismatch());
            }
        }
        if (!declared.equals(checksum.base64())) {
            throw fail(400, "BadDigest", "The " + trailerName.substring("x-amz-checksum-".length()).toUpperCase(Locale.ROOT)
                    + " you specified did not match the calculated checksum.");
        }
    }

    private void expectEmptyLine() throws IOException {
        if (!readLine().isEmpty()) {
            throw fail(400, "InvalidRequest", "Malformed aws-chunked body: expected CRLF.");
        }
    }

    /** One CRLF-terminated ASCII line, without the CRLF. */
    private String readLine() throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream(96);
        while (true) {
            int b = in.read();
            if (b < 0) {
                throw fail(400, "IncompleteBody", "The request body ended before the aws-chunked framing did.");
            }
            if (b == '\r') {
                if (in.read() != '\n') {
                    throw fail(400, "InvalidRequest", "Malformed aws-chunked body: CR without LF.");
                }
                return line.toString(StandardCharsets.US_ASCII);
            }
            if (line.size() == MAX_LINE) {
                throw fail(400, "InvalidRequest", "An aws-chunked header line is too long.");
            }
            line.write(b);
        }
    }

    private static S3StreamException fail(int status, String code, String message) {
        return new S3StreamException(new S3Exception(status, code, message));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
    }

    @Override
    public void close() throws IOException {
        in.close();
    }
}
