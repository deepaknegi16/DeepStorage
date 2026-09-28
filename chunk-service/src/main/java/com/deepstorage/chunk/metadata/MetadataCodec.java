package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.ObjectMetadata;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * Binary encoding for the values stored in the metadata KV.
 *
 * <h2>Why not JSON</h2>
 * This is a durable on-disk format: bytes written today must still decode after a library
 * upgrade years from now. Delegating that to a JSON mapper would make the format depend on the
 * mapper's conventions &mdash; how it renders an {@link Instant}, whether it tolerates unknown or
 * reordered fields, what its defaults are next major version. An explicit codec makes the format
 * ours, and the leading version byte makes changing it a deliberate, detectable act rather than
 * a silent incompatibility.
 *
 * <p>It is also materially smaller. Chunk hashes dominate the payload &mdash; one per 4 MiB of
 * object &mdash; and storing each as 32 raw bytes rather than 64 hex characters halves the
 * metadata for large objects. A 1 TiB object has ~262,000 chunks: ~8 MiB of hashes here versus
 * ~17 MiB as hex text.
 *
 * <h2>Object record layout</h2>
 * <pre>
 *   u8    version                  (currently 1)
 *   utf   key                      (DataOutput modified UTF-8, length-prefixed)
 *   i64   size
 *   utf   contentType
 *   i64   createdAt epoch seconds
 *   i32   createdAt nanos-of-second
 *   i32   chunk count
 *   32B   chunk hash, raw          x chunk count, in order
 *   32B   etag, raw
 * </pre>
 *
 * <p>The etag trails the chunk list so that decoding is a single forward pass with no seeking.
 *
 * <h2>Reference-count layout</h2>
 * A big-endian {@code i64}. Eight bytes rather than four because a count is the number of chunk
 * <em>occurrences</em>, which for a large store of highly duplicated data can exceed what an int
 * holds. Big-endian so that bytewise ordering matches numeric ordering, which costs nothing and
 * keeps the values readable in a hex dump.
 */
final class MetadataCodec {

    /** Bumping this is the only sanctioned way to change the layout above. */
    static final byte VERSION = 1;

    /** SHA-256, so every hash and etag is exactly this many raw bytes. */
    private static final int HASH_BYTES = 32;

    private static final HexFormat HEX = HexFormat.of();

    private MetadataCodec() {
    }

    static byte[] encodeKey(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }

    static String decodeKey(byte[] key) {
        return new String(key, StandardCharsets.UTF_8);
    }

    static byte[] encodeObject(ObjectMetadata metadata) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64 + metadata.chunkHashes().size() * HASH_BYTES);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(VERSION);
            out.writeUTF(metadata.key());
            out.writeLong(metadata.size());
            out.writeUTF(metadata.contentType());
            out.writeLong(metadata.createdAt().getEpochSecond());
            out.writeInt(metadata.createdAt().getNano());
            out.writeInt(metadata.chunkHashes().size());
            for (String hash : metadata.chunkHashes()) {
                out.write(hashToBytes(hash));
            }
            out.write(hashToBytes(metadata.etag()));
        } catch (IOException e) {
            throw new UncheckedIOException("Encoding metadata for " + metadata.key() + " failed", e);
        }
        return bytes.toByteArray();
    }

    static ObjectMetadata decodeObject(byte[] value) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(value))) {
            byte version = in.readByte();
            if (version != VERSION) {
                // Refuse rather than guess. A store written by a newer build is not something
                // this one can interpret, and a partial read would surface later as a corrupt
                // chunk list pointing at blobs that do not exist.
                throw new IllegalStateException(
                        "Unsupported metadata record version " + version + "; this build writes " + VERSION);
            }
            String key = in.readUTF();
            long size = in.readLong();
            String contentType = in.readUTF();
            Instant createdAt = Instant.ofEpochSecond(in.readLong(), in.readInt());
            int chunkCount = in.readInt();
            if (chunkCount < 0) {
                throw new IllegalStateException("Corrupt metadata record for " + key + ": chunk count " + chunkCount);
            }
            List<String> chunkHashes = new ArrayList<>(chunkCount);
            for (int i = 0; i < chunkCount; i++) {
                chunkHashes.add(readHash(in));
            }
            String etag = readHash(in);
            return new ObjectMetadata(key, size, etag, contentType, createdAt, chunkHashes);
        } catch (IOException e) {
            throw new UncheckedIOException("Decoding a metadata record failed", e);
        }
    }

    static byte[] encodeRefCount(long count) {
        byte[] out = new byte[Long.BYTES];
        for (int i = Long.BYTES - 1; i >= 0; i--) {
            out[i] = (byte) (count & 0xFF);
            count >>>= 8;
        }
        return out;
    }

    static long decodeRefCount(byte[] value) {
        if (value.length != Long.BYTES) {
            throw new IllegalStateException("Corrupt reference count: expected 8 bytes, got " + value.length);
        }
        long count = 0;
        for (byte b : value) {
            count = (count << 8) | (b & 0xFF);
        }
        return count;
    }

    private static byte[] hashToBytes(String hex) {
        byte[] raw = HEX.parseHex(hex);
        if (raw.length != HASH_BYTES) {
            throw new IllegalArgumentException(
                    "Expected a " + HASH_BYTES + "-byte SHA-256 hash, got " + raw.length + " bytes: " + hex);
        }
        return raw;
    }

    private static String readHash(DataInputStream in) throws IOException {
        byte[] raw = new byte[HASH_BYTES];
        in.readFully(raw);
        return HEX.formatHex(raw);
    }
}
