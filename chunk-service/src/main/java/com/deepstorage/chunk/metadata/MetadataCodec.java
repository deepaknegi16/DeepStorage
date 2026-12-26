package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.MultipartUpload;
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
 *   i32   part count               (versions 2 and 3)
 *   u8    has MD5, 0 or 1          (version 3 only)
 *   16B   MD5, raw                 (version 3, when present)
 * </pre>
 *
 * <p>The etag trails the chunk list so that decoding is a single forward pass with no seeking.
 *
 * <p>Version 2 adds the part count of an object assembled from a multipart upload; version 3 adds
 * the object's MD5, which the S3 API reports as its ETag. Each record is written in the oldest
 * version that can hold it: an object with an MD5 needs version 3, a multipart object without one
 * version 2, anything else version 1. Every object stored by this build has an MD5, so a store
 * written by it needs this build or a later one to read.
 *
 * <h2>Upload record layout</h2>
 * Keyed by the upload id, which is therefore not repeated in the value.
 * <pre>
 *   u8    version                  (currently 1)
 *   utf   key
 *   utf   contentType
 *   i64   createdAt epoch seconds,  i32 nanos
 *   i64   updatedAt epoch seconds,  i32 nanos
 * </pre>
 *
 * <h2>Part record layout</h2>
 * Keyed by upload id and part number, which are therefore not repeated in the value.
 * <pre>
 *   u8    version                  (1, or 2 when an MD5 follows)
 *   i64   size
 *   i64   createdAt epoch seconds,  i32 nanos
 *   i32   chunk count
 *   32B   chunk hash, raw          x chunk count, in order
 *   32B   etag, raw
 *   16B   MD5, raw                 (version 2 only)
 * </pre>
 * Every part stored by this build has an MD5. Version 1 parts, from an upload that was in progress
 * when the store was upgraded, still read and still complete.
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

    /** The object layout with a trailing part count; see the class comment. */
    static final byte VERSION_MULTIPART = 2;

    /** The object layout with a part count and an optional MD5; see the class comment. */
    static final byte VERSION_MD5 = 3;

    private static final int MD5_BYTES = 16;

    static final byte UPLOAD_VERSION = 1;
    static final byte PART_VERSION = 1;
    static final byte PART_VERSION_MD5 = 2;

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
            boolean multipart = metadata.parts() > 0;
            boolean hasMd5 = metadata.md5() != null;
            byte version = hasMd5 ? VERSION_MD5 : multipart ? VERSION_MULTIPART : VERSION;
            out.writeByte(version);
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
            if (version >= VERSION_MULTIPART) {
                out.writeInt(metadata.parts());
            }
            if (version == VERSION_MD5) {
                out.writeByte(1);
                out.write(md5ToBytes(metadata.md5()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Encoding metadata for " + metadata.key() + " failed", e);
        }
        return bytes.toByteArray();
    }

    static ObjectMetadata decodeObject(byte[] value) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(value))) {
            byte version = in.readByte();
            if (version != VERSION && version != VERSION_MULTIPART && version != VERSION_MD5) {
                // Refuse rather than guess. A store written by a newer build is not something
                // this one can interpret, and a partial read would surface later as a corrupt
                // chunk list pointing at blobs that do not exist.
                throw new IllegalStateException("Unsupported metadata record version " + version
                        + "; this build reads " + VERSION + " to " + VERSION_MD5);
            }
            String key = in.readUTF();
            long size = in.readLong();
            String contentType = in.readUTF();
            Instant createdAt = Instant.ofEpochSecond(in.readLong(), in.readInt());
            int chunkCount = in.readInt();
            if (chunkCount < 0) {
                throw new IllegalStateException("Corrupt metadata record for " + key + ": chunk count " + chunkCount);
            }
            List<String> chunkHashes = readHashes(in, chunkCount);
            String etag = readHash(in);
            int parts = 0;
            if (version >= VERSION_MULTIPART) {
                parts = in.readInt();
                // Version 2 exists only to carry a part count; version 3 may carry 0.
                if (parts < 0 || (version == VERSION_MULTIPART && parts == 0)) {
                    throw new IllegalStateException("Corrupt metadata record for " + key + ": part count " + parts);
                }
            }
            String md5 = null;
            if (version == VERSION_MD5) {
                byte hasMd5 = in.readByte();
                if (hasMd5 == 1) {
                    md5 = readMd5(in);
                } else if (hasMd5 != 0) {
                    throw new IllegalStateException("Corrupt metadata record for " + key + ": MD5 flag " + hasMd5);
                }
            }
            return new ObjectMetadata(key, size, etag, contentType, createdAt, chunkHashes, parts, md5);
        } catch (IOException e) {
            throw new UncheckedIOException("Decoding a metadata record failed", e);
        }
    }

    static byte[] encodeUpload(MultipartUpload upload) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(UPLOAD_VERSION);
            out.writeUTF(upload.key());
            out.writeUTF(upload.contentType());
            writeInstant(out, upload.createdAt());
            writeInstant(out, upload.updatedAt());
        } catch (IOException e) {
            throw new UncheckedIOException("Encoding upload " + upload.uploadId() + " failed", e);
        }
        return bytes.toByteArray();
    }

    static MultipartUpload decodeUpload(String uploadId, byte[] value) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(value))) {
            requireVersion(in.readByte(), UPLOAD_VERSION, "upload");
            String key = in.readUTF();
            String contentType = in.readUTF();
            Instant createdAt = readInstant(in);
            Instant updatedAt = readInstant(in);
            return new MultipartUpload(uploadId, key, contentType, createdAt, updatedAt);
        } catch (IOException e) {
            throw new UncheckedIOException("Decoding upload " + uploadId + " failed", e);
        }
    }

    static byte[] encodePart(PartMetadata part) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64 + part.chunkHashes().size() * HASH_BYTES);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(part.md5() == null ? PART_VERSION : PART_VERSION_MD5);
            out.writeLong(part.size());
            writeInstant(out, part.createdAt());
            out.writeInt(part.chunkHashes().size());
            for (String hash : part.chunkHashes()) {
                out.write(hashToBytes(hash));
            }
            out.write(hashToBytes(part.etag()));
            if (part.md5() != null) {
                out.write(md5ToBytes(part.md5()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Encoding part " + part.partNumber() + " of " + part.uploadId() + " failed", e);
        }
        return bytes.toByteArray();
    }

    static PartMetadata decodePart(String uploadId, int partNumber, byte[] value) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(value))) {
            byte version = in.readByte();
            if (version != PART_VERSION_MD5) {
                requireVersion(version, PART_VERSION, "part");
            }
            long size = in.readLong();
            Instant createdAt = readInstant(in);
            int chunkCount = in.readInt();
            if (chunkCount < 0) {
                throw new IllegalStateException("Corrupt part record " + partNumber + " of " + uploadId
                        + ": chunk count " + chunkCount);
            }
            List<String> chunkHashes = readHashes(in, chunkCount);
            String etag = readHash(in);
            String md5 = version == PART_VERSION_MD5 ? readMd5(in) : null;
            return new PartMetadata(uploadId, partNumber, size, etag, createdAt, chunkHashes, md5);
        } catch (IOException e) {
            throw new UncheckedIOException("Decoding part " + partNumber + " of " + uploadId + " failed", e);
        }
    }

    private static void requireVersion(byte version, byte expected, String what) {
        if (version != expected) {
            throw new IllegalStateException("Unsupported " + what + " record version " + version
                    + "; this build reads " + expected);
        }
    }

    private static void writeInstant(DataOutputStream out, Instant at) throws IOException {
        out.writeLong(at.getEpochSecond());
        out.writeInt(at.getNano());
    }

    private static Instant readInstant(DataInputStream in) throws IOException {
        return Instant.ofEpochSecond(in.readLong(), in.readInt());
    }

    private static List<String> readHashes(DataInputStream in, int count) throws IOException {
        List<String> hashes = new ArrayList<>(Math.min(count, 1 << 16));
        for (int i = 0; i < count; i++) {
            hashes.add(readHash(in));
        }
        return hashes;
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

    private static byte[] md5ToBytes(String hex) {
        byte[] raw = HEX.parseHex(hex);
        if (raw.length != MD5_BYTES) {
            throw new IllegalArgumentException("Expected a " + MD5_BYTES + "-byte MD5, got " + raw.length + " bytes: " + hex);
        }
        return raw;
    }

    private static String readMd5(DataInputStream in) throws IOException {
        byte[] raw = new byte[MD5_BYTES];
        in.readFully(raw);
        return HEX.formatHex(raw);
    }

    private static String readHash(DataInputStream in) throws IOException {
        byte[] raw = new byte[HASH_BYTES];
        in.readFully(raw);
        return HEX.formatHex(raw);
    }
}
