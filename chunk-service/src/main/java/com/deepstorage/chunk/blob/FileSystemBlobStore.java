package com.deepstorage.chunk.blob;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Stores each chunk as one file at {@code <root>/blobs/ab/cd/<hex>}.
 *
 * <p>The two-level fan-out keeps directory sizes workable: a flat directory of hundreds of
 * thousands of entries degrades listing and lookup on most filesystems.
 *
 * <p>Writes stage into {@code <root>/tmp} and land with an atomic rename, so a reader never
 * observes a partially-written blob and a crash mid-write leaves a stray temp file rather than
 * a corrupt blob addressed by a hash that does not match its content.
 *
 * <p>Known durability gap for this milestone: the blob file itself is fsynced before the
 * rename, but Java has no portable way to fsync the <em>parent directory</em>, so on some
 * filesystems a crash immediately after the rename can lose the directory entry while the
 * metadata KV still references the hash. Acceptable while metadata is itself in memory and
 * lost on restart; both need fixing together.
 */
public final class FileSystemBlobStore implements BlobStore {

    private static final Logger log = LoggerFactory.getLogger(FileSystemBlobStore.class);

    private static final int HASH_HEX_LENGTH = 64;   // SHA-256

    private final Path blobsDir;
    private final Path tmpDir;
    private final Path quarantineDir;

    public FileSystemBlobStore(Path root) throws IOException {
        this.blobsDir = root.resolve("blobs");
        // Deliberately under the same root: ATOMIC_MOVE only works within one filesystem, and
        // the system temp directory is frequently a different one.
        this.tmpDir = root.resolve("tmp");
        // Outside blobs/, so neither reads nor the orphan sweep ever see a quarantined file.
        this.quarantineDir = root.resolve("quarantine");
        Files.createDirectories(blobsDir);
        Files.createDirectories(tmpDir);
        log.info("Blob store ready at {}", root.toAbsolutePath());
    }

    @Override
    public boolean put(String hash, byte[] buf, int off, int len) throws IOException {
        if (holds(hash, len)) {
            return false;
        }
        Staged staged = stage(hash, buf, off, len);
        try {
            sync(staged);
            publish(staged);
        } finally {
            discard(staged);   // a no-op once published: the staging file has been renamed away
        }
        return true;
    }

    @Override
    public boolean holds(String hash, long length) throws IOException {
        return isIntact(pathFor(hash), length);
    }

    private record StagedFile(String hash, Path file) implements Staged {
    }

    @Override
    public Staged stage(String hash, byte[] buf, int off, int len) throws IOException {
        pathFor(hash);   // validates the hash before it becomes part of a file name
        Path tmp = tmpDir.resolve(hash + "." + UUID.randomUUID() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            java.nio.ByteBuffer src = java.nio.ByteBuffer.wrap(buf, off, len);
            while (src.hasRemaining()) {
                ch.write(src);
            }
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(tmp);
            throw e;
        }
        return new StagedFile(hash, tmp);
    }

    @Override
    public void sync(Staged staged) throws IOException {
        // On macOS, JDK 25's force(true) is a full drive-cache flush (F_FULLFSYNC): measured at
        // ~5 ms per 4 MiB file against ~1.8 ms for a plain fsync, which would not survive power
        // loss. So this is genuinely durable, and genuinely the expensive step.
        try (FileChannel ch = FileChannel.open(file(staged), StandardOpenOption.WRITE)) {
            ch.force(true);
        }
    }

    @Override
    public void publish(Staged staged) throws IOException {
        Path target = pathFor(staged.hash());
        Files.createDirectories(target.getParent());
        // REPLACE_EXISTING makes a concurrent write of the same hash harmless: both writers
        // produced byte-identical content, so whichever rename lands last is still correct.
        Files.move(file(staged), target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    @Override
    public void discard(Staged staged) {
        try {
            Files.deleteIfExists(file(staged));
        } catch (IOException e) {
            log.warn("Could not remove staging file {}; the sweep will", file(staged), e);
        }
    }

    private static Path file(Staged staged) {
        if (!(staged instanceof StagedFile f)) {
            throw new IllegalArgumentException("not staged by this store: " + staged);
        }
        return f.file();
    }

    /**
     * Whether {@code target} already holds a complete blob of {@code len} bytes.
     *
     * <p>A length check, not a content check. Blobs land by atomic rename after an fsync, so the
     * only way a stored blob differs from its content is on-disk damage, and the damage worth
     * catching on the write path is truncation, which a {@code stat} detects. Verifying content
     * would mean reading and hashing the whole blob on every duplicate chunk; detecting bit rot
     * belongs on the read path, where the bytes are read anyway.
     */
    private static boolean isIntact(Path target, long len) throws IOException {
        long size;
        try {
            size = Files.size(target);
        } catch (java.nio.file.NoSuchFileException e) {
            return false;
        }
        if (size != len) {
            log.warn("Blob {} is {} bytes, expected {}; rewriting it", target.getFileName(), size, len);
            return false;
        }
        return true;
    }

    @Override
    public boolean exists(String hash) {
        return Files.exists(pathFor(hash));
    }

    @Override
    public InputStream openRead(String hash) throws IOException {
        return Files.newInputStream(pathFor(hash), StandardOpenOption.READ);
    }

    @Override
    public boolean quarantine(String hash) throws IOException {
        Path source = pathFor(hash);
        Files.createDirectories(quarantineDir);
        // Timestamped, so a blob corrupted again after being repaired does not overwrite the
        // evidence from the first time.
        Path target = quarantineDir.resolve(hash + "." + System.currentTimeMillis());
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            return true;
        } catch (java.nio.file.NoSuchFileException e) {
            return false;
        }
    }

    public Path quarantineDir() {
        return quarantineDir;
    }

    @Override
    public long size(String hash) throws IOException {
        return Files.size(pathFor(hash));
    }

    @Override
    public boolean deleteIfExists(String hash) throws IOException {
        return Files.deleteIfExists(pathFor(hash));
    }

    @Override
    public Stream<String> hashes() throws IOException {
        return Files.walk(blobsDir)
                .filter(Files::isRegularFile)
                .filter(this::isWellPlacedBlob)
                .map(path -> path.getFileName().toString());
    }

    /** A file named like a hash and sitting at the fan-out path that hash maps to. */
    private boolean isWellPlacedBlob(Path file) {
        String name = file.getFileName().toString();
        try {
            return pathFor(name).equals(file);
        } catch (IllegalArgumentException e) {
            return false;   // not a hash: leave it alone
        }
    }

    @Override
    public int deleteStagingOlderThan(Instant cutoff) throws IOException {
        int removed = 0;
        try (Stream<Path> staged = Files.list(tmpDir)) {
            for (Path file : (Iterable<Path>) staged::iterator) {
                try {
                    if (Files.isRegularFile(file)
                            && Files.getLastModifiedTime(file).toInstant().isBefore(cutoff)
                            && Files.deleteIfExists(file)) {
                        removed++;
                    }
                } catch (java.nio.file.NoSuchFileException e) {
                    // Renamed into place or removed between the listing and now: nothing to do.
                }
            }
        }
        return removed;
    }

    /** Visible for tests: where a given hash lives on disk. */
    public Path pathFor(String hash) {
        validate(hash);
        return blobsDir.resolve(hash.substring(0, 2))
                .resolve(hash.substring(2, 4))
                .resolve(hash);
    }

    public Path blobsDir() {
        return blobsDir;
    }

    public Path tmpDir() {
        return tmpDir;
    }

    /**
     * Hashes are produced internally, so this should never fire. It exists so that a future
     * caller that forwards an externally supplied hash cannot turn {@code resolve} into a
     * path-traversal primitive.
     */
    private static void validate(String hash) {
        if (hash == null || hash.length() != HASH_HEX_LENGTH) {
            throw new IllegalArgumentException("blob hash must be " + HASH_HEX_LENGTH + " hex chars: " + hash);
        }
        for (int i = 0; i < hash.length(); i++) {
            char c = hash.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
            if (!hex) {
                throw new IllegalArgumentException("blob hash must be lowercase hex: " + hash);
            }
        }
    }
}
