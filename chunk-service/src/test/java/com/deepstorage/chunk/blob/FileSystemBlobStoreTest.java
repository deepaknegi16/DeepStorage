package com.deepstorage.chunk.blob;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileSystemBlobStoreTest {

    private static final String HASH_A = "a".repeat(64);
    private static final String HASH_B = "0123456789abcdef".repeat(4);

    @TempDir
    Path root;

    private FileSystemBlobStore store;

    @BeforeEach
    void setUp() throws IOException {
        store = new FileSystemBlobStore(root);
    }

    private long blobCount() throws IOException {
        try (Stream<Path> files = Files.walk(store.blobsDir())) {
            return files.filter(Files::isRegularFile).count();
        }
    }

    private void assertNoTempFilesLeft() throws IOException {
        try (Stream<Path> files = Files.list(store.tmpDir())) {
            assertEquals(List.of(), files.toList(), "staging directory must be empty after an operation");
        }
    }

    @Test
    @DisplayName("creates blobs/ and tmp/ under the root on construction")
    void createsDirectories() {
        assertTrue(Files.isDirectory(root.resolve("blobs")));
        assertTrue(Files.isDirectory(root.resolve("tmp")));
    }

    @Test
    @DisplayName("round-trips bytes and lands them at blobs/ab/cd/<hex>")
    void roundTripsAndFansOut() throws IOException {
        byte[] content = "hello chunk".getBytes();

        store.put(HASH_B, content, 0, content.length);

        assertEquals(root.resolve("blobs").resolve("01").resolve("23").resolve(HASH_B),
                store.pathFor(HASH_B));
        assertTrue(Files.isRegularFile(store.pathFor(HASH_B)));
        try (InputStream in = store.openRead(HASH_B)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertNoTempFilesLeft();
    }

    @Test
    @DisplayName("honours the offset and length rather than writing the whole buffer")
    void writesOnlyTheRequestedSlice() throws IOException {
        byte[] buf = "XXXpayloadYYY".getBytes();

        store.put(HASH_A, buf, 3, 7);

        try (InputStream in = store.openRead(HASH_A)) {
            assertArrayEquals("payload".getBytes(), in.readAllBytes());
        }
    }

    @Test
    @DisplayName("writing the same hash twice is idempotent and leaves exactly one file")
    void putIsIdempotent() throws IOException {
        byte[] content = "same bytes".getBytes();

        assertTrue(store.put(HASH_A, content, 0, content.length), "the first put writes");
        assertFalse(store.put(HASH_A, content, 0, content.length), "the second finds it intact");

        assertEquals(1, blobCount());
        try (InputStream in = store.openRead(HASH_A)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertNoTempFilesLeft();
    }

    /**
     * The point of skipping: a rewrite replaces the file by rename, so an unchanged file identity
     * proves no write, and therefore no fsync, happened.
     */
    @Test
    @DisplayName("a put of an already-stored blob leaves the file untouched")
    void intactBlobIsNotRewritten() throws IOException {
        byte[] content = "same bytes".getBytes();
        store.put(HASH_A, content, 0, content.length);
        Object identity = fileKey(store.pathFor(HASH_A));

        store.put(HASH_A, content, 0, content.length);

        assertEquals(identity, fileKey(store.pathFor(HASH_A)), "the file must not have been replaced");
        assertNoTempFilesLeft();
    }

    @Test
    @DisplayName("a truncated blob is rewritten by the next put of its content")
    void truncatedBlobIsRepaired() throws IOException {
        byte[] content = "the whole chunk".getBytes();
        store.put(HASH_A, content, 0, content.length);
        Files.write(store.pathFor(HASH_A), new byte[] {'t', 'h', 'e'});   // simulated damage

        assertTrue(store.put(HASH_A, content, 0, content.length), "a wrong-length blob must be rewritten");

        try (InputStream in = store.openRead(HASH_A)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertNoTempFilesLeft();
    }

    @Test
    @DisplayName("size reports a blob's length, and a missing blob throws")
    void reportsSize() throws IOException {
        store.put(HASH_A, new byte[1234], 0, 1234);

        assertEquals(1234, store.size(HASH_A));
        assertThrows(NoSuchFileException.class, () -> store.size(HASH_B));
    }

    @Test
    @DisplayName("a staged blob is invisible until published, and discard removes it")
    void stageSyncPublish() throws IOException {
        byte[] content = "staged bytes".getBytes();

        BlobStore.Staged staged = store.stage(HASH_A, content, 0, content.length);
        assertFalse(store.exists(HASH_A), "staged is not stored");
        assertFalse(store.holds(HASH_A, content.length));

        store.sync(staged);
        store.publish(staged);
        store.discard(staged);   // a no-op after publish

        assertTrue(store.holds(HASH_A, content.length));
        try (InputStream in = store.openRead(HASH_A)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertNoTempFilesLeft();

        BlobStore.Staged abandoned = store.stage(HASH_B, content, 0, content.length);
        store.discard(abandoned);
        assertFalse(store.exists(HASH_B));
        assertNoTempFilesLeft();
    }

    @Test
    @DisplayName("quarantine moves a blob out of the store, outside the tree the sweep scans")
    void quarantineMovesTheBlob() throws IOException {
        store.put(HASH_A, new byte[] {1, 2, 3}, 0, 3);

        assertTrue(store.quarantine(HASH_A));

        assertFalse(store.exists(HASH_A));
        try (Stream<Path> moved = Files.list(store.quarantineDir())) {
            Path file = moved.findFirst().orElseThrow();
            assertTrue(file.getFileName().toString().startsWith(HASH_A + "."));
            assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(file), "the bytes are kept as evidence");
        }
        try (Stream<String> hashes = store.hashes()) {
            assertEquals(0, hashes.count());
        }
        assertFalse(store.quarantine(HASH_A), "quarantining a missing blob reports false");
    }

    @Test
    @DisplayName("hashes lists every stored blob")
    void listsStoredHashes() throws IOException {
        store.put(HASH_A, new byte[] {1}, 0, 1);
        store.put(HASH_B, new byte[] {2}, 0, 1);

        try (Stream<String> hashes = store.hashes()) {
            assertEquals(java.util.Set.of(HASH_A, HASH_B), hashes.collect(java.util.stream.Collectors.toSet()));
        }
    }

    /**
     * The sweep deletes whatever this reports as unreferenced, so anything that is not
     * unambiguously a blob must not be reported: a note an operator left, a file copied into the
     * wrong fan-out directory.
     */
    @Test
    @DisplayName("hashes ignores files that are not exactly where a blob belongs")
    void ignoresStrayAndMisplacedFiles() throws IOException {
        store.put(HASH_A, new byte[] {1}, 0, 1);
        Files.writeString(store.blobsDir().resolve("README.txt"), "not a blob");
        Path wrongDir = store.blobsDir().resolve("00").resolve("00");
        Files.createDirectories(wrongDir);
        Files.write(wrongDir.resolve(HASH_B), new byte[] {2});   // a valid name in the wrong place

        try (Stream<String> hashes = store.hashes()) {
            assertEquals(List.of(HASH_A), hashes.toList());
        }
    }

    @Test
    @DisplayName("stale staging files are removed; recent ones, possibly in flight, are kept")
    void removesOnlyStaleStagingFiles() throws IOException {
        Instant now = Instant.parse("2026-11-29T12:00:00Z");
        Path stale = Files.writeString(store.tmpDir().resolve(HASH_A + ".crashed.tmp"), "partial");
        Path fresh = Files.writeString(store.tmpDir().resolve(HASH_B + ".inflight.tmp"), "partial");
        Files.setLastModifiedTime(stale, FileTime.from(now.minusSeconds(3600)));
        Files.setLastModifiedTime(fresh, FileTime.from(now.minusSeconds(60)));

        assertEquals(1, store.deleteStagingOlderThan(now.minusSeconds(900)));

        assertFalse(Files.exists(stale));
        assertTrue(Files.exists(fresh));
    }

    private static Object fileKey(Path path) throws IOException {
        Object key = Files.readAttributes(path, BasicFileAttributes.class).fileKey();
        // fileKey is optional; every platform this runs on provides one (device + inode).
        assertTrue(key != null, "this filesystem exposes no file identity");
        return key;
    }

    @Test
    @DisplayName("a zero-length blob is storable, so the chunker's contract is the only guard")
    void storesZeroLengthBlob() throws IOException {
        store.put(HASH_A, new byte[0], 0, 0);

        assertTrue(store.exists(HASH_A));
        try (InputStream in = store.openRead(HASH_A)) {
            assertEquals(0, in.readAllBytes().length);
        }
    }

    @Test
    @DisplayName("put after delete re-creates the blob")
    void putAfterDeleteRecreates() throws IOException {
        byte[] content = "revived".getBytes();
        store.put(HASH_A, content, 0, content.length);
        assertTrue(store.deleteIfExists(HASH_A));
        assertFalse(store.exists(HASH_A));

        assertTrue(store.put(HASH_A, content, 0, content.length), "a deleted blob must be written again");

        assertTrue(store.exists(HASH_A));
        assertEquals(1, blobCount());
    }

    @Test
    @DisplayName("deleting an absent blob reports false instead of throwing")
    void deleteOfAbsentBlobIsQuiet() throws IOException {
        assertFalse(store.deleteIfExists(HASH_A));
    }

    @Test
    @DisplayName("reading an absent blob throws NoSuchFileException")
    void readOfAbsentBlobThrows() {
        assertThrows(NoSuchFileException.class, () -> store.openRead(HASH_A));
    }

    @Test
    @DisplayName("distinct hashes sharing a fan-out prefix coexist")
    void distinctHashesSharingAPrefixCoexist() throws IOException {
        String sibling = "0123" + "f".repeat(60);
        store.put(HASH_B, "one".getBytes(), 0, 3);
        store.put(sibling, "two".getBytes(), 0, 3);

        assertEquals(store.pathFor(HASH_B).getParent(), store.pathFor(sibling).getParent());
        assertEquals(2, blobCount());
    }

    @Test
    @DisplayName("a malformed hash is rejected before it can become a path")
    void rejectsMalformedHash() {
        for (String bad : List.of("", "abc", "../".repeat(21) + "x", "A".repeat(64), "g".repeat(64))) {
            assertThrows(IllegalArgumentException.class, () -> store.pathFor(bad),
                    () -> "should reject: " + bad);
        }
        assertThrows(IllegalArgumentException.class, () -> store.pathFor(null));
    }

    @Test
    @DisplayName("the staging directory is empty once concurrent writers finish")
    void concurrentPutsLeaveNoTempFiles() throws Exception {
        byte[] content = "concurrent".getBytes();
        int writers = 8;

        Thread[] threads = new Thread[writers];
        for (int i = 0; i < writers; i++) {
            threads[i] = Thread.ofPlatform().start(() -> {
                try {
                    store.put(HASH_A, content, 0, content.length);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        }
        for (Thread t : threads) {
            t.join();
        }

        assertEquals(1, blobCount());
        assertNoTempFilesLeft();
        try (InputStream in = store.openRead(HASH_A)) {
            assertArrayEquals(content, in.readAllBytes());
        }
    }
}
