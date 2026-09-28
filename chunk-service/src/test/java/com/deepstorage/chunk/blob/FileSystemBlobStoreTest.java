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

        store.put(HASH_A, content, 0, content.length);
        store.put(HASH_A, content, 0, content.length);

        assertEquals(1, blobCount());
        try (InputStream in = store.openRead(HASH_A)) {
            assertArrayEquals(content, in.readAllBytes());
        }
        assertNoTempFilesLeft();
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

        store.put(HASH_A, content, 0, content.length);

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
