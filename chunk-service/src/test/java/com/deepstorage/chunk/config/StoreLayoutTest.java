package com.deepstorage.chunk.config;

import com.deepstorage.chunk.config.StorageProperties.Chunking;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class StoreLayoutTest {

    private static final int MIB = 1024 * 1024;
    private static final BooleanSupplier EMPTY = () -> false;
    private static final BooleanSupplier HAS_DATA = () -> true;
    private static final BooleanSupplier NOT_ASKED = () -> fail("an existing record must settle the layout alone");

    @TempDir
    Path root;

    private StoreLayout resolve(Chunking chunking, Integer chunkSize, BooleanSupplier hasData) {
        return StoreLayout.resolve(root, chunking, chunkSize, false, hasData);
    }

    private String record() throws IOException {
        return Files.readString(root.resolve(StoreLayout.FILE_NAME));
    }

    @Test
    @DisplayName("a new store with nothing set is content-defined at 4 MiB, and records it")
    void newStoreDefaults() throws IOException {
        assertEquals(new StoreLayout(Chunking.CONTENT_DEFINED, 4 * MIB), resolve(null, null, EMPTY));
        assertTrue(record().contains("chunking=content-defined\n"), record());
        assertTrue(record().contains("chunk-size=4194304\n"), record());
    }

    @Test
    @DisplayName("a new store takes what is set")
    void newStoreConfigured() {
        assertEquals(new StoreLayout(Chunking.FIXED, MIB), resolve(Chunking.FIXED, MIB, EMPTY));
        assertEquals(new StoreLayout(Chunking.FIXED, MIB), resolve(null, null, NOT_ASKED));
    }

    @Test
    @DisplayName("a store with data but no record predates layouts, so an unset chunking stays fixed")
    void unrecordedStoreStaysFixed() {
        assertEquals(new StoreLayout(Chunking.FIXED, 4 * MIB), resolve(null, null, HAS_DATA));
        assertEquals(new StoreLayout(Chunking.FIXED, 4 * MIB), resolve(null, null, NOT_ASKED));
    }

    @Test
    @DisplayName("a store with data but no record still takes an explicit chunking")
    void unrecordedStoreConfigured() {
        assertEquals(new StoreLayout(Chunking.CONTENT_DEFINED, 4 * MIB),
                resolve(Chunking.CONTENT_DEFINED, null, HAS_DATA));
    }

    @Test
    @DisplayName("unset settings adopt the recorded layout, chunk size included")
    void adoptsRecorded() {
        resolve(Chunking.FIXED, 8 * MIB, EMPTY);
        assertEquals(new StoreLayout(Chunking.FIXED, 8 * MIB), resolve(null, null, NOT_ASKED));
        assertEquals(new StoreLayout(Chunking.FIXED, 8 * MIB), resolve(Chunking.FIXED, 8 * MIB, NOT_ASKED));
    }

    @Test
    @DisplayName("a different chunking refuses to start and leaves the record alone")
    void refusesDifferentChunking() throws IOException {
        resolve(Chunking.FIXED, null, EMPTY);
        String before = record();
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> resolve(Chunking.CONTENT_DEFINED, null, NOT_ASKED));
        assertTrue(e.getMessage().contains("allow-layout-change=true"), e.getMessage());
        assertTrue(e.getMessage().contains("chunking=fixed"), e.getMessage());
        assertEquals(before, record());
    }

    @Test
    @DisplayName("a different chunk size refuses to start too")
    void refusesDifferentChunkSize() {
        resolve(null, null, EMPTY);
        assertThrows(IllegalStateException.class, () -> resolve(null, 8 * MIB, NOT_ASKED));
    }

    @Test
    @DisplayName("with allow-layout-change the new layout is used and recorded")
    void deliberateChange() {
        resolve(Chunking.FIXED, null, EMPTY);
        StoreLayout changed = StoreLayout.resolve(root, Chunking.CONTENT_DEFINED, 2 * MIB, true, NOT_ASKED);
        assertEquals(new StoreLayout(Chunking.CONTENT_DEFINED, 2 * MIB), changed);
        assertEquals(changed, resolve(null, null, NOT_ASKED));
    }

    @Test
    @DisplayName("an unreadable record is refused, never overwritten")
    void unreadableRecord() throws IOException {
        Path file = root.resolve(StoreLayout.FILE_NAME);
        Files.writeString(file, "chunking=sideways\nchunk-size=4194304\n");
        assertThrows(IllegalStateException.class, () -> resolve(null, null, EMPTY));
        Files.writeString(file, "chunking=fixed\n");
        assertThrows(IllegalStateException.class, () -> resolve(null, null, EMPTY));
        assertEquals("chunking=fixed\n", record());
    }

    @Test
    @DisplayName("no staging file is left behind")
    void noStagingLeft() throws IOException {
        resolve(null, null, EMPTY);
        try (var files = Files.list(root)) {
            assertEquals(java.util.List.of(root.resolve(StoreLayout.FILE_NAME)), files.toList());
        }
    }
}
