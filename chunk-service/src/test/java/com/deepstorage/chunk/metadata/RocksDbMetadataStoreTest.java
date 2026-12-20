package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the whole {@link MetadataStoreContractTest} against RocksDB, then adds the properties that
 * only a persistent store can have.
 */
@DisplayName("RocksDbMetadataStore")
class RocksDbMetadataStoreTest extends MetadataStoreContractTest {

    @TempDir
    Path tempDir;

    private RocksDbMetadataStore rocks;

    /**
     * fsync is off for the contract suite. Those tests make thousands of writes — the 16-thread
     * concurrency case alone makes over six thousand — and fsyncing each would measure the disk
     * rather than the logic. Durability is covered separately in {@link Persistence}, and the
     * production default is sync-on.
     */
    @Override
    protected MetadataStore createStore() {
        rocks = new RocksDbMetadataStore(tempDir.resolve("metadata"), false);
        return rocks;
    }

    @Override
    protected int refCount(String hash) {
        return rocks.refCount(hash);
    }

    @Override
    protected Map<String, Integer> refCounts() {
        return rocks.refCounts();
    }

    @Override
    protected int objectCount() {
        return rocks.objectCount();
    }

    private static ObjectMetadata sample(String key, String... chunkHexHashes) {
        return new ObjectMetadata(key, chunkHexHashes.length * 4096L, hash("etag-" + key),
                "application/octet-stream", Instant.parse("2026-09-28T10:15:30.123456789Z"),
                List.of(chunkHexHashes));
    }

    /** Chunk hashes must be real 32-byte SHA-256 hex, so derive one deterministically from a label. */
    private static String hash(String label) {
        try {
            return HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(label.getBytes()));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    @Nested
    @DisplayName("persistence")
    class Persistence {

        private Path dir;

        private RocksDbMetadataStore open(boolean sync) {
            return new RocksDbMetadataStore(dir, sync);
        }

        @Test
        @DisplayName("objects and reference counts survive a close and reopen")
        void survivesRestart() {
            dir = tempDir.resolve("restart");
            String a = hash("A");
            String b = hash("B");
            ObjectMetadata report = sample("docs/report.bin", a, b, a);   // 'a' twice, deliberately

            // fsync on here: this is the durability path the service actually runs.
            try (RocksDbMetadataStore first = open(true)) {
                first.retain(a);
                first.retain(b);
                first.retain(a);
                assertEquals(List.of(), first.commit(report));
                assertEquals(2, first.refCount(a));
                assertEquals(1, first.refCount(b));
            }

            try (RocksDbMetadataStore reopened = open(true)) {
                ObjectMetadata recovered = reopened.get("docs/report.bin").orElseThrow();

                assertEquals(report, recovered, "every field must round-trip through the codec");
                assertEquals(List.of(a, b, a), recovered.chunkHashes(),
                        "chunk order and repeats must survive, or reassembly produces wrong bytes");
                assertEquals(2, reopened.refCount(a), "an occurrence count must survive");
                assertEquals(1, reopened.refCount(b));
                assertEquals(1, reopened.objectCount());
            }
        }

        @Test
        @DisplayName("an upload and its parts survive a restart, and complete afterwards")
        void uploadsSurviveRestart() {
            dir = tempDir.resolve("uploads");
            String a = hash("A");
            String b = hash("B");
            String id = hash("upload").substring(0, 32);
            Instant t0 = Instant.parse("2026-12-01T00:00:00.25Z");
            MultipartUpload upload = new MultipartUpload(id, "movie.mp4", "video/mp4", t0, t0);
            PartMetadata one = new PartMetadata(id, 1, 4096, hash("p1"), t0.plusSeconds(5), List.of(a, b));

            try (RocksDbMetadataStore first = open(true)) {
                first.createUpload(upload);
                first.retain(a);
                first.retain(b);
                first.commitPart(one);
            }

            try (RocksDbMetadataStore reopened = open(true)) {
                assertEquals(Optional.of(upload.touchedAt(t0.plusSeconds(5))), reopened.getUpload(id));
                assertEquals(Optional.of(List.of(one)), reopened.parts(id));
                assertEquals(1, reopened.committedRefCount(a), "a part's references are durable");

                reopened.retain(a);
                reopened.commitPart(new PartMetadata(id, 2, 4096, hash("p2"), t0.plusSeconds(9), List.of(a)));
                MetadataStore.CompleteResult done = reopened.completeUpload(id, parts -> new ObjectMetadata(
                        "movie.mp4", 8192, hash("composite"), "video/mp4", t0.plusSeconds(10),
                        parts.stream().flatMap(p -> p.chunkHashes().stream()).toList(), parts.size()));
                assertEquals(List.of(), done.orphans());
            }

            try (RocksDbMetadataStore again = open(true)) {
                ObjectMetadata movie = again.get("movie.mp4").orElseThrow();
                assertEquals(List.of(a, b, a), movie.chunkHashes());
                assertEquals(2, movie.parts());
                assertEquals(Optional.empty(), again.getUpload(id));
                assertEquals(Map.of(a, 2, b, 1), again.refCounts());
            }
        }

        @Test
        @DisplayName("an abort is durable: the parts' references do not come back")
        void abortIsDurable() {
            dir = tempDir.resolve("abort");
            String a = hash("A");
            String id = hash("upload").substring(0, 32);

            try (RocksDbMetadataStore first = open(true)) {
                first.createUpload(new MultipartUpload(id, "k", "x/y", Instant.EPOCH, Instant.EPOCH));
                first.retain(a);
                first.commitPart(new PartMetadata(id, 1, 1, hash("p"), Instant.EPOCH, List.of(a)));
                assertEquals(List.of(a), first.abortUpload(id, u -> true).orElseThrow());
            }

            try (RocksDbMetadataStore reopened = open(true)) {
                assertEquals(Optional.empty(), reopened.getUpload(id));
                assertEquals(List.of(), reopened.uploadsAfter(null, 10));
                assertEquals(Map.of(), reopened.refCounts());
            }
        }

        @Test
        @DisplayName("parts of different uploads never mix, whatever their ids share")
        void partsAreScopedToTheirUpload() {
            dir = tempDir.resolve("scoped");
            String low = "0000000000000000000000000000000a";
            String high = "0000000000000000000000000000000b";
            try (RocksDbMetadataStore store = open(false)) {
                for (String id : List.of(low, high)) {
                    store.createUpload(new MultipartUpload(id, "k", "x/y", Instant.EPOCH, Instant.EPOCH));
                    store.retain(hash(id));
                    store.commitPart(new PartMetadata(id, 1, 1, hash("p"), Instant.EPOCH, List.of(hash(id))));
                }
                assertEquals(List.of(hash(low)), store.parts(low).orElseThrow().getFirst().chunkHashes());
                assertEquals(List.of(hash(high)), store.parts(high).orElseThrow().getFirst().chunkHashes());
            }
        }

        @Test
        @DisplayName("a malformed upload id is simply absent")
        void malformedUploadIdIsAbsent() {
            dir = tempDir.resolve("malformed");
            try (RocksDbMetadataStore store = open(false)) {
                assertEquals(Optional.empty(), store.getUpload("../../etc"));
                assertEquals(Optional.empty(), store.parts("ABCDEF"));
                assertThrows(UploadNotFoundException.class,
                        () -> store.completeUpload("nope", parts -> { throw new AssertionError(); }));
            }
        }

        @Test
        @DisplayName("a delete is durable, and the reclaimed chunks stay reclaimed")
        void deleteIsDurable() {
            dir = tempDir.resolve("delete");
            String a = hash("A");

            try (RocksDbMetadataStore first = open(true)) {
                first.retain(a);
                first.commit(sample("gone.bin", a));
                assertEquals(List.of(a), first.delete("gone.bin").orElseThrow().orphans());
            }

            try (RocksDbMetadataStore reopened = open(true)) {
                assertEquals(Optional.empty(), reopened.get("gone.bin"));
                assertEquals(0, reopened.objectCount());
                assertEquals(Map.of(), reopened.refCounts(), "a reclaimed chunk must not come back");
            }
        }

        @Test
        @DisplayName("an overwrite is durable: the new chunk list is what reopens")
        void overwriteIsDurable() {
            dir = tempDir.resolve("overwrite");
            String a = hash("A");
            String b = hash("B");
            String c = hash("C");
            String d = hash("D");

            try (RocksDbMetadataStore first = open(true)) {
                for (String h : List.of(a, b, c)) {
                    first.retain(h);
                }
                first.commit(sample("report.bin", a, b, c));
                for (String h : List.of(a, b, d)) {
                    first.retain(h);
                }
                assertEquals(List.of(c), first.commit(sample("report.bin", a, b, d)),
                        "only the chunk the new version dropped is orphaned");
            }

            try (RocksDbMetadataStore reopened = open(true)) {
                assertEquals(List.of(a, b, d), reopened.get("report.bin").orElseThrow().chunkHashes());
                assertEquals(1, reopened.refCount(a));
                assertEquals(0, reopened.refCount(c));
            }
        }

        @Test
        @DisplayName("prefix listing works against a reopened store")
        void listingSurvivesRestart() {
            dir = tempDir.resolve("listing");
            try (RocksDbMetadataStore first = open(false)) {
                for (String key : List.of("docs/a.bin", "docs/b.bin", "images/c.bin")) {
                    String h = hash(key);
                    first.retain(h);
                    first.commit(sample(key, h));
                }
            }

            try (RocksDbMetadataStore reopened = open(false)) {
                MetadataStore.ListPage page = reopened.list("docs/", 10);

                assertEquals(List.of("docs/a.bin", "docs/b.bin"),
                        page.objects().stream().map(o -> o.key()).toList());
                assertFalse(page.truncated());
            }
        }

        @Test
        @DisplayName("an empty object survives, still pinning nothing")
        void emptyObjectSurvivesRestart() {
            dir = tempDir.resolve("empty");
            try (RocksDbMetadataStore first = open(true)) {
                first.commit(sample("empty.txt"));
            }

            try (RocksDbMetadataStore reopened = open(true)) {
                assertEquals(List.of(), reopened.get("empty.txt").orElseThrow().chunkHashes());
                assertEquals(Map.of(), reopened.refCounts());
            }
        }

        /**
         * Pins belong to requests, and no request survives a restart. Had they been persisted, an
         * upload interrupted by a crash would leave its retains counted forever, with no object
         * behind them and so nothing that could ever release them.
         */
        @Test
        @DisplayName("pins do not survive a restart; committed references do")
        void pinsAreNotPersisted() {
            dir = tempDir.resolve("pins");
            String a = hash("A");
            String b = hash("B");

            try (RocksDbMetadataStore first = open(true)) {
                first.retain(a);
                first.commit(sample("report.bin", a));
                first.getAndRetain("report.bin").orElseThrow();   // a download still streaming
                first.retain(b);                                  // an upload that never commits
                assertEquals(2, first.refCount(a));
                assertEquals(1, first.committedRefCount(a));
                assertEquals(1, first.refCount(b));
            }

            try (RocksDbMetadataStore reopened = open(true)) {
                assertEquals(1, reopened.refCount(a), "only the committed reference comes back");
                assertEquals(0, reopened.refCount(b), "the interrupted upload must leave no count behind");
                assertEquals(Map.of(a, 1), reopened.refCounts());
            }
        }

        /**
         * The point of the change: ingest's per-chunk retains must not each cost a durable write.
         * RocksDB's sequence number advances once per key written, so an unchanged sequence number
         * proves nothing reached the WAL, and therefore nothing was fsynced.
         */
        @Test
        @DisplayName("retain, getAndRetain and release write nothing; commit writes once")
        void onlyCommitWrites() {
            dir = tempDir.resolve("writes");
            List<String> chunks = List.of(hash("A"), hash("B"), hash("C"), hash("A"));

            try (RocksDbMetadataStore store = open(true)) {
                long before = store.latestSequenceNumber();
                chunks.forEach(store::retain);
                assertEquals(before, store.latestSequenceNumber(), "retain must not write");

                store.commit(sample("report.bin", chunks.toArray(String[]::new)));
                long afterCommit = store.latestSequenceNumber();
                assertTrue(afterCommit > before, "commit is the one durable write");

                ObjectMetadata pinned = store.getAndRetain("report.bin").orElseThrow();
                store.release(pinned.chunkHashes());
                assertEquals(afterCommit, store.latestSequenceNumber(), "a download must not write");
            }
        }

        @Test
        @DisplayName("retain rejects a malformed hash before anything is written")
        void retainValidatesTheHash() {
            assertThrows(IllegalArgumentException.class, () -> store.retain("not-a-hash"));
            assertEquals(Map.of(), refCounts());
        }

        /**
         * RocksDB takes an exclusive lock on its directory, so this is the mechanism that makes
         * running two chunk-service instances against one storage root fail loudly at startup
         * instead of quietly corrupting state.
         */
        @Test
        @DisplayName("a second store on the same directory refuses to open")
        void directoryIsExclusive() {
            dir = tempDir.resolve("exclusive");
            try (RocksDbMetadataStore first = open(true)) {
                IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> open(true));

                assertTrue(thrown.getMessage().contains("another chunk-service instance"),
                        () -> "the message should point at the real cause, was: " + thrown.getMessage());
                assertEquals(0, first.objectCount(), "the first store stays usable");
            }
        }

        @Test
        @DisplayName("the directory is created if it does not exist")
        void createsItsDirectory() {
            dir = tempDir.resolve("deeply/nested/metadata");
            try (RocksDbMetadataStore store = open(true)) {
                assertTrue(Files.isDirectory(dir));
                assertEquals(0, store.objectCount());
            }
        }
    }
}
