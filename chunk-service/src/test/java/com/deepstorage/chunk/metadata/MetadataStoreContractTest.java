package com.deepstorage.chunk.metadata;

import com.deepstorage.chunk.metadata.MetadataStore.DeleteResult;
import com.deepstorage.chunk.metadata.MetadataStore.ListPage;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.ObjectSummary;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The behaviour every {@link MetadataStore} must exhibit, run once per implementation.
 *
 * <p>Written as a contract test rather than duplicated per implementation because the reference
 * counting rules are the part of this system most expensive to get wrong, and the whole point of
 * swapping the in-memory store for RocksDB is that the swap changes nothing observable. Anything
 * asserted here is asserted of both.
 *
 * <p>Reference-count inspection is declared abstract rather than added to {@link MetadataStore}:
 * a full snapshot has to materialise every tracked hash, which is reasonable for a test and not
 * something the production interface should invite.
 */
abstract class MetadataStoreContractTest {

    protected MetadataStore store;

    /** A fresh, empty store. */
    protected abstract MetadataStore createStore() throws Exception;

    protected abstract int refCount(String hash);

    protected abstract Map<String, Integer> refCounts();

    protected abstract int objectCount();

    @BeforeEach
    void setUpStore() throws Exception {
        store = createStore();
    }

    @AfterEach
    void closeStore() throws Exception {
        if (store instanceof AutoCloseable closeable) {
            closeable.close();
        }
    }

    /**
     * A valid chunk hash for a readable label.
     *
     * <p>Fixtures cannot use symbolic hashes like {@code "A"}: a chunk hash is a SHA-256 digest,
     * and a persistent store is entitled to hold it in its 32-byte binary form. Deriving a real
     * digest from the label keeps the tests readable while respecting that.
     */
    protected static String h(String label) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(label.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    /** Mirrors ingest: retain every chunk (once per occurrence), then commit. */
    private List<String> ingest(String key, String... chunks) {
        for (String chunk : chunks) {
            store.retain(chunk);
        }
        return store.commit(metadata(key, chunks));
    }

    private static ObjectMetadata metadata(String key, String... chunks) {
        List<String> hashes = List.of(chunks);
        return new ObjectMetadata(key, hashes.size() * 1024L, h("etag-" + key),
                "application/octet-stream", Instant.parse("2026-01-01T00:00:00Z"), hashes);
    }

    @Nested
    @DisplayName("reference counting")
    class ReferenceCounting {

        @Test
        @DisplayName("a chunk is orphaned only when its last reference goes")
        void orphanedOnlyOnTheLastRelease() {
            store.retain(h("A"));
            store.retain(h("A"));
            store.retain(h("A"));
            assertEquals(3, refCount(h("A")));

            assertEquals(List.of(), store.release(List.of(h("A"))));
            assertEquals(List.of(), store.release(List.of(h("A"))));
            assertEquals(List.of(h("A")), store.release(List.of(h("A"))));

            assertEquals(0, refCount(h("A")));
        }

        @Test
        @DisplayName("a hash that reaches zero leaves no entry behind")
        void zeroCountsAreEvicted() {
            store.retain(h("A"));
            store.release(List.of(h("A")));

            assertEquals(Map.of(), refCounts(),
                    "zero-valued entries would grow the map without bound");
        }

        @Test
        @DisplayName("releasing per occurrence: [A,A,A] in one call drops three references")
        void releasesOncePerOccurrence() {
            store.retain(h("A"));
            store.retain(h("A"));
            store.retain(h("A"));

            assertEquals(List.of(h("A")), store.release(List.of(h("A"), h("A"), h("A"))));
            assertEquals(0, refCount(h("A")));
        }

        @Test
        @DisplayName("a repeated chunk in one object is orphaned exactly once on delete")
        void repeatedChunkInOneObject() {
            ingest("zeros.bin", h("Z"), h("Z"), h("Z"));
            assertEquals(3, refCount(h("Z")));

            DeleteResult result = store.delete("zeros.bin").orElseThrow();

            assertEquals(List.of(h("Z")), result.orphans(), "one blob, so one unlink");
            assertEquals(0, refCount(h("Z")));
        }

        @Test
        @DisplayName("an unbalanced release fails loudly rather than drifting")
        void releaseOfUnreferencedChunkThrows() {
            assertThrows(IllegalStateException.class, () -> store.release(List.of(h("A"))));

            store.retain(h("A"));
            store.release(List.of(h("A")));
            assertThrows(IllegalStateException.class, () -> store.release(List.of(h("A"))));
        }

        @Test
        @DisplayName("release drops pins only; a committed reference cannot be released")
        void releaseCannotDropACommittedReference() {
            ingest("report.bin", h("A"));

            assertThrows(IllegalStateException.class, () -> store.release(List.of(h("A"))));
            assertEquals(1, refCount(h("A")), "the failed release must change nothing");
        }

        @Test
        @DisplayName("a failed release changes nothing, even for the occurrences that were pinned")
        void failedReleaseIsAllOrNothing() {
            store.retain(h("A"));

            assertThrows(IllegalStateException.class, () -> store.release(List.of(h("A"), h("B"))));
            assertEquals(1, refCount(h("A")));
        }

        /**
         * The window retain-before-write exists for: an upload has pinned A and is writing it while
         * the only committed object referencing A is deleted. The pin must hold the blob.
         */
        @Test
        @DisplayName("an in-flight pin keeps a chunk alive through the delete of its last object")
        void pinOutlivesTheLastCommittedReference() {
            ingest("old.bin", h("A"));
            store.retain(h("A"));   // a concurrent upload of the same content

            assertEquals(List.of(), store.delete("old.bin").orElseThrow().orphans());
            assertEquals(1, refCount(h("A")));

            assertEquals(List.of(), store.commit(metadata("new.bin", h("A"))));
            assertEquals(1, refCount(h("A")));
        }

        @Test
        @DisplayName("an aborted upload's release orphans a chunk whose last object went meanwhile")
        void abortedUploadOrphansWhatItAloneHeld() {
            ingest("old.bin", h("A"));
            store.retain(h("A"));
            store.delete("old.bin");

            assertEquals(List.of(h("A")), store.release(List.of(h("A"))));
            assertEquals(Map.of(), refCounts());
        }

        @Test
        @DisplayName("releasing an empty list is a no-op")
        void releasingNothingIsFine() {
            assertEquals(List.of(), store.release(List.of()));
        }
    }

    @Nested
    @DisplayName("commit")
    class Commit {

        @Test
        @DisplayName("a first commit orphans nothing")
        void firstCommitOrphansNothing() {
            assertEquals(List.of(), ingest("a.bin", h("A"), h("B")));

            assertEquals(1, refCount(h("A")));
            assertEquals(1, refCount(h("B")));
        }

        /**
         * The regression test for releasing the previous chunk list before retaining the new one:
         * that ordering drives the shared chunks through zero and reports them as reclaimable
         * while the just-committed object still points at them.
         */
        @Test
        @DisplayName("overwrite [A,B,C] -> [A,B,D] orphans only C; A and B are never reported")
        void overwriteKeepsSharedChunks() {
            ingest("report.bin", h("A"), h("B"), h("C"));

            List<String> orphans = ingest("report.bin", h("A"), h("B"), h("D"));

            assertEquals(List.of(h("C")), orphans);
            assertEquals(1, refCount(h("A")), "A is still referenced by the new version");
            assertEquals(1, refCount(h("B")), "B is still referenced by the new version");
            assertEquals(1, refCount(h("D")));
            assertEquals(0, refCount(h("C")));
            assertEquals(List.of(h("A"), h("B"), h("D")), store.get("report.bin").orElseThrow().chunkHashes());
        }

        @Test
        @DisplayName("overwriting with identical content orphans nothing")
        void overwriteWithSameContentOrphansNothing() {
            ingest("report.bin", h("A"), h("B"));

            assertEquals(List.of(), ingest("report.bin", h("A"), h("B")));

            assertEquals(1, refCount(h("A")));
            assertEquals(1, refCount(h("B")));
        }

        @Test
        @DisplayName("overwriting with entirely new content orphans the whole old list")
        void overwriteWithDisjointContent() {
            ingest("report.bin", h("A"), h("B"));

            assertEquals(List.of(h("A"), h("B")), ingest("report.bin", h("C")));
            assertEquals(Map.of(h("C"), 1), refCounts());
        }

        @Test
        @DisplayName("a commit without pins for its chunks is refused and changes nothing")
        void commitRequiresPins() {
            assertThrows(IllegalStateException.class, () -> store.commit(metadata("report.bin", h("A"))));

            assertEquals(Optional.empty(), store.get("report.bin"));
            assertEquals(Map.of(), refCounts());
        }

        @Test
        @DisplayName("a commit needs one pin per occurrence, and a refused one keeps the pins it had")
        void commitRequiresOnePinPerOccurrence() {
            store.retain(h("Z"));

            assertThrows(IllegalStateException.class, () -> store.commit(metadata("zeros.bin", h("Z"), h("Z"))));

            assertEquals(Optional.empty(), store.get("zeros.bin"));
            assertEquals(1, refCount(h("Z")), "the caller still holds its pin and must be able to release it");
            assertEquals(List.of(h("Z")), store.release(List.of(h("Z"))));
        }

        @Test
        @DisplayName("an object with no chunks is a first-class case")
        void commitsEmptyObject() {
            assertEquals(List.of(), ingest("empty.txt"));

            assertEquals(List.of(), store.get("empty.txt").orElseThrow().chunkHashes());
            assertEquals(Map.of(), refCounts(), "an empty object must not pin anything");
        }

        @Test
        @DisplayName("overwriting a non-empty object with an empty one orphans everything")
        void overwriteWithEmptyObject() {
            ingest("report.bin", h("A"), h("B"));

            assertEquals(List.of(h("A"), h("B")), ingest("report.bin"));
            assertEquals(Map.of(), refCounts());
        }

        @Test
        @DisplayName("chunks shared between two objects survive deleting either one")
        void chunksSharedAcrossObjects() {
            ingest("one.bin", h("A"), h("B"));
            ingest("two.bin", h("A"), h("B"));
            assertEquals(2, refCount(h("A")));

            assertEquals(List.of(), store.delete("one.bin").orElseThrow().orphans());
            assertEquals(1, refCount(h("A")));

            assertEquals(List.of(h("A"), h("B")), store.delete("two.bin").orElseThrow().orphans());
            assertEquals(Map.of(), refCounts());
        }
    }

    @Nested
    @DisplayName("getAndRetain")
    class GetAndRetain {

        @Test
        @DisplayName("pins every chunk in the list so a concurrent delete cannot unlink them")
        void pinsTheChunkList() {
            ingest("report.bin", h("A"), h("B"));

            ObjectMetadata pinned = store.getAndRetain("report.bin").orElseThrow();
            assertEquals(2, refCount(h("A")));

            // A delete while the read is in flight must not orphan anything.
            assertEquals(List.of(), store.delete("report.bin").orElseThrow().orphans());
            assertEquals(1, refCount(h("A")));

            // The reader's release is what finally frees them.
            assertEquals(List.of(h("A"), h("B")), store.release(pinned.chunkHashes()));
            assertEquals(Map.of(), refCounts());
        }

        @Test
        @DisplayName("pins a repeated chunk once per occurrence")
        void pinsRepeatedChunkPerOccurrence() {
            ingest("zeros.bin", h("Z"), h("Z"));

            store.getAndRetain("zeros.bin").orElseThrow();

            assertEquals(4, refCount(h("Z")));
        }

        @Test
        @DisplayName("a missing key pins nothing")
        void missingKeyPinsNothing() {
            assertEquals(Optional.empty(), store.getAndRetain("nope.bin"));
            assertEquals(Map.of(), refCounts());
        }

        @Test
        @DisplayName("plain get does not pin")
        void plainGetDoesNotPin() {
            ingest("report.bin", h("A"));

            store.get("report.bin").orElseThrow();

            assertEquals(1, refCount(h("A")));
        }
    }

    @Nested
    @DisplayName("isReferenced")
    class IsReferenced {

        @Test
        @DisplayName("is false for a hash nothing has touched")
        void unknownHash() {
            assertFalse(store.isReferenced(h("A")));
        }

        @Test
        @DisplayName("is true for a pin alone, and false once it is released")
        void pinAlone() {
            store.retain(h("A"));
            assertTrue(store.isReferenced(h("A")));

            store.release(List.of(h("A")));
            assertFalse(store.isReferenced(h("A")));
        }

        @Test
        @DisplayName("is true for a committed reference, and false once the object is deleted")
        void committedAlone() {
            ingest("report.bin", h("A"));
            assertTrue(store.isReferenced(h("A")));

            store.delete("report.bin");
            assertFalse(store.isReferenced(h("A")));
        }

        /** The case the unlink re-check exists for: reported orphaned, then pinned again. */
        @Test
        @DisplayName("is true again for an orphaned hash that a new upload pins")
        void orphanedThenPinnedAgain() {
            ingest("old.bin", h("A"));
            assertEquals(List.of(h("A")), store.delete("old.bin").orElseThrow().orphans());

            store.retain(h("A"));

            assertTrue(store.isReferenced(h("A")), "the stale orphan list must not be trusted");
        }
    }

    @Nested
    @DisplayName("scanning")
    class Scanning {

        @Test
        @DisplayName("isCommitted counts committed references only, never pins")
        void isCommittedIgnoresPins() {
            store.retain(h("A"));
            assertFalse(store.isCommitted(h("A")), "a pin alone is not a promise that the blob exists");

            store.commit(metadata("report.bin", h("A")));
            assertTrue(store.isCommitted(h("A")));

            store.delete("report.bin");
            assertFalse(store.isCommitted(h("A")));
        }

        @Test
        @DisplayName("committed chunks are listed distinct, sorted, and without pinned-only hashes")
        void committedChunksAreDistinctAndSorted() {
            ingest("one.bin", h("A"), h("B"), h("A"));
            ingest("two.bin", h("B"), h("C"));
            store.retain(h("D"));   // an upload in flight

            List<String> expected = new ArrayList<>(List.of(h("A"), h("B"), h("C")));
            java.util.Collections.sort(expected);
            assertEquals(expected, store.committedChunksAfter(null, 100));
        }

        @Test
        @DisplayName("paging through committed chunks visits each exactly once")
        void committedChunksPageCleanly() {
            List<String> all = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                all.add(h("chunk-" + i));
                ingest("obj-" + i, h("chunk-" + i));
            }
            java.util.Collections.sort(all);

            List<String> seen = new ArrayList<>();
            String after = null;
            for (List<String> page; !(page = store.committedChunksAfter(after, 3)).isEmpty(); after = page.getLast()) {
                assertTrue(page.size() <= 3);
                seen.addAll(page);
            }
            assertEquals(all, seen);
        }

        @Test
        @DisplayName("paging through objects visits each once, in key order, with its chunk list")
        void objectsPageCleanly() {
            ingest("b.bin", h("B"));
            ingest("a.bin", h("A"), h("A"));
            ingest("c.bin");

            List<ObjectMetadata> first = store.objectsAfter(null, 2);
            assertEquals(List.of("a.bin", "b.bin"), first.stream().map(ObjectMetadata::key).toList());
            assertEquals(List.of(h("A"), h("A")), first.getFirst().chunkHashes());
            assertEquals(List.of("c.bin"), store.objectsAfter("b.bin", 2).stream().map(ObjectMetadata::key).toList());
            assertEquals(List.of(), store.objectsAfter("c.bin", 2));
            assertEquals(List.of(), store.objectsAfter(null, 0));
        }
    }

    @Nested
    @DisplayName("delete")
    class Delete {

        @Test
        @DisplayName("reports the removed metadata and is empty the second time")
        void deleteIsIdempotentlyDetectable() {
            ingest("report.bin", h("A"));

            DeleteResult result = store.delete("report.bin").orElseThrow();
            assertEquals("report.bin", result.removed().key());
            assertEquals(List.of(h("A")), result.orphans());

            assertEquals(Optional.empty(), store.delete("report.bin"));
            assertEquals(0, objectCount());
        }

        @Test
        @DisplayName("deleting a missing key changes nothing")
        void deleteOfMissingKey() {
            assertEquals(Optional.empty(), store.delete("nope.bin"));
        }
    }

    @Nested
    @DisplayName("list")
    class Listing {

        @BeforeEach
        void seed() {
            ingest("docs/a.bin", h("A"));
            ingest("docs/b.bin", h("B"));
            ingest("docs2/c.bin", h("C"));
            ingest("images/d.bin", h("D"));
        }

        private List<String> keys(ListPage page) {
            return page.objects().stream().map(ObjectSummary::key).toList();
        }

        @Test
        @DisplayName("returns keys in sorted order")
        void sortedOrder() {
            assertEquals(List.of("docs/a.bin", "docs/b.bin", "docs2/c.bin", "images/d.bin"),
                    keys(store.list("", 100)));
        }

        @Test
        @DisplayName("an empty prefix lists everything")
        void emptyPrefixListsAll() {
            assertFalse(store.list("", 100).truncated());
            assertEquals(4, store.list("", 100).objects().size());
        }

        @Test
        @DisplayName("a prefix does not leak into a longer sibling prefix")
        void prefixIsExact() {
            assertEquals(List.of("docs/a.bin", "docs/b.bin"), keys(store.list("docs/", 100)));
            assertEquals(List.of("docs/a.bin", "docs/b.bin", "docs2/c.bin"), keys(store.list("docs", 100)));
        }

        @Test
        @DisplayName("a key that is a prefix of another is listed alongside it")
        void keyThatPrefixesAnotherKey() {
            ingest("docs/a", h("E"));

            // Both match "docs/a"; "docs/b.bin" does not, and the ordered scan stops at it.
            assertEquals(List.of("docs/a", "docs/a.bin"), keys(store.list("docs/a", 100)));
            assertEquals(List.of("docs/a", "docs/a.bin", "docs/b.bin"), keys(store.list("docs/", 100)));
        }

        @Test
        @DisplayName("limit truncates and says so")
        void limitTruncates() {
            ListPage page = store.list("", 2);

            assertEquals(List.of("docs/a.bin", "docs/b.bin"), keys(page));
            assertTrue(page.truncated());
        }

        @Test
        @DisplayName("a limit exactly equal to the match count is not truncated")
        void exactLimitIsNotTruncated() {
            ListPage page = store.list("docs/", 2);

            assertEquals(2, page.objects().size());
            assertFalse(page.truncated());
        }

        @Test
        @DisplayName("a non-matching prefix returns an empty, untruncated page")
        void noMatches() {
            assertEquals(new ListPage(List.of(), false), store.list("zzz", 100));
        }

        @Test
        @DisplayName("a non-positive limit returns nothing rather than everything")
        void nonPositiveLimit() {
            assertEquals(new ListPage(List.of(), false), store.list("", 0));
            assertEquals(new ListPage(List.of(), false), store.list("", -1));
        }

        @Test
        @DisplayName("listings carry the public projection, without chunk hashes")
        void listingIsThePublicProjection() {
            ObjectSummary summary = store.list("docs/a.bin", 1).objects().getFirst();

            assertEquals("docs/a.bin", summary.key());
            assertEquals(h("etag-docs/a.bin"), summary.etag());
            assertEquals("\"sha256:" + h("etag-docs/a.bin") + "\"", summary.etagHeader());
        }
    }

    // --- multipart uploads --------------------------------------------------------------------

    private static final Instant T0 = Instant.parse("2026-12-01T00:00:00Z");

    /** A valid upload id (32 hex) for a readable label. */
    protected static String uid(String label) {
        return h("upload-" + label).substring(0, 32);
    }

    private MultipartUpload startUpload(String label, String key) {
        MultipartUpload upload = new MultipartUpload(uid(label), key, "video/mp4", T0, T0);
        store.createUpload(upload);
        return upload;
    }

    /** Mirrors a part upload: retain every chunk, then commit the part. */
    private List<String> storePart(String label, int number, Instant at, String... chunks) {
        for (String chunk : chunks) {
            store.retain(chunk);
        }
        return store.commitPart(part(label, number, at, chunks));
    }

    private static PartMetadata part(String label, int number, Instant at, String... chunks) {
        return new PartMetadata(uid(label), number, chunks.length * 1024L, h("part-" + label + number + at),
                at, List.of(chunks));
    }

    /** Concatenates every stored part, in order, as the multipart service does for a full list. */
    private static ObjectMetadata allParts(String key, List<PartMetadata> parts) {
        return new ObjectMetadata(key, parts.stream().mapToLong(PartMetadata::size).sum(), h("composite"),
                "video/mp4", T0, parts.stream().flatMap(p -> p.chunkHashes().stream()).toList(), parts.size());
    }

    @Nested
    @DisplayName("multipart uploads")
    class MultipartUploads {

        @Test
        @DisplayName("a new upload has no parts, and an unknown one is absent")
        void newUploadIsEmpty() {
            MultipartUpload upload = startUpload("u", "movie.mp4");

            assertEquals(Optional.of(upload), store.getUpload(uid("u")));
            assertEquals(Optional.of(List.of()), store.parts(uid("u")));
            assertEquals(Optional.empty(), store.getUpload(uid("other")));
            assertEquals(Optional.empty(), store.parts(uid("other")));
        }

        @Test
        @DisplayName("creating an upload twice under one id is refused")
        void duplicateIdRefused() {
            startUpload("u", "movie.mp4");
            assertThrows(IllegalStateException.class, () -> startUpload("u", "other.mp4"));
            assertEquals("movie.mp4", store.getUpload(uid("u")).orElseThrow().key());
        }

        @Test
        @DisplayName("a stored part holds committed references, not pins")
        void partReferencesAreCommitted() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"), h("B"));

            assertEquals(1, refCount(h("A")));
            assertTrue(store.isCommitted(h("A")), "a part's chunks must be safe from the sweep and scrubbed");
            assertThrows(IllegalStateException.class, () -> store.release(List.of(h("A"))),
                    "no pin is left to release");
        }

        @Test
        @DisplayName("parts are listed in number order whatever order they arrived in")
        void partsInNumberOrder() {
            startUpload("u", "movie.mp4");
            storePart("u", 3, T0, h("C"));
            storePart("u", 1, T0, h("A"));
            storePart("u", 2, T0, h("B"));

            assertEquals(List.of(1, 2, 3),
                    store.parts(uid("u")).orElseThrow().stream().map(PartMetadata::partNumber).toList());
        }

        @Test
        @DisplayName("re-uploading a part replaces it and orphans what only the old one held")
        void replacingAPart() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"), h("B"));

            List<String> orphans = storePart("u", 1, T0.plusSeconds(1), h("A"), h("C"));

            assertEquals(List.of(h("B")), orphans);
            assertEquals(Map.of(h("A"), 1, h("C"), 1), refCounts());
            assertEquals(1, store.parts(uid("u")).orElseThrow().size());
        }

        @Test
        @DisplayName("storing a part moves the upload's updatedAt forward, never back")
        void partTouchesTheUpload() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0.plusSeconds(60), h("A"));
            assertEquals(T0.plusSeconds(60), store.getUpload(uid("u")).orElseThrow().updatedAt());

            storePart("u", 2, T0.plusSeconds(30), h("B"));
            assertEquals(T0.plusSeconds(60), store.getUpload(uid("u")).orElseThrow().updatedAt());
            assertEquals(T0, store.getUpload(uid("u")).orElseThrow().createdAt());
        }

        @Test
        @DisplayName("a part for a missing upload is refused and leaves the caller's pins in place")
        void partForMissingUpload() {
            store.retain(h("A"));

            assertThrows(UploadNotFoundException.class, () -> store.commitPart(part("gone", 1, T0, h("A"))));
            assertEquals(1, refCount(h("A")));
            assertEquals(List.of(h("A")), store.release(List.of(h("A"))), "the caller unwinds as usual");
        }

        @Test
        @DisplayName("a part needs a pin per occurrence, like a commit")
        void partRequiresPins() {
            startUpload("u", "movie.mp4");
            store.retain(h("A"));

            assertThrows(IllegalStateException.class, () -> store.commitPart(part("u", 1, T0, h("A"), h("A"))));
            assertEquals(Optional.of(List.of()), store.parts(uid("u")));
            assertEquals(1, refCount(h("A")));
        }

        @Test
        @DisplayName("completion moves the parts' references to the object, orphaning nothing")
        void completeTransfersReferences() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"), h("B"));
            storePart("u", 2, T0, h("B"), h("C"));

            MetadataStore.CompleteResult result = store.completeUpload(uid("u"), parts -> allParts("movie.mp4", parts));

            assertEquals(List.of(), result.orphans());
            assertEquals(List.of(h("A"), h("B"), h("B"), h("C")), store.get("movie.mp4").orElseThrow().chunkHashes());
            assertEquals(2, store.get("movie.mp4").orElseThrow().parts());
            assertEquals(Map.of(h("A"), 1, h("B"), 2, h("C"), 1), refCounts());
            assertEquals(Optional.empty(), store.getUpload(uid("u")));
            assertEquals(Optional.empty(), store.parts(uid("u")));
        }

        @Test
        @DisplayName("completion orphans the chunks of parts it leaves out")
        void completeDiscardsUnusedParts() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"));
            storePart("u", 2, T0, h("X"));
            storePart("u", 3, T0, h("C"));

            MetadataStore.CompleteResult result = store.completeUpload(uid("u"), parts -> allParts("movie.mp4",
                    parts.stream().filter(p -> p.partNumber() != 2).toList()));

            assertEquals(List.of(h("X")), result.orphans());
            assertEquals(Map.of(h("A"), 1, h("C"), 1), refCounts());
        }

        @Test
        @DisplayName("completion replaces the object at the key, keeping chunks the versions share")
        void completeOverwrites() {
            ingest("movie.mp4", h("A"), h("OLD"));
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"), h("NEW"));

            MetadataStore.CompleteResult result = store.completeUpload(uid("u"), parts -> allParts("movie.mp4", parts));

            assertEquals(List.of(h("OLD")), result.orphans());
            assertEquals(Map.of(h("A"), 1, h("NEW"), 1), refCounts());
            assertEquals(1, objectCount());
        }

        @Test
        @DisplayName("a failing assembly changes nothing")
        void failedAssemblyIsAllOrNothing() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"));

            assertThrows(IllegalArgumentException.class, () -> store.completeUpload(uid("u"), parts -> {
                throw new IllegalArgumentException("part 2 has not been uploaded");
            }));
            assertEquals(1, store.parts(uid("u")).orElseThrow().size());
            assertEquals(Map.of(h("A"), 1), refCounts());
            assertEquals(0, objectCount());
        }

        @Test
        @DisplayName("an assembly naming a chunk no part holds, or another key, is refused")
        void assemblyIsChecked() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"));

            assertThrows(IllegalStateException.class, () -> store.completeUpload(uid("u"),
                    parts -> new ObjectMetadata("movie.mp4", 2048, h("e"), "video/mp4", T0,
                            List.of(h("A"), h("A")), 1)));
            assertThrows(IllegalStateException.class, () -> store.completeUpload(uid("u"),
                    parts -> allParts("elsewhere.mp4", parts)));
            assertEquals(Map.of(h("A"), 1), refCounts());
            assertEquals(0, objectCount());
        }

        @Test
        @DisplayName("completing a missing upload is not found")
        void completeMissing() {
            assertThrows(UploadNotFoundException.class,
                    () -> store.completeUpload(uid("gone"), parts -> allParts("x", parts)));
        }

        @Test
        @DisplayName("abort releases every part and forgets the upload")
        void abortReleasesEverything() {
            ingest("other.bin", h("SHARED"));
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"), h("SHARED"));
            storePart("u", 2, T0, h("A"));

            List<String> orphans = store.abortUpload(uid("u"), upload -> true).orElseThrow();

            assertEquals(List.of(h("A")), orphans, "SHARED is still held by other.bin");
            assertEquals(Map.of(h("SHARED"), 1), refCounts());
            assertEquals(Optional.empty(), store.getUpload(uid("u")));
        }

        @Test
        @DisplayName("abort is conditional: a refused predicate or a missing upload changes nothing")
        void abortIsConditional() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"));

            assertEquals(Optional.empty(), store.abortUpload(uid("u"), upload -> false));
            assertEquals(Map.of(h("A"), 1), refCounts());
            assertEquals(Optional.empty(), store.abortUpload(uid("gone"), upload -> true));
        }

        @Test
        @DisplayName("an in-flight pin keeps a chunk alive through an abort")
        void pinOutlivesAbort() {
            startUpload("u", "movie.mp4");
            storePart("u", 1, T0, h("A"));
            store.retain(h("A"));   // a concurrent upload of the same content

            assertEquals(List.of(), store.abortUpload(uid("u"), upload -> true).orElseThrow());
            assertTrue(store.isReferenced(h("A")));
        }

        @Test
        @DisplayName("uploads page cleanly in id order")
        void uploadsPage() {
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                ids.add(startUpload("u" + i, "k" + i).uploadId());
            }
            ids.sort(null);

            List<String> seen = new ArrayList<>();
            String after = null;
            List<MultipartUpload> page;
            do {
                page = store.uploadsAfter(after, 2);
                page.forEach(u -> seen.add(u.uploadId()));
                after = page.isEmpty() ? after : page.getLast().uploadId();
            } while (page.size() == 2);
            assertEquals(ids, seen);
        }
    }

    @Nested
    @DisplayName("listing with a delimiter and startAfter")
    class DelimitedListing {

        @BeforeEach
        void seed() {
            for (String key : List.of("a.txt", "docs/", "docs/a.txt", "docs/b.txt", "docs/sub/c.txt",
                    "docs/sub/deep/d.txt", "docs0/e.txt", "photos/1.jpg", "photos/2.jpg", "z.txt")) {
                ingest(key, h(key));
            }
        }

        private List<String> keys(ListPage page) {
            return page.objects().stream().map(ObjectSummary::key).toList();
        }

        @Test
        @DisplayName("the root splits into objects and folders, each folder once")
        void rootFolders() {
            ListPage page = store.list("", null, "/", 100);

            assertEquals(List.of("a.txt", "z.txt"), keys(page));
            assertEquals(List.of("docs/", "docs0/", "photos/"), page.commonPrefixes());
            assertFalse(page.truncated());
            assertNull(page.nextStartAfter());
        }

        @Test
        @DisplayName("under a prefix, the folder marker itself is an object and subfolders collapse")
        void insideAFolder() {
            ListPage page = store.list("docs/", null, "/", 100);

            assertEquals(List.of("docs/", "docs/a.txt", "docs/b.txt"), keys(page));
            assertEquals(List.of("docs/sub/"), page.commonPrefixes());
        }

        @Test
        @DisplayName("objects and folders count together against the limit, and paging resumes after either")
        void pagesAcrossFolders() {
            List<String> seen = new ArrayList<>();
            String after = null;
            ListPage page;
            int pages = 0;
            do {
                page = store.list("", after, "/", 2);
                seen.addAll(keys(page));
                seen.addAll(page.commonPrefixes());
                after = page.nextStartAfter();
                pages++;
            } while (page.truncated());

            assertEquals(3, pages);
            assertEquals(List.of("a.txt", "docs/", "docs0/", "photos/", "z.txt"),
                    seen.stream().sorted().toList(), "every entry exactly once");
        }

        @Test
        @DisplayName("a page that ends on a folder says so, and the next page skips that whole folder")
        void endsOnAFolder() {
            ListPage first = store.list("", null, "/", 2);
            assertEquals("docs/", first.nextStartAfter());
            assertTrue(first.truncated());

            ListPage second = store.list("", first.nextStartAfter(), "/", 100);
            assertEquals(List.of("docs0/", "photos/"), second.commonPrefixes());
            assertEquals(List.of("z.txt"), keys(second));
        }

        @Test
        @DisplayName("startAfter without a delimiter is strictly after, and a start before the prefix starts at it")
        void flatStartAfter() {
            assertEquals(List.of("docs/b.txt", "docs/sub/c.txt", "docs/sub/deep/d.txt"),
                    keys(store.list("docs/", "docs/a.txt", null, 100)));
            assertEquals(List.of("photos/1.jpg", "photos/2.jpg"), keys(store.list("photos/", "a", null, 100)));
            assertEquals(List.of(), keys(store.list("photos/", "zzz", null, 100)));
        }

        @Test
        @DisplayName("a multi-character delimiter works, and an empty one means flat")
        void otherDelimiters() {
            ListPage page = store.list("docs/", null, "/deep/", 100);
            assertEquals(List.of("docs/sub/deep/"), page.commonPrefixes());
            assertEquals(6, store.list("docs", null, "", 100).objects().size(), "docs0/ matches the prefix too");
        }

        @Test
        @DisplayName("an exact fit is not truncated")
        void exactFit() {
            ListPage page = store.list("photos/", null, "/", 2);
            assertFalse(page.truncated());
            assertNull(page.nextStartAfter());
        }
    }

    @Nested
    @DisplayName("concurrency")
    class Concurrency {

        /**
         * Hammers the store from many threads over a small shared chunk pool, then checks the
         * invariant directly: every reference count must equal the number of chunk-list
         * occurrences across the objects that survived. Any asymmetry between retain and release
         * shows up here as a count that is too high (a leaked blob) or too low (a blob that would
         * have been unlinked while still referenced).
         */
        @Test
        @DisplayName("reference counts match surviving occurrences after concurrent mutation")
        void invariantHoldsUnderConcurrentMutation() throws Exception {
            int threads = 16;
            int opsPerThread = 400;
            List<String> pool = List.of(h("A"), h("B"), h("C"), h("D"), h("E"));

            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            List<Thread> workers = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                int id = t;
                workers.add(Thread.ofPlatform().start(() -> {
                    Random rnd = new Random(id);
                    try {
                        start.await();
                        for (int i = 0; i < opsPerThread; i++) {
                            String key = "key-" + rnd.nextInt(threads);
                            switch (rnd.nextInt(3)) {
                                case 0 -> {
                                    // Ingest: retain each chunk, then commit — the real ordering.
                                    List<String> chunks = new ArrayList<>();
                                    for (int c = 0; c < 1 + rnd.nextInt(4); c++) {
                                        chunks.add(pool.get(rnd.nextInt(pool.size())));
                                    }
                                    chunks.forEach(store::retain);
                                    store.commit(metadata(key, chunks.toArray(String[]::new)));
                                }
                                case 1 -> store.delete(key);
                                default -> store.getAndRetain(key)
                                        .ifPresent(md -> store.release(md.chunkHashes()));
                            }
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                }));
            }

            start.countDown();
            for (Thread w : workers) {
                w.join();
            }
            assertNull(failure.get(), () -> "worker failed: " + failure.get());

            Map<String, Integer> expected = new HashMap<>();
            for (int i = 0; i < threads; i++) {
                store.get("key-" + i).ifPresent(md ->
                        md.chunkHashes().forEach(h -> expected.merge(h, 1, Integer::sum)));
            }
            assertEquals(expected, refCounts(),
                    "rc[h] must equal the surviving chunk-list occurrences of h once nothing is in flight");
        }

        /**
         * The same invariant with multipart uploads in the mix: parts stored, replaced, completed
         * into objects and aborted, concurrently with whole-object writes and deletes. The count
         * must equal the occurrences across surviving objects <em>and</em> stored parts.
         */
        @Test
        @DisplayName("reference counts match objects plus stored parts after concurrent multipart traffic")
        void invariantHoldsWithMultipartTraffic() throws Exception {
            int threads = 16;
            int opsPerThread = 300;
            int uploadSlots = 6;
            List<String> pool = List.of(h("A"), h("B"), h("C"), h("D"), h("E"));

            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int id = t;
                workers.add(Thread.ofPlatform().start(() -> {
                    Random rnd = new Random(id);
                    try {
                        start.await();
                        for (int i = 0; i < opsPerThread; i++) {
                            int slot = rnd.nextInt(uploadSlots);
                            String uploadId = uid("slot" + slot);
                            String key = "key-" + slot;
                            List<String> chunks = new ArrayList<>();
                            for (int c = 0; c < 1 + rnd.nextInt(3); c++) {
                                chunks.add(pool.get(rnd.nextInt(pool.size())));
                            }
                            switch (rnd.nextInt(6)) {
                                case 0 -> {
                                    try {
                                        store.createUpload(new MultipartUpload(uploadId, key, "x/y", T0, T0));
                                    } catch (IllegalStateException alreadyThere) {
                                        // another thread started this slot's upload
                                    }
                                }
                                case 1, 2 -> {
                                    chunks.forEach(store::retain);
                                    try {
                                        store.commitPart(new PartMetadata(uploadId, 1 + rnd.nextInt(3), 1, h("p"),
                                                T0, chunks));
                                    } catch (UploadNotFoundException gone) {
                                        store.release(chunks);   // the unwind ingest performs
                                    }
                                }
                                case 3 -> {
                                    try {
                                        store.completeUpload(uploadId, parts -> allParts(key,
                                                parts.stream().filter(p -> rnd.nextBoolean()).toList()));
                                    } catch (UploadNotFoundException gone) {
                                        // completed or aborted already
                                    }
                                }
                                case 4 -> store.abortUpload(uploadId, upload -> true);
                                default -> {
                                    if (rnd.nextBoolean()) {
                                        chunks.forEach(store::retain);
                                        store.commit(metadata(key, chunks.toArray(String[]::new)));
                                    } else {
                                        store.delete(key);
                                    }
                                }
                            }
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                }));
            }
            start.countDown();
            for (Thread w : workers) {
                w.join();
            }
            assertNull(failure.get(), () -> "worker failed: " + failure.get());

            Map<String, Integer> expected = new HashMap<>();
            for (int slot = 0; slot < uploadSlots; slot++) {
                store.get("key-" + slot).ifPresent(md ->
                        md.chunkHashes().forEach(h -> expected.merge(h, 1, Integer::sum)));
                store.parts(uid("slot" + slot)).ifPresent(parts -> parts.forEach(p ->
                        p.chunkHashes().forEach(h -> expected.merge(h, 1, Integer::sum))));
            }
            assertEquals(expected, refCounts(),
                    "rc[h] must equal the occurrences across surviving objects and stored parts");
        }
    }

    @Test
    @DisplayName("a commit's check sees the current object, and if it throws nothing changes and the pins are still held")
    void conditionalCommit() {
        List<Optional<ObjectMetadata>> seen = new ArrayList<>();
        store.retain(h("A"));
        store.commit(metadata("k", h("A")), seen::add);
        store.retain(h("B"));

        assertThrows(UnsupportedOperationException.class, () -> store.commit(metadata("k", h("B")), current -> {
            seen.add(current);
            throw new UnsupportedOperationException();
        }));

        assertEquals(List.of(Optional.empty(), Optional.of(metadata("k", h("A")))), seen);
        assertEquals(metadata("k", h("A")), store.get("k").orElseThrow());
        assertTrue(store.isCommitted(h("A")));
        assertFalse(store.isCommitted(h("B")));
        assertEquals(List.of(h("B")), store.release(List.of(h("B"))), "the caller still held its pin");
    }
}
