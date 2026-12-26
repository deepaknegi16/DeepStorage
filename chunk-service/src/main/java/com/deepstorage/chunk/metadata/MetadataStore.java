package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.ObjectSummary;

import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The metadata key-value store: object metadata plus chunk reference counts.
 *
 * <h2>Why these two live behind one interface</h2>
 * They must change together. Installing an object's metadata and adjusting the reference counts
 * of its chunks is one transition; if another thread could observe it half-applied it would see
 * either a chunk list pointing at blobs nobody has pinned, or reference counts for an object
 * that does not exist. Keeping them in one interface makes that atomicity expressible, and lets
 * a future RocksDB implementation satisfy it with a single {@code WriteBatch}.
 *
 * <h2>Reference counting: retain before you write</h2>
 * The count for a hash is:
 * <pre>
 *   rc[h] = (occurrences of h across all committed objects' chunk lists)
 *         + (occurrences retained by in-flight uploads and downloads)
 * </pre>
 * so {@code rc[h] == 0} means nothing references the blob, committed or in flight, and it is
 * safe to unlink.
 *
 * <p>The two terms are held separately. Committed references are durable; in-flight ones are
 * <em>pins</em>, which live only as long as the process, since no request outlives it. Taking or
 * dropping a pin ({@link #retain}, {@link #getAndRetain}, {@link #release}) therefore costs no
 * I/O, and {@link #commit} converts an upload's pins into committed references in the same atomic
 * write that installs the object. Implementations must consult both terms under one lock, so a
 * pin is visible to a concurrent delete the moment it is taken.
 *
 * <p>Two further consequences the implementation depends on:
 *
 * <p><strong>Occurrences, not distinct hashes.</strong> A chunk that repeats within one object
 * (12 MiB of zeros is three occurrences of one hash) counts three times, and is released three
 * times. Counting per occurrence in one direction and per distinct hash in the other is the bug
 * to avoid: increment-by-occurrence with decrement-by-distinct leaks blobs forever, and the
 * reverse deletes blobs that are still referenced.
 *
 * <p><strong>Retain first, then write the blob.</strong> Pinning a chunk before its blob exists
 * closes two holes. An overwrite of {@code [A,B,C]} with {@code [A,B,D]} retains A and B again
 * before releasing the old list, so their counts go 1&rarr;2&rarr;1 and never touch zero &mdash;
 * whereas releasing the old list first would drive A and B to zero and unlink blobs the new
 * object needs. And because the pin exists before the blob does, there is no window in which a
 * concurrent delete can sweep a blob this upload is about to reference.
 *
 * <h2>Orphans are returned, not deleted</h2>
 * Mutating methods return the hashes that reached zero and leave unlinking to the caller. That
 * keeps this store a pure data structure with no knowledge of the blob store, and keeps file
 * I/O out of the critical section.
 *
 * <h2>Multipart uploads</h2>
 * An upload's parts hold <em>committed</em> references, not pins, because a part must outlive
 * the request that stored it and the process too. So the committed term above is really
 * "occurrences across all committed objects' <em>and stored parts'</em> chunk lists".
 * {@link #commitPart} converts a part's pins the way {@link #commit} does an object's;
 * {@link #completeUpload} moves the parts' references to the assembled object in one atomic
 * write; {@link #abortUpload} drops them.
 */
public interface MetadataStore {

    /**
     * @param truncated      true when the listing stopped at {@code limit} and more entries match
     * @param commonPrefixes with a delimiter, the folders found, each counted once against the limit
     * @param nextStartAfter when truncated, the last key or common prefix returned, to pass as
     *                       {@code startAfter} for the next page; null otherwise
     */
    record ListPage(List<ObjectSummary> objects, boolean truncated, List<String> commonPrefixes,
                    String nextStartAfter) {
        public ListPage {
            objects = List.copyOf(objects);
            commonPrefixes = List.copyOf(commonPrefixes);
        }

        public ListPage(List<ObjectSummary> objects, boolean truncated) {
            this(objects, truncated, List.of(), null);
        }
    }

    /** @param orphans hashes that reached zero references and can now be unlinked */
    record DeleteResult(ObjectMetadata removed, List<String> orphans) {
        public DeleteResult {
            orphans = List.copyOf(orphans);
        }
    }

    /** Metadata without pinning anything. For HEAD and other paths that never open a blob. */
    Optional<ObjectMetadata> get(String key);

    /**
     * Reads metadata and pins every chunk in its list, atomically.
     *
     * <p>Atomicity is the whole point: a plain {@code get} followed by a separate retain leaves
     * a window in which a concurrent delete drops the last reference and the blobs are unlinked
     * before the reader pins them, which surfaces as a read failure partway through a response
     * whose {@code Content-Length} has already been sent.
     *
     * <p>The caller <strong>must</strong> pass the returned chunk list to
     * {@link #release(List)} when finished, in a {@code finally}.
     */
    Optional<ObjectMetadata> getAndRetain(String key);

    default ListPage list(String prefix, int limit) {
        return list(prefix, null, null, limit);
    }

    /**
     * Up to {@code limit} entries under {@code prefix}, in key order, starting strictly after
     * {@code startAfter} when it is given.
     *
     * <p>With a non-empty {@code delimiter}, every key that contains it after the prefix is
     * collapsed into one common prefix: the prefix plus the key up to and including the first such
     * delimiter. That is S3's folder view. Each common prefix counts once against {@code limit},
     * and the keys under it are skipped with a seek, not read, so a folder of a million objects
     * costs one entry. A {@code startAfter} that a common prefix is a prefix of skips that whole
     * folder, which is what makes {@link ListPage#nextStartAfter} work when a page ends on one.
     *
     * @param startAfter null or empty to start at the prefix
     * @param delimiter  null or empty for a flat listing
     */
    ListPage list(String prefix, String startAfter, String delimiter, int limit);

    /**
     * Whether a committed object or stored part references {@code hash}; pins do not count. A committed hash's
     * blob must exist, so this is what an integrity check asks, where {@link #isReferenced} is
     * what deletion asks.
     */
    boolean isCommitted(String hash);

    /**
     * One page of the distinct committed chunk hashes, in ascending order, strictly after
     * {@code afterHash} (from the start when null). Pinned-only hashes are not included.
     *
     * <p>Paged rather than streamed so that a full scan never holds the store's lock for longer
     * than one page: each page is a consistent read, the scan as a whole is not.
     */
    List<String> committedChunksAfter(String afterHash, int limit);

    /**
     * One page of objects, with their chunk lists, in key order, strictly after {@code afterKey}
     * (from the start when null). Paged for the same reason as {@link #committedChunksAfter}.
     */
    List<ObjectMetadata> objectsAfter(String afterKey, int limit);

    /**
     * Whether anything references {@code hash} right now: a committed object or an in-flight pin.
     *
     * <p>The orphan lists the mutators return are stale as soon as they return, because another
     * thread can pin the hash again before the caller unlinks it. Callers re-check with this,
     * under a per-hash lock their blob writes also take, immediately before unlinking.
     */
    boolean isReferenced(String hash);

    /**
     * Pins one chunk. Used during ingest, once per chunk as it is discovered. In memory only: a
     * pin is visible to other operations at once, but is not persisted and does not survive a
     * restart.
     */
    void retain(String hash);

    /**
     * Drops one pin per element, so a list containing a hash twice releases it twice. Only pins
     * can be released this way; committed references go with {@link #commit} and {@link #delete}.
     *
     * @return hashes that reached zero references, pinned and committed
     * @throws IllegalStateException if an occurrence is not pinned, which means a retain and a
     *                               release have gone out of balance somewhere; nothing changes
     */
    List<String> release(List<String> hashes);

    /**
     * Installs {@code metadata} under its key and releases the chunk list of the version it
     * replaces, if any.
     *
     * <p>It does <em>not</em> release the new object's chunks: the pins taken during ingest,
     * one per occurrence, are converted into the committed references, atomically with
     * installing the metadata.
     *
     * @return hashes orphaned by the replaced version
     * @throws IllegalStateException if the caller does not hold a pin for every occurrence in the
     *                               chunk list; nothing changes
     */
    default List<String> commit(ObjectMetadata metadata) {
        return commit(metadata, current -> { });
    }

    /**
     * As {@link #commit(ObjectMetadata)}, if {@code check} accepts the object now at the key.
     *
     * <p>{@code check} runs under the store's lock, so the object cannot change between being
     * checked and being replaced; it must be quick and must not call back into this store. If it
     * throws, nothing changes, the caller still holds its pins, and the exception propagates.
     */
    List<String> commit(ObjectMetadata metadata, Consumer<Optional<ObjectMetadata>> check);

    /** @return empty if the key does not exist */
    Optional<DeleteResult> delete(String key);

    // --- multipart uploads --------------------------------------------------------------------

    /** @param orphans hashes that reached zero references and can now be unlinked */
    record CompleteResult(ObjectMetadata object, List<String> orphans) {
        public CompleteResult {
            orphans = List.copyOf(orphans);
        }
    }

    /**
     * Records a new, empty upload, durably.
     *
     * @throws IllegalStateException if an upload with this id already exists; nothing changes
     */
    void createUpload(MultipartUpload upload);

    Optional<MultipartUpload> getUpload(String uploadId);

    /** One page of uploads in progress, in upload-id order, strictly after {@code afterUploadId}. */
    List<MultipartUpload> uploadsAfter(String afterUploadId, int limit);

    /** @return the upload's stored parts in part-number order; empty if there is no such upload */
    Optional<List<PartMetadata>> parts(String uploadId);

    /**
     * Stores {@code part} under its upload, replacing any part with the same number, and moves the
     * upload's {@code updatedAt} to the part's {@code createdAt}.
     *
     * <p>Like {@link #commit}, the caller's pins (one per occurrence) become committed references
     * atomically with the write.
     *
     * @return hashes orphaned by the replaced part
     * @throws UploadNotFoundException if the upload does not exist (it may have been completed or
     *                                 aborted while the part streamed in); nothing changes and the
     *                                 caller still holds its pins
     * @throws IllegalStateException   if the caller does not hold a pin for every occurrence
     */
    List<String> commitPart(PartMetadata part);

    /**
     * Turns the upload into an object, atomically: installs the object, moves the references of
     * the parts it uses to it, releases parts it does not use and the version of the key it
     * replaces, and forgets the upload.
     *
     * <p>{@code assemble} is given the stored parts in part-number order and returns the object to
     * install. It runs under the store's lock, so the parts cannot change between being chosen
     * and being committed; it must therefore be quick and must not call back into this store. If
     * it throws, nothing changes and the exception propagates.
     *
     * @throws UploadNotFoundException if the upload does not exist
     * @throws IllegalStateException   if the object's key is not the upload's, or it references a
     *                                 chunk more often than the parts hold it
     */
    CompleteResult completeUpload(String uploadId, Function<List<PartMetadata>, ObjectMetadata> assemble);

    /**
     * Forgets the upload and releases every part's references, if the upload exists and
     * {@code onlyIf} accepts it. The test is made under the store's lock, so an expiry can ask
     * "still idle?" without racing a part that is being stored.
     *
     * @return the orphaned hashes; empty if there was no such upload or {@code onlyIf} refused
     */
    Optional<List<String>> abortUpload(String uploadId, Predicate<MultipartUpload> onlyIf);
}
