package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.ObjectSummary;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * In-memory {@link MetadataStore}. Metadata does not survive a restart; the blobs on disk do,
 * so a restart leaves every blob orphaned and unreferenced.
 *
 * <p>Because the state is process-local, <strong>chunk-service must run as a single
 * instance</strong> &mdash; a second replica would serve a disjoint view of storage. Fixing both
 * limitations is the same piece of work: swap this for a persistent, shared implementation.
 *
 * <h2>Locking</h2>
 * One {@link ReentrantReadWriteLock} guards both maps. A {@code ConcurrentHashMap} per map would
 * not be enough: every mutation touches both, and the interface promises callers never observe a
 * half-applied transition. The critical sections are pure map arithmetic, so they are short; the
 * rule that keeps them short is that <strong>callers do blob I/O outside the lock</strong>, which
 * is why the mutating methods return orphan lists instead of unlinking anything themselves.
 *
 * <h2>Committed references and pins</h2>
 * Counts are split the same way {@link RocksDbMetadataStore} splits them &mdash; committed
 * references in one map, in-flight pins in a {@link PinTable} &mdash; even though nothing here is
 * durable. The split is observable (a release can only drop a pin, a commit must hold a pin for
 * every chunk it installs), and the contract suite asserts it of both implementations.
 *
 * <p>A {@link TreeMap} rather than a hash map, so prefix listings are an ordered range scan and
 * results come out sorted by key &mdash; the same shape a RocksDB iterator would give.
 */
public final class InMemoryMetadataStore implements MetadataStore {

    private final NavigableMap<String, ObjectMetadata> objects = new TreeMap<>();
    /** Committed occurrences only. Invariant: every value is >= 1; zeros are removed. */
    private final NavigableMap<String, Integer> chunkRefs = new TreeMap<>();
    private final PinTable pins = new PinTable();
    private final NavigableMap<String, MultipartUpload> uploads = new TreeMap<>();
    /** Per upload id, its parts by number. An upload with no parts has no entry. */
    private final Map<String, NavigableMap<Integer, PartMetadata>> parts = new java.util.HashMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    @Override
    public Optional<ObjectMetadata> get(String key) {
        lock.readLock().lock();
        try {
            return Optional.ofNullable(objects.get(key));
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public Optional<ObjectMetadata> getAndRetain(String key) {
        lock.writeLock().lock();
        try {
            ObjectMetadata metadata = objects.get(key);
            if (metadata == null) {
                return Optional.empty();
            }
            pins.pinAll(metadata.chunkHashes());
            return Optional.of(metadata);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public ListPage list(String prefix, String startAfter, String delimiter, int limit) {
        if (limit <= 0) {
            return new ListPage(List.of(), false);
        }
        boolean grouping = delimiter != null && !delimiter.isEmpty();
        boolean after = startAfter != null && !startAfter.isEmpty() && startAfter.compareTo(prefix) >= 0;
        lock.readLock().lock();
        try {
            List<ObjectSummary> page = new ArrayList<>();
            List<String> prefixes = new ArrayList<>();
            String last = null;
            boolean truncated = false;
            // Seeks rather than a single iterator, so a folder is skipped in one step. Starting at
            // the prefix (or just after startAfter) keeps the cost proportional to the page.
            Map.Entry<String, ObjectMetadata> entry = after ? objects.higherEntry(startAfter) : objects.ceilingEntry(prefix);
            while (entry != null && entry.getKey().startsWith(prefix)) {
                String key = entry.getKey();
                String folder = grouping ? commonPrefix(key, prefix, delimiter) : null;
                if (folder != null && after && startAfter.startsWith(folder)) {
                    entry = firstEntryNotUnder(folder);   // a folder an earlier page already returned
                    continue;
                }
                if (page.size() + prefixes.size() == limit) {
                    truncated = true;
                    break;
                }
                if (folder != null) {
                    prefixes.add(folder);
                    last = folder;
                    entry = firstEntryNotUnder(folder);
                } else {
                    page.add(entry.getValue().toSummary());
                    last = key;
                    entry = objects.higherEntry(key);
                }
            }
            return new ListPage(page, truncated, prefixes, truncated ? last : null);
        } finally {
            lock.readLock().unlock();
        }
    }

    /** The key up to and including the first delimiter after the prefix, or null if it has none. */
    static String commonPrefix(String key, String prefix, String delimiter) {
        int at = key.indexOf(delimiter, prefix.length());
        return at < 0 ? null : key.substring(0, at + delimiter.length());
    }

    /** The first entry whose key does not start with {@code folder}. */
    private Map.Entry<String, ObjectMetadata> firstEntryNotUnder(String folder) {
        char lastChar = folder.charAt(folder.length() - 1);
        if (lastChar != Character.MAX_VALUE) {
            // In String order, every key starting with folder sorts below folder with its last
            // char incremented, and every key that does not, at or above it.
            return objects.ceilingEntry(folder.substring(0, folder.length() - 1) + (char) (lastChar + 1));
        }
        Map.Entry<String, ObjectMetadata> entry = objects.higherEntry(folder);
        while (entry != null && entry.getKey().startsWith(folder)) {
            entry = objects.higherEntry(entry.getKey());
        }
        return entry;
    }

    @Override
    public boolean isCommitted(String hash) {
        lock.readLock().lock();
        try {
            return chunkRefs.containsKey(hash);
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<String> committedChunksAfter(String afterHash, int limit) {
        lock.readLock().lock();
        try {
            NavigableMap<String, Integer> tail = afterHash == null ? chunkRefs : chunkRefs.tailMap(afterHash, false);
            return tail.keySet().stream().limit(Math.max(0, limit)).toList();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<ObjectMetadata> objectsAfter(String afterKey, int limit) {
        lock.readLock().lock();
        try {
            NavigableMap<String, ObjectMetadata> tail = afterKey == null ? objects : objects.tailMap(afterKey, false);
            return tail.values().stream().limit(Math.max(0, limit)).toList();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public boolean isReferenced(String hash) {
        lock.readLock().lock();
        try {
            return chunkRefs.containsKey(hash) || pins.count(hash) > 0;
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void retain(String hash) {
        lock.writeLock().lock();
        try {
            pins.pin(hash);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public List<String> release(List<String> hashes) {
        if (hashes.isEmpty()) {
            return List.of();
        }
        lock.writeLock().lock();
        try {
            return pins.unpinAll(hashes).stream().filter(hash -> !chunkRefs.containsKey(hash)).toList();
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public List<String> commit(ObjectMetadata metadata, Consumer<Optional<ObjectMetadata>> check) {
        lock.writeLock().lock();
        try {
            check.accept(Optional.ofNullable(objects.get(metadata.key())));
            // The upload's pins become the new object's committed references. Transferred
            // before the old version is released, so chunks the versions share never touch zero.
            pins.unpinAll(metadata.chunkHashes());
            for (String hash : metadata.chunkHashes()) {
                chunkRefs.merge(hash, 1, Integer::sum);
            }
            ObjectMetadata previous = objects.put(metadata.key(), metadata);
            return previous == null ? List.of() : releaseLocked(previous.chunkHashes());
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public Optional<DeleteResult> delete(String key) {
        lock.writeLock().lock();
        try {
            ObjectMetadata removed = objects.remove(key);
            if (removed == null) {
                return Optional.empty();
            }
            return Optional.of(new DeleteResult(removed, releaseLocked(removed.chunkHashes())));
        } finally {
            lock.writeLock().unlock();
        }
    }

    // --- multipart uploads --------------------------------------------------------------------

    @Override
    public void createUpload(MultipartUpload upload) {
        lock.writeLock().lock();
        try {
            if (uploads.putIfAbsent(upload.uploadId(), upload) != null) {
                throw new IllegalStateException("upload " + upload.uploadId() + " already exists");
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public Optional<MultipartUpload> getUpload(String uploadId) {
        lock.readLock().lock();
        try {
            return Optional.ofNullable(uploads.get(uploadId));
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<MultipartUpload> uploadsAfter(String afterUploadId, int limit) {
        lock.readLock().lock();
        try {
            NavigableMap<String, MultipartUpload> tail =
                    afterUploadId == null ? uploads : uploads.tailMap(afterUploadId, false);
            return tail.values().stream().limit(Math.max(0, limit)).toList();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public Optional<List<PartMetadata>> parts(String uploadId) {
        lock.readLock().lock();
        try {
            if (!uploads.containsKey(uploadId)) {
                return Optional.empty();
            }
            return Optional.of(partsOf(uploadId));
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<String> commitPart(PartMetadata part) {
        lock.writeLock().lock();
        try {
            MultipartUpload upload = uploads.get(part.uploadId());
            if (upload == null) {
                throw new UploadNotFoundException(part.uploadId());   // before touching the pins
            }
            pins.unpinAll(part.chunkHashes());
            for (String hash : part.chunkHashes()) {
                chunkRefs.merge(hash, 1, Integer::sum);
            }
            uploads.put(upload.uploadId(), upload.touchedAt(part.createdAt()));
            PartMetadata previous = parts.computeIfAbsent(part.uploadId(), id -> new TreeMap<>())
                    .put(part.partNumber(), part);
            return previous == null ? List.of() : releaseLocked(previous.chunkHashes());
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public CompleteResult completeUpload(String uploadId, Function<List<PartMetadata>, ObjectMetadata> assemble) {
        lock.writeLock().lock();
        try {
            MultipartUpload upload = uploads.get(uploadId);
            if (upload == null) {
                throw new UploadNotFoundException(uploadId);
            }
            List<PartMetadata> stored = partsOf(uploadId);
            ObjectMetadata object = assemble.apply(stored);
            if (!object.key().equals(upload.key())) {
                throw new IllegalStateException("upload " + uploadId + " is for " + upload.key()
                        + ", not " + object.key());
            }
            PartMetadata.requireDrawnFrom(object.chunkHashes(), stored);

            // The object's references first, so chunks it takes from the parts go n -> n+1 -> n
            // and are never reported as orphans.
            for (String hash : object.chunkHashes()) {
                chunkRefs.merge(hash, 1, Integer::sum);
            }
            List<String> orphaned = new ArrayList<>();
            for (PartMetadata part : stored) {
                orphaned.addAll(releaseLocked(part.chunkHashes()));
            }
            ObjectMetadata previous = objects.put(object.key(), object);
            if (previous != null) {
                orphaned.addAll(releaseLocked(previous.chunkHashes()));
            }
            uploads.remove(uploadId);
            parts.remove(uploadId);
            return new CompleteResult(object, orphaned);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public Optional<List<String>> abortUpload(String uploadId, Predicate<MultipartUpload> onlyIf) {
        lock.writeLock().lock();
        try {
            MultipartUpload upload = uploads.get(uploadId);
            if (upload == null || !onlyIf.test(upload)) {
                return Optional.empty();
            }
            List<String> orphaned = new ArrayList<>();
            for (PartMetadata part : partsOf(uploadId)) {
                orphaned.addAll(releaseLocked(part.chunkHashes()));
            }
            uploads.remove(uploadId);
            parts.remove(uploadId);
            return Optional.of(orphaned);
        } finally {
            lock.writeLock().unlock();
        }
    }

    private List<PartMetadata> partsOf(String uploadId) {
        NavigableMap<Integer, PartMetadata> byNumber = parts.get(uploadId);
        return byNumber == null ? List.of() : List.copyOf(byNumber.values());
    }

    /** Drops committed references; a hash is orphaned only if no pin holds it either. */
    private List<String> releaseLocked(List<String> hashes) {
        List<String> orphaned = new ArrayList<>();
        for (String hash : hashes) {
            Integer current = chunkRefs.get(hash);
            if (current == null) {
                // Only reachable if an object's chunk list and the counts disagree, which
                // would mean the store itself is corrupt.
                throw new IllegalStateException(
                        "committed chunk " + hash + " has no reference count; the store is inconsistent");
            }
            if (current == 1) {
                chunkRefs.remove(hash);   // keep the map free of zero-valued entries
                if (pins.count(hash) == 0) {
                    orphaned.add(hash);
                }
            } else {
                chunkRefs.put(hash, current - 1);
            }
        }
        return orphaned;
    }

    /** Visible for tests and diagnostics: committed references plus pins, 0 if absent. */
    public int refCount(String hash) {
        lock.readLock().lock();
        try {
            return chunkRefs.getOrDefault(hash, 0) + pins.count(hash);
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Visible for tests: committed references plus pins for every tracked hash. Never a zero. */
    public Map<String, Integer> refCounts() {
        lock.readLock().lock();
        try {
            Map<String, Integer> counts = new TreeMap<>(chunkRefs);
            pins.snapshot().forEach((hash, pinned) -> counts.merge(hash, pinned, Integer::sum));
            return Map.copyOf(counts);
        } finally {
            lock.readLock().unlock();
        }
    }

    public int objectCount() {
        lock.readLock().lock();
        try {
            return objects.size();
        } finally {
            lock.readLock().unlock();
        }
    }
}
