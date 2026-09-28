package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.ObjectSummary;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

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
 * <p>A {@link TreeMap} rather than a hash map, so prefix listings are an ordered range scan and
 * results come out sorted by key &mdash; the same shape a RocksDB iterator would give.
 */
@Component
public final class InMemoryMetadataStore implements MetadataStore {

    private final NavigableMap<String, ObjectMetadata> objects = new TreeMap<>();
    /** Invariant: every value is >= 1. Entries are removed when they reach zero. */
    private final Map<String, Integer> chunkRefs = new TreeMap<>();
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
            for (String hash : metadata.chunkHashes()) {
                retainLocked(hash);
            }
            return Optional.of(metadata);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public ListPage list(String prefix, int limit) {
        if (limit <= 0) {
            return new ListPage(List.of(), false);
        }
        lock.readLock().lock();
        try {
            List<ObjectSummary> page = new ArrayList<>();
            boolean truncated = false;
            // tailMap starts the scan at the first key that could match, so the cost is
            // proportional to the matches, not to the size of the store.
            for (ObjectMetadata metadata : objects.tailMap(prefix, true).values()) {
                if (!metadata.key().startsWith(prefix)) {
                    break;   // ordered map: the first miss means no later key can match either
                }
                if (page.size() == limit) {
                    truncated = true;
                    break;
                }
                page.add(metadata.toSummary());
            }
            return new ListPage(page, truncated);
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void retain(String hash) {
        lock.writeLock().lock();
        try {
            retainLocked(hash);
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
            return releaseLocked(hashes);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public List<String> commit(ObjectMetadata metadata) {
        lock.writeLock().lock();
        try {
            ObjectMetadata previous = objects.put(metadata.key(), metadata);
            // The new object's chunks were retained during ingest; those retains become its
            // committed references, so they are deliberately not released here. Only the
            // version being replaced gives up its references.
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

    private void retainLocked(String hash) {
        chunkRefs.merge(hash, 1, Integer::sum);
    }

    private List<String> releaseLocked(List<String> hashes) {
        List<String> orphaned = new ArrayList<>();
        for (String hash : hashes) {
            Integer current = chunkRefs.get(hash);
            if (current == null) {
                // A retain and a release have gone out of balance. Loud rather than silent: the
                // alternative is a store that quietly drifts and reports blobs as reclaimable
                // while objects still point at them. Callers unwinding a failed upload guard
                // this so it cannot mask an original error.
                throw new IllegalStateException(
                        "release of unreferenced chunk " + hash + "; retain/release are unbalanced");
            }
            if (current == 1) {
                chunkRefs.remove(hash);   // keep the map free of zero-valued entries
                orphaned.add(hash);
            } else {
                chunkRefs.put(hash, current - 1);
            }
        }
        return orphaned;
    }

    /** Visible for tests and diagnostics: current reference count, 0 if absent. */
    public int refCount(String hash) {
        lock.readLock().lock();
        try {
            return chunkRefs.getOrDefault(hash, 0);
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Visible for tests: a snapshot of every tracked hash. Should never contain a zero. */
    public Map<String, Integer> refCounts() {
        lock.readLock().lock();
        try {
            return Map.copyOf(chunkRefs);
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
