package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.ObjectSummary;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Slice;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Persistent {@link MetadataStore} backed by an embedded RocksDB instance.
 *
 * <p>Two column families, mirroring the two keyspaces the interface describes:
 * <ul>
 *   <li>{@code objects}: UTF-8 key &rarr; {@link MetadataCodec} object record</li>
 *   <li>{@code chunk_refs}: raw 32-byte chunk hash &rarr; big-endian {@code i64} count</li>
 * </ul>
 *
 * <h2>What this fixes, and what it does not</h2>
 * Metadata now survives a restart, so blobs are no longer all orphaned when the process stops.
 * It does <strong>not</strong> make chunk-service horizontally scalable: RocksDB is embedded and
 * takes an exclusive lock on its directory, so a second instance pointed at the same storage root
 * fails to start rather than corrupting anything. Sharing the storage tier is a separate piece of
 * work — a networked metadata service, or key-space sharding across instances.
 *
 * <h2>Why a lock rather than RocksDB transactions</h2>
 * Adjusting a reference count is a read-modify-write, and a bare {@link WriteBatch} does not make
 * that atomic: two threads could both read 1, both write 2, and lose an increment.
 * {@code TransactionDB} with {@code getForUpdate} would solve it, but so does the
 * {@link ReentrantReadWriteLock} this class already needs for the same reason the in-memory
 * implementation needs one — every mutation spans both column families, and callers must never
 * observe a half-applied transition. Since RocksDB is embedded and single-process by
 * construction, in-process locking is sufficient <em>and</em> complete; adding a transaction layer
 * on top would buy nothing and cost a second concurrency-control mechanism to reason about.
 *
 * <p>So: the lock provides isolation, and {@code WriteBatch} provides atomic, durable
 * application. Both are needed, for different properties.
 *
 * <h2>Durability</h2>
 * Writes are fsynced ({@code WriteOptions.setSync(true)}) by default, because a {@code 201} must
 * not be able to outlive the metadata it reports. The blob is already fsynced before its rename,
 * so with this the whole write path is durable before the response is sent. It can be relaxed
 * with {@code deepstorage.metadata.sync-writes=false}, which trades that guarantee for throughput
 * &mdash; a machine crash may then lose recently acknowledged objects.
 *
 * <h2>Listing order</h2>
 * Keys are UTF-8 and RocksDB's default comparator is bytewise, which for UTF-8 is exactly
 * code-point order. That matches the in-memory implementation's {@code TreeMap} ordering for every
 * key in the Basic Multilingual Plane. The two differ only for supplementary characters, where
 * Java's {@code String.compareTo} compares UTF-16 surrogate pairs rather than code points.
 */
public final class RocksDbMetadataStore implements MetadataStore, Closeable {

    private static final Logger log = LoggerFactory.getLogger(RocksDbMetadataStore.class);

    private static final byte[] CF_OBJECTS = "objects".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CF_CHUNK_REFS = "chunk_refs".getBytes(StandardCharsets.UTF_8);

    /** SHA-256 in hex. */
    private static final int HASH_HEX_LENGTH = 64;

    static {
        RocksDB.loadLibrary();
    }

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private final RocksDB db;
    private final ColumnFamilyHandle defaultCf;
    private final ColumnFamilyHandle objectsCf;
    private final ColumnFamilyHandle chunkRefsCf;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final WriteOptions writeOptions;
    private final Path directory;

    public RocksDbMetadataStore(Path directory, boolean syncWrites) {
        this.directory = directory;
        try {
            Files.createDirectories(directory);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Cannot create the metadata directory " + directory, e);
        }

        this.cfOptions = new ColumnFamilyOptions().optimizeUniversalStyleCompaction();
        this.dbOptions = new DBOptions()
                .setCreateIfMissing(true)
                .setCreateMissingColumnFamilies(true);

        // RocksDB requires the default column family to be opened even when unused.
        List<ColumnFamilyDescriptor> descriptors = List.of(
                new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions),
                new ColumnFamilyDescriptor(CF_OBJECTS, cfOptions),
                new ColumnFamilyDescriptor(CF_CHUNK_REFS, cfOptions));
        List<ColumnFamilyHandle> handles = new ArrayList<>(descriptors.size());

        try {
            this.db = RocksDB.open(dbOptions, directory.toString(), descriptors, handles);
        } catch (RocksDBException e) {
            cfOptions.close();
            dbOptions.close();
            // The overwhelmingly common cause is a second instance pointed at the same root.
            throw new IllegalStateException("Cannot open the metadata store at " + directory
                    + " (is another chunk-service instance already using it?)", e);
        }
        this.defaultCf = handles.get(0);
        this.objectsCf = handles.get(1);
        this.chunkRefsCf = handles.get(2);
        this.writeOptions = new WriteOptions().setSync(syncWrites);

        log.info("Metadata store opened at {} ({} objects, {} tracked chunks, sync-writes={})",
                directory.toAbsolutePath(), countEntries(objectsCf), countEntries(chunkRefsCf), syncWrites);
    }

    // --- reads --------------------------------------------------------------------------------

    @Override
    public Optional<ObjectMetadata> get(String key) {
        lock.readLock().lock();
        try {
            return readObject(key);
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public Optional<ObjectMetadata> getAndRetain(String key) {
        lock.writeLock().lock();
        try {
            Optional<ObjectMetadata> found = readObject(key);
            if (found.isEmpty()) {
                return Optional.empty();
            }
            ObjectMetadata metadata = found.get();
            // One batch, so the pins for the whole chunk list land together.
            try (WriteBatch batch = new WriteBatch()) {
                Map<String, Long> counts = currentCounts(metadata.chunkHashes());
                for (String hash : metadata.chunkHashes()) {
                    long next = counts.merge(hash, 1L, Long::sum);
                    batch.put(chunkRefsCf, hashKey(hash), MetadataCodec.encodeRefCount(next));
                }
                write(batch);
            } catch (RocksDBException e) {
                throw new MetadataStoreException("Pinning the chunks of " + key + " failed", e);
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
        byte[] prefixBytes = MetadataCodec.encodeKey(prefix);
        lock.readLock().lock();
        // An upper bound lets RocksDB stop the scan itself instead of us reading past the range.
        try (Slice upperBound = successorSlice(prefixBytes);
             ReadOptions options = upperBound == null ? new ReadOptions()
                     : new ReadOptions().setIterateUpperBound(upperBound);
             RocksIterator it = db.newIterator(objectsCf, options)) {

            List<ObjectSummary> page = new ArrayList<>();
            boolean truncated = false;
            for (it.seek(prefixBytes); it.isValid(); it.next()) {
                if (!startsWith(it.key(), prefixBytes)) {
                    break;   // ordered scan: the first miss means no later key can match
                }
                if (page.size() == limit) {
                    truncated = true;
                    break;
                }
                page.add(MetadataCodec.decodeObject(it.value()).toSummary());
            }
            it.status();
            return new ListPage(page, truncated);
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Listing keys under '" + prefix + "' failed", e);
        } finally {
            lock.readLock().unlock();
        }
    }

    // --- mutations ----------------------------------------------------------------------------

    @Override
    public void retain(String hash) {
        lock.writeLock().lock();
        try (WriteBatch batch = new WriteBatch()) {
            batch.put(chunkRefsCf, hashKey(hash), MetadataCodec.encodeRefCount(readCount(hash) + 1));
            write(batch);
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Retaining chunk " + hash + " failed", e);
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
        try (WriteBatch batch = new WriteBatch()) {
            List<String> orphaned = releaseInto(batch, hashes);
            write(batch);
            return orphaned;
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Releasing " + hashes.size() + " chunk reference(s) failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public List<String> commit(ObjectMetadata metadata) {
        lock.writeLock().lock();
        try (WriteBatch batch = new WriteBatch()) {
            Optional<ObjectMetadata> previous = readObject(metadata.key());
            batch.put(objectsCf, MetadataCodec.encodeKey(metadata.key()), MetadataCodec.encodeObject(metadata));
            // The new object's chunks were retained during ingest and those retains become its
            // committed references, so only the replaced version gives anything up.
            List<String> orphaned = previous
                    .map(old -> releaseInto(batch, old.chunkHashes()))
                    .orElseGet(List::of);
            write(batch);
            return orphaned;
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Committing " + metadata.key() + " failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public Optional<DeleteResult> delete(String key) {
        lock.writeLock().lock();
        try (WriteBatch batch = new WriteBatch()) {
            Optional<ObjectMetadata> found = readObject(key);
            if (found.isEmpty()) {
                return Optional.empty();
            }
            ObjectMetadata removed = found.get();
            batch.delete(objectsCf, MetadataCodec.encodeKey(key));
            List<String> orphaned = releaseInto(batch, removed.chunkHashes());
            write(batch);
            return Optional.of(new DeleteResult(removed, orphaned));
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Deleting " + key + " failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Stages one decrement per occurrence into {@code batch} and returns the hashes that reached
     * zero. Counts are tracked in a local map first, so a hash appearing several times in
     * {@code hashes} decrements several times even though the batch is not readable mid-flight.
     */
    private List<String> releaseInto(WriteBatch batch, List<String> hashes) {
        Map<String, Long> counts = currentCounts(hashes);
        List<String> orphaned = new ArrayList<>();
        try {
            for (String hash : hashes) {
                long current = counts.getOrDefault(hash, 0L);
                if (current <= 0) {
                    throw new IllegalStateException(
                            "release of unreferenced chunk " + hash + "; retain/release are unbalanced");
                }
                long next = current - 1;
                counts.put(hash, next);
                if (next == 0) {
                    batch.delete(chunkRefsCf, hashKey(hash));   // no zero-valued entries
                    orphaned.add(hash);
                } else {
                    batch.put(chunkRefsCf, hashKey(hash), MetadataCodec.encodeRefCount(next));
                }
            }
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Staging chunk reference updates failed", e);
        }
        return orphaned;
    }

    // --- storage primitives -------------------------------------------------------------------

    private Optional<ObjectMetadata> readObject(String key) {
        try {
            byte[] value = db.get(objectsCf, MetadataCodec.encodeKey(key));
            return value == null ? Optional.empty() : Optional.of(MetadataCodec.decodeObject(value));
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Reading metadata for " + key + " failed", e);
        }
    }

    private long readCount(String hash) {
        try {
            byte[] value = db.get(chunkRefsCf, hashKey(hash));
            return value == null ? 0L : MetadataCodec.decodeRefCount(value);
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Reading the reference count of " + hash + " failed", e);
        }
    }

    /** Snapshots the counts for the distinct hashes in {@code hashes}, for in-memory arithmetic. */
    private Map<String, Long> currentCounts(List<String> hashes) {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (String hash : hashes) {
            counts.computeIfAbsent(hash, this::readCount);
        }
        return counts;
    }

    private void write(WriteBatch batch) throws RocksDBException {
        db.write(writeOptions, batch);
    }

    /**
     * Chunk hashes are stored as raw bytes, halving the key size versus hex.
     *
     * <p>Validated first so a malformed hash fails with a message that names the problem, rather
     * than with whatever {@code parseHex} happens to throw several frames down.
     */
    private static byte[] hashKey(String hash) {
        if (hash == null || hash.length() != HASH_HEX_LENGTH) {
            throw new IllegalArgumentException(
                    "A chunk hash must be " + HASH_HEX_LENGTH + " hex characters (SHA-256), got: " + hash);
        }
        try {
            return java.util.HexFormat.of().parseHex(hash);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("A chunk hash must be lowercase hex, got: " + hash, e);
        }
    }

    private static boolean startsWith(byte[] key, byte[] prefix) {
        return key.length >= prefix.length
                && Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length);
    }

    /**
     * The smallest byte string greater than every key with this prefix, used as an exclusive
     * iteration bound. Null when the prefix is empty or is entirely {@code 0xFF} bytes, in which
     * case no bound exists and the scan runs to the end of the column family.
     */
    private static Slice successorSlice(byte[] prefix) {
        byte[] bound = prefix.clone();
        for (int i = bound.length - 1; i >= 0; i--) {
            if (bound[i] != (byte) 0xFF) {
                bound[i]++;
                return new Slice(Arrays.copyOf(bound, i + 1));
            }
        }
        return null;
    }

    private long countEntries(ColumnFamilyHandle cf) {
        long count = 0;
        try (RocksIterator it = db.newIterator(cf)) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                count++;
            }
        }
        return count;
    }

    // --- diagnostics, mirroring InMemoryMetadataStore -----------------------------------------

    /** Current reference count, 0 if absent. */
    public int refCount(String hash) {
        lock.readLock().lock();
        try {
            return (int) Math.min(Integer.MAX_VALUE, readCount(hash));
        } finally {
            lock.readLock().unlock();
        }
    }

    /** A snapshot of every tracked hash. Should never contain a zero. */
    public Map<String, Integer> refCounts() {
        lock.readLock().lock();
        try (RocksIterator it = db.newIterator(chunkRefsCf)) {
            Map<String, Integer> counts = new LinkedHashMap<>();
            java.util.HexFormat hex = java.util.HexFormat.of();
            for (it.seekToFirst(); it.isValid(); it.next()) {
                counts.put(hex.formatHex(it.key()), (int) MetadataCodec.decodeRefCount(it.value()));
            }
            return Map.copyOf(counts);
        } finally {
            lock.readLock().unlock();
        }
    }

    public int objectCount() {
        lock.readLock().lock();
        try {
            return (int) countEntries(objectsCf);
        } finally {
            lock.readLock().unlock();
        }
    }

    public Path directory() {
        return directory;
    }

    /**
     * Closes the database. Order matters: column family handles and options must outlive the
     * {@code RocksDB} instance's use and be released after it, or the JNI layer frees memory the
     * native side still references.
     */
    @Override
    public void close() {
        lock.writeLock().lock();
        try {
            objectsCf.close();
            chunkRefsCf.close();
            defaultCf.close();
            db.close();
            writeOptions.close();
            cfOptions.close();
            dbOptions.close();
            log.info("Metadata store at {} closed", directory.toAbsolutePath());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Wraps a {@link RocksDBException} so callers are not forced to handle a checked JNI type. */
    public static class MetadataStoreException extends RuntimeException {
        public MetadataStoreException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
