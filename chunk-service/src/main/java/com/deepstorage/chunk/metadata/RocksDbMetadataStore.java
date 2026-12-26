package com.deepstorage.chunk.metadata;

import com.deepstorage.common.api.MultipartUpload;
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
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Persistent {@link MetadataStore} backed by an embedded RocksDB instance.
 *
 * <p>Two column families, mirroring the two keyspaces the interface describes:
 * <ul>
 *   <li>{@code objects}: UTF-8 key &rarr; {@link MetadataCodec} object record</li>
 *   <li>{@code chunk_refs}: raw 32-byte chunk hash &rarr; big-endian {@code i64} count of
 *       <em>committed</em> occurrences, across objects and stored parts alike</li>
 *   <li>{@code uploads}: raw 16-byte upload id &rarr; {@link MetadataCodec} upload record</li>
 *   <li>{@code parts}: raw 16-byte upload id + big-endian {@code i32} part number &rarr;
 *       {@link MetadataCodec} part record. Fixed-width keys, so an upload's parts are one
 *       contiguous, number-ordered range</li>
 * </ul>
 *
 * <p>Column families are created when missing, so a store from before multipart uploads opens
 * unchanged and simply gains the two empty ones.
 *
 * <h2>Pins are not persisted</h2>
 * The in-flight half of each count &mdash; pins from uploads not yet committed and downloads
 * still streaming &mdash; lives in a {@link PinTable} in memory. A chunk is orphaned only when
 * its committed count <em>and</em> its pins are both zero, and both are consulted under the same
 * lock, so a pin is visible to every other operation the moment it is taken even though it never
 * reaches disk. Consequences:
 * <ul>
 *   <li>{@link #retain}, {@link #getAndRetain} and {@link #release} perform no writes, so ingest
 *       costs <strong>one fsync per object</strong> (the commit) rather than one per chunk, and a
 *       download costs none.</li>
 *   <li>{@link #commit} turns the upload's pins into committed references inside the same
 *       {@code WriteBatch} that installs the object.</li>
 *   <li>A restart starts with no pins, which is correct: no request survives it. A crash
 *       mid-upload therefore leaves no counts behind, only blob files an orphan sweep can find.</li>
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
    private static final byte[] CF_UPLOADS = "uploads".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CF_PARTS = "parts".getBytes(StandardCharsets.UTF_8);

    /** An upload id is 128 random bits, as 32 lowercase hex characters. */
    private static final int UPLOAD_ID_HEX_LENGTH = 32;

    /** SHA-256 in hex. */
    private static final int HASH_HEX_LENGTH = 64;

    static {
        RocksDB.loadLibrary();
    }

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final PinTable pins = new PinTable();

    private final RocksDB db;
    private final ColumnFamilyHandle defaultCf;
    private final ColumnFamilyHandle objectsCf;
    private final ColumnFamilyHandle chunkRefsCf;
    private final ColumnFamilyHandle uploadsCf;
    private final ColumnFamilyHandle partsCf;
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
                new ColumnFamilyDescriptor(CF_CHUNK_REFS, cfOptions),
                new ColumnFamilyDescriptor(CF_UPLOADS, cfOptions),
                new ColumnFamilyDescriptor(CF_PARTS, cfOptions));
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
        this.uploadsCf = handles.get(3);
        this.partsCf = handles.get(4);
        this.writeOptions = new WriteOptions().setSync(syncWrites);

        log.info("Metadata store opened at {} ({} objects, {} tracked chunks, {} uploads in progress, sync-writes={})",
                directory.toAbsolutePath(), countEntries(objectsCf), countEntries(chunkRefsCf),
                countEntries(uploadsCf), syncWrites);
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
            pins.pinAll(found.get().chunkHashes());
            return found;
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
        byte[] prefixBytes = MetadataCodec.encodeKey(prefix);
        byte[] afterBytes = startAfter == null || startAfter.isEmpty() ? null : MetadataCodec.encodeKey(startAfter);
        boolean after = afterBytes != null && Arrays.compareUnsigned(afterBytes, prefixBytes) >= 0;
        lock.readLock().lock();
        // An upper bound lets RocksDB stop the scan itself instead of us reading past the range.
        try (Slice upperBound = successorSlice(prefixBytes);
             ReadOptions options = upperBound == null ? new ReadOptions()
                     : new ReadOptions().setIterateUpperBound(upperBound);
             RocksIterator it = db.newIterator(objectsCf, options)) {

            List<ObjectSummary> page = new ArrayList<>();
            List<String> prefixes = new ArrayList<>();
            String last = null;
            boolean truncated = false;
            it.seek(after ? afterBytes : prefixBytes);
            if (after && it.isValid() && Arrays.equals(it.key(), afterBytes)) {
                it.next();   // strictly after
            }
            while (it.isValid()) {
                byte[] keyBytes = it.key();
                if (!startsWith(keyBytes, prefixBytes)) {
                    break;   // ordered scan: the first miss means no later key can match
                }
                String key = MetadataCodec.decodeKey(keyBytes);
                String folder = grouping ? InMemoryMetadataStore.commonPrefix(key, prefix, delimiter) : null;
                if (folder != null && after && startAfter.startsWith(folder)) {
                    seekPast(it, folder);   // a folder an earlier page already returned
                    continue;
                }
                if (page.size() + prefixes.size() == limit) {
                    truncated = true;
                    break;
                }
                if (folder != null) {
                    prefixes.add(folder);
                    last = folder;
                    seekPast(it, folder);
                } else {
                    page.add(MetadataCodec.decodeObject(it.value()).toSummary());
                    last = key;
                    it.next();
                }
            }
            it.status();
            return new ListPage(page, truncated, prefixes, truncated ? last : null);
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Listing keys under '" + prefix + "' failed", e);
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Moves {@code it} to the first key that does not start with {@code folder}: one seek. */
    private static void seekPast(RocksIterator it, String folder) {
        byte[] bytes = MetadataCodec.encodeKey(folder);
        try (Slice successor = successorSlice(bytes)) {
            if (successor == null) {
                it.seekToLast();   // all 0xFF: nothing sorts after the folder's keys
                it.next();
            } else {
                it.seek(successor.data());
            }
        }
    }

    @Override
    public boolean isCommitted(String hash) {
        lock.readLock().lock();
        try {
            return readCount(hash) > 0;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Raw-byte hash keys sort exactly as their lowercase hex does, so seeking to the decoded
     * {@code afterHash} gives the same order the in-memory store's string keys do.
     */
    @Override
    public List<String> committedChunksAfter(String afterHash, int limit) {
        java.util.HexFormat hex = java.util.HexFormat.of();
        return page(chunkRefsCf, afterHash == null ? null : hashKey(afterHash), limit,
                (key, value) -> hex.formatHex(key));
    }

    @Override
    public List<ObjectMetadata> objectsAfter(String afterKey, int limit) {
        return page(objectsCf, afterKey == null ? null : MetadataCodec.encodeKey(afterKey), limit,
                (key, value) -> MetadataCodec.decodeObject(value));
    }

    /** Up to {@code limit} entries strictly after {@code after}, under the read lock. */
    private <T> List<T> page(ColumnFamilyHandle cf, byte[] after, int limit,
                             java.util.function.BiFunction<byte[], byte[], T> decode) {
        List<T> page = new ArrayList<>();
        if (limit <= 0) {
            return page;
        }
        lock.readLock().lock();
        try (RocksIterator it = db.newIterator(cf)) {
            if (after == null) {
                it.seekToFirst();
            } else {
                it.seek(after);
                if (it.isValid() && Arrays.equals(it.key(), after)) {
                    it.next();   // strictly after
                }
            }
            for (; it.isValid() && page.size() < limit; it.next()) {
                page.add(decode.apply(it.key(), it.value()));
            }
            it.status();
            return page;
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Paging metadata failed", e);
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public boolean isReferenced(String hash) {
        lock.readLock().lock();
        try {
            return pins.count(hash) > 0 || readCount(hash) > 0;   // pins first: no I/O
        } finally {
            lock.readLock().unlock();
        }
    }

    // --- mutations ----------------------------------------------------------------------------

    @Override
    public void retain(String hash) {
        hashKey(hash);   // fail on a malformed hash now, not at commit after the blob is written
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
            List<String> unpinned = pins.unpinAll(hashes);
            boolean done = false;
            try {
                List<String> orphaned = unpinned.stream().filter(hash -> readCount(hash) == 0).toList();
                done = true;
                return orphaned;
            } finally {
                if (!done) {
                    pins.pinAll(hashes);   // a failed read must not drop pins without reporting orphans
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public List<String> commit(ObjectMetadata metadata, Consumer<Optional<ObjectMetadata>> check) {
        List<String> incoming = metadata.chunkHashes();
        lock.writeLock().lock();
        try {
            // The upload's pins become the new object's committed references. Dropped from the
            // table up front (which also checks they are all held) and restored if the write
            // fails; nobody can observe the gap, because the lock is held throughout.
            pins.unpinAll(incoming);
            boolean written = false;
            try (WriteBatch batch = new WriteBatch()) {
                Optional<ObjectMetadata> previous = readObject(metadata.key());
                check.accept(previous);   // if it throws, nothing is written and the pins go back
                List<String> outgoing = previous.map(ObjectMetadata::chunkHashes).orElseGet(List::of);
                Map<String, Long> counts = currentCounts(incoming, outgoing);

                batch.put(objectsCf, MetadataCodec.encodeKey(metadata.key()), MetadataCodec.encodeObject(metadata));
                // Increment before releasing the old version, so chunks the two versions share
                // go 1 -> 2 -> 1 and are never reported as orphans.
                for (String hash : incoming) {
                    long next = counts.merge(hash, 1L, Long::sum);
                    batch.put(chunkRefsCf, hashKey(hash), MetadataCodec.encodeRefCount(next));
                }
                List<String> orphaned = releaseInto(batch, counts, outgoing);
                write(batch);
                written = true;
                return orphaned;
            } catch (RocksDBException e) {
                throw new MetadataStoreException("Committing " + metadata.key() + " failed", e);
            } finally {
                if (!written) {
                    pins.pinAll(incoming);   // the caller still holds them and will unwind
                }
            }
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
            List<String> orphaned = releaseInto(batch, currentCounts(removed.chunkHashes()), removed.chunkHashes());
            write(batch);
            return Optional.of(new DeleteResult(removed, orphaned));
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Deleting " + key + " failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Stages one committed-reference decrement per occurrence into {@code batch} and returns the
     * hashes orphaned by it: those whose committed count reached zero and that no pin holds.
     *
     * <p>{@code counts} is the caller's running view of committed counts, updated in place, so
     * a hash appearing several times decrements several times even though the batch is not
     * readable mid-flight, and so a commit's increments are seen by its own decrements.
     */
    private List<String> releaseInto(WriteBatch batch, Map<String, Long> counts, List<String> hashes) {
        List<String> orphaned = new ArrayList<>();
        try {
            for (String hash : hashes) {
                long current = counts.getOrDefault(hash, 0L);
                if (current <= 0) {
                    // Only reachable if an object's chunk list and the counts disagree, which
                    // would mean the store itself is corrupt.
                    throw new IllegalStateException(
                            "committed chunk " + hash + " has no reference count; the store is inconsistent");
                }
                long next = current - 1;
                counts.put(hash, next);
                if (next == 0) {
                    batch.delete(chunkRefsCf, hashKey(hash));   // no zero-valued entries
                    if (pins.count(hash) == 0) {
                        orphaned.add(hash);
                    }
                } else {
                    batch.put(chunkRefsCf, hashKey(hash), MetadataCodec.encodeRefCount(next));
                }
            }
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Staging chunk reference updates failed", e);
        }
        return orphaned;
    }

    // --- multipart uploads --------------------------------------------------------------------

    @Override
    public void createUpload(MultipartUpload upload) {
        byte[] key = uploadKey(upload.uploadId());
        lock.writeLock().lock();
        try {
            if (db.get(uploadsCf, key) != null) {
                throw new IllegalStateException("upload " + upload.uploadId() + " already exists");
            }
            db.put(uploadsCf, writeOptions, key, MetadataCodec.encodeUpload(upload));
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Creating upload " + upload.uploadId() + " failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public Optional<MultipartUpload> getUpload(String uploadId) {
        lock.readLock().lock();
        try {
            return readUpload(uploadId);
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<MultipartUpload> uploadsAfter(String afterUploadId, int limit) {
        java.util.HexFormat hex = java.util.HexFormat.of();
        return page(uploadsCf, afterUploadId == null ? null : uploadKey(afterUploadId), limit,
                (key, value) -> MetadataCodec.decodeUpload(hex.formatHex(key), value));
    }

    @Override
    public Optional<List<PartMetadata>> parts(String uploadId) {
        lock.readLock().lock();
        try {
            if (readUpload(uploadId).isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(readParts(uploadId));
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<String> commitPart(PartMetadata part) {
        List<String> incoming = part.chunkHashes();
        lock.writeLock().lock();
        try {
            MultipartUpload upload = readUpload(part.uploadId())
                    .orElseThrow(() -> new UploadNotFoundException(part.uploadId()));   // before the pins
            pins.unpinAll(incoming);
            boolean written = false;
            try (WriteBatch batch = new WriteBatch()) {
                byte[] partKey = partKey(part.uploadId(), part.partNumber());
                byte[] previous = db.get(partsCf, partKey);
                List<String> outgoing = previous == null ? List.of()
                        : MetadataCodec.decodePart(part.uploadId(), part.partNumber(), previous).chunkHashes();
                Map<String, Long> counts = currentCounts(incoming, outgoing);

                batch.put(partsCf, partKey, MetadataCodec.encodePart(part));
                batch.put(uploadsCf, uploadKey(upload.uploadId()),
                        MetadataCodec.encodeUpload(upload.touchedAt(part.createdAt())));
                for (String hash : incoming) {
                    long next = counts.merge(hash, 1L, Long::sum);
                    batch.put(chunkRefsCf, hashKey(hash), MetadataCodec.encodeRefCount(next));
                }
                List<String> orphaned = releaseInto(batch, counts, outgoing);
                write(batch);
                written = true;
                return orphaned;
            } catch (RocksDBException e) {
                throw new MetadataStoreException("Committing part " + part.partNumber() + " of upload "
                        + part.uploadId() + " failed", e);
            } finally {
                if (!written) {
                    pins.pinAll(incoming);   // the caller still holds them and will unwind
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public CompleteResult completeUpload(String uploadId, Function<List<PartMetadata>, ObjectMetadata> assemble) {
        lock.writeLock().lock();
        try (WriteBatch batch = new WriteBatch()) {
            MultipartUpload upload = readUpload(uploadId).orElseThrow(() -> new UploadNotFoundException(uploadId));
            List<PartMetadata> stored = readParts(uploadId);
            ObjectMetadata object = assemble.apply(stored);
            if (!object.key().equals(upload.key())) {
                throw new IllegalStateException("upload " + uploadId + " is for " + upload.key()
                        + ", not " + object.key());
            }
            PartMetadata.requireDrawnFrom(object.chunkHashes(), stored);

            List<String> partChunks = stored.stream().flatMap(p -> p.chunkHashes().stream()).toList();
            List<String> outgoing = readObject(object.key()).map(ObjectMetadata::chunkHashes).orElseGet(List::of);
            Map<String, Long> counts = currentCounts(object.chunkHashes(), partChunks, outgoing);

            batch.put(objectsCf, MetadataCodec.encodeKey(object.key()), MetadataCodec.encodeObject(object));
            // The object's references first, so chunks it takes from the parts go n -> n+1 -> n
            // and are never reported as orphans.
            for (String hash : object.chunkHashes()) {
                long next = counts.merge(hash, 1L, Long::sum);
                batch.put(chunkRefsCf, hashKey(hash), MetadataCodec.encodeRefCount(next));
            }
            List<String> orphaned = new ArrayList<>(releaseInto(batch, counts, partChunks));
            orphaned.addAll(releaseInto(batch, counts, outgoing));
            deleteUploadInto(batch, uploadId, stored);
            write(batch);
            return new CompleteResult(object, orphaned);
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Completing upload " + uploadId + " failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public Optional<List<String>> abortUpload(String uploadId, Predicate<MultipartUpload> onlyIf) {
        lock.writeLock().lock();
        try (WriteBatch batch = new WriteBatch()) {
            Optional<MultipartUpload> upload = readUpload(uploadId);
            if (upload.isEmpty() || !onlyIf.test(upload.get())) {
                return Optional.empty();
            }
            List<PartMetadata> stored = readParts(uploadId);
            List<String> partChunks = stored.stream().flatMap(p -> p.chunkHashes().stream()).toList();
            List<String> orphaned = releaseInto(batch, currentCounts(partChunks), partChunks);
            deleteUploadInto(batch, uploadId, stored);
            write(batch);
            return Optional.of(orphaned);
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Aborting upload " + uploadId + " failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void deleteUploadInto(WriteBatch batch, String uploadId, List<PartMetadata> stored)
            throws RocksDBException {
        batch.delete(uploadsCf, uploadKey(uploadId));
        for (PartMetadata part : stored) {
            batch.delete(partsCf, partKey(uploadId, part.partNumber()));
        }
    }

    // --- storage primitives -------------------------------------------------------------------

    private Optional<MultipartUpload> readUpload(String uploadId) {
        if (!isUploadId(uploadId)) {
            return Optional.empty();   // could never have been created
        }
        try {
            byte[] value = db.get(uploadsCf, uploadKey(uploadId));
            return value == null ? Optional.empty() : Optional.of(MetadataCodec.decodeUpload(uploadId, value));
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Reading upload " + uploadId + " failed", e);
        }
    }

    /** The upload's parts in part-number order: its keys are one contiguous range. */
    private List<PartMetadata> readParts(String uploadId) {
        byte[] prefix = uploadKey(uploadId);
        List<PartMetadata> parts = new ArrayList<>();
        try (Slice upperBound = successorSlice(prefix);
             ReadOptions options = upperBound == null ? new ReadOptions()   // an all-0xFF id
                     : new ReadOptions().setIterateUpperBound(upperBound);
             RocksIterator it = db.newIterator(partsCf, options)) {
            for (it.seek(prefix); it.isValid() && startsWith(it.key(), prefix); it.next()) {
                byte[] key = it.key();
                int partNumber = java.nio.ByteBuffer.wrap(key, prefix.length, Integer.BYTES).getInt();
                parts.add(MetadataCodec.decodePart(uploadId, partNumber, it.value()));
            }
            it.status();
            return parts;
        } catch (RocksDBException e) {
            throw new MetadataStoreException("Reading the parts of upload " + uploadId + " failed", e);
        }
    }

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

    /** Snapshots the committed counts for the distinct hashes given, for in-memory arithmetic. */
    @SafeVarargs
    private Map<String, Long> currentCounts(List<String>... hashLists) {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (List<String> hashes : hashLists) {
            for (String hash : hashes) {
                counts.computeIfAbsent(hash, this::readCount);
            }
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

    private static boolean isUploadId(String uploadId) {
        return uploadId != null && uploadId.length() == UPLOAD_ID_HEX_LENGTH
                && uploadId.chars().allMatch(c -> (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'));
    }

    private static byte[] uploadKey(String uploadId) {
        if (!isUploadId(uploadId)) {
            throw new IllegalArgumentException(
                    "An upload id must be " + UPLOAD_ID_HEX_LENGTH + " lowercase hex characters, got: " + uploadId);
        }
        return java.util.HexFormat.of().parseHex(uploadId);
    }

    /** Big-endian part number after the id, so bytewise order is numeric order for 1..10,000. */
    private static byte[] partKey(String uploadId, int partNumber) {
        return java.nio.ByteBuffer.allocate(UPLOAD_ID_HEX_LENGTH / 2 + Integer.BYTES)
                .put(uploadKey(uploadId)).putInt(partNumber).array();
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

    /** Committed references plus pins, 0 if absent. */
    public int refCount(String hash) {
        lock.readLock().lock();
        try {
            return (int) Math.min(Integer.MAX_VALUE, readCount(hash) + pins.count(hash));
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Committed references plus pins for every tracked hash. Should never contain a zero. */
    public Map<String, Integer> refCounts() {
        lock.readLock().lock();
        try (RocksIterator it = db.newIterator(chunkRefsCf)) {
            Map<String, Integer> counts = new LinkedHashMap<>();
            java.util.HexFormat hex = java.util.HexFormat.of();
            for (it.seekToFirst(); it.isValid(); it.next()) {
                counts.put(hex.formatHex(it.key()), (int) MetadataCodec.decodeRefCount(it.value()));
            }
            pins.snapshot().forEach((hash, pinned) -> counts.merge(hash, pinned, Integer::sum));
            return Map.copyOf(counts);
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Committed references alone, excluding pins: what a restart would recover. */
    public int committedRefCount(String hash) {
        lock.readLock().lock();
        try {
            return (int) Math.min(Integer.MAX_VALUE, readCount(hash));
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

    /** Visible for tests: advances once per key written, so it shows whether a call wrote. */
    long latestSequenceNumber() {
        return db.getLatestSequenceNumber();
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
            uploadsCf.close();
            partsCf.close();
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
