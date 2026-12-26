package com.deepstorage.chunk.service;

import com.deepstorage.chunk.config.MultipartProperties;
import com.deepstorage.chunk.metadata.MetadataStore;
import com.deepstorage.chunk.metadata.PartMetadata;
import com.deepstorage.chunk.metadata.UploadNotFoundException;
import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.ListPartsResponse;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.UploadedPart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Multipart uploads: an object sent as numbered parts, each its own request, then assembled.
 *
 * <h2>Why</h2>
 * A single {@code PUT} that fails at 90% of 50 GiB has to start again from zero. Here each part
 * is durable the moment its response is sent, so a client on a flaky link retries only the part
 * that failed, can upload parts in parallel, and can resume after its own restart by asking
 * which parts the store already has.
 *
 * <h2>How it fits the reference counts</h2>
 * A part goes through exactly the write path a whole object does
 * ({@link ObjectStorageService#storeThenCommit}): its chunks are pinned, written, and on success
 * become committed references, held by the part rather than an object. Completion moves them to
 * the object in one atomic metadata write, so at no point is a chunk the object needs counted at
 * zero. A part's chunks are chunked on their own, so chunk boundaries fall at part boundaries,
 * which reads never notice: they locate offsets by blob length.
 *
 * <h2>The ETag</h2>
 * The object's ETag is the SHA-256 over its parts' raw SHA-256 digests, rendered with a
 * {@code -<parts>} suffix. A digest of the object's own bytes would need every byte read back at
 * completion, which for the objects this exists for means minutes inside one request. The same
 * scheme over the parts' MD5s is recorded too: it is the ETag S3 defines for a multipart object.
 *
 * <h2>Abandoned uploads</h2>
 * Parts hold committed references, so the orphan sweep will never reclaim them. An upload with
 * no part stored for {@code deepstorage.multipart.expire-after} is aborted by
 * {@link #expireIdleUploads()} instead.
 */
@Service
public class MultipartUploadService {

    private static final Logger log = LoggerFactory.getLogger(MultipartUploadService.class);

    /** Part numbers run from 1 to this, as in S3. */
    public static final int MAX_PART_NUMBER = 10_000;

    private static final int REAP_PAGE = 500;

    private final ObjectStorageService storage;
    private final MetadataStore metadata;
    private final Clock clock;
    private final Duration expireAfter;
    private final SecureRandom random = new SecureRandom();

    public MultipartUploadService(ObjectStorageService storage, MetadataStore metadata, Clock clock,
                                  MultipartProperties properties) {
        this.storage = storage;
        this.metadata = metadata;
        this.clock = clock;
        this.expireAfter = properties.expireAfter();
    }

    public MultipartUpload initiate(String key, String contentType) {
        Instant now = Instant.now(clock);
        byte[] id = new byte[16];
        random.nextBytes(id);
        MultipartUpload upload = new MultipartUpload(HexFormat.of().formatHex(id), key,
                contentType == null || contentType.isBlank() ? ObjectStorageService.DEFAULT_CONTENT_TYPE : contentType,
                now, now);
        metadata.createUpload(upload);
        log.debug("Started multipart upload {} for {}", upload.uploadId(), key);
        return upload;
    }

    /**
     * Stores {@code in} as part {@code partNumber}, replacing any part already stored under that
     * number. A retry of a part that did arrive is therefore harmless.
     *
     * @throws UploadNotFoundException if there is no such upload for {@code key}, checked before
     *                                 the body is read and again when the part is committed
     */
    public UploadedPart uploadPart(String key, String uploadId, int partNumber, InputStream in) throws IOException {
        return uploadPart(key, uploadId, partNumber, in, null, null);
    }

    /**
     * As {@link #uploadPart(String, String, int, InputStream)}, refusing the part unless its bytes
     * have the digests the client declared. A refused part leaves any earlier one in place.
     *
     * @param expectedSha256 hex, or null for no check
     * @param expectedMd5    hex, or null for no check
     * @throws DigestMismatchException if either digest differs
     */
    public UploadedPart uploadPart(String key, String uploadId, int partNumber, InputStream in,
                                   String expectedSha256, String expectedMd5) throws IOException {
        if (partNumber < 1 || partNumber > MAX_PART_NUMBER) {
            throw new IllegalArgumentException(
                    "partNumber must be between 1 and " + MAX_PART_NUMBER + ", was " + partNumber);
        }
        requireUpload(key, uploadId);
        return storage.storeThenCommit(key + " part " + partNumber + " of " + uploadId, in,
                (size, sha256, md5, chunkHashes) -> {
                    DigestMismatchException.check(expectedSha256, sha256, expectedMd5, md5);
                    PartMetadata part = new PartMetadata(uploadId, partNumber, size, sha256,
                            Instant.now(clock), chunkHashes, md5);
                    return new ObjectStorageService.Committed<>(part.toUploadedPart(), metadata.commitPart(part));
                });
    }

    public ListPartsResponse listParts(String key, String uploadId) {
        requireUpload(key, uploadId);
        List<UploadedPart> parts = metadata.parts(uploadId)
                .orElseThrow(() -> new UploadNotFoundException(uploadId))
                .stream().map(PartMetadata::toUploadedPart).toList();
        return new ListPartsResponse(uploadId, key, parts);
    }

    /**
     * Assembles the listed parts, in order, into the object at {@code key}, replacing any object
     * there. Stored parts the request leaves out are discarded with the upload.
     *
     * @throws InvalidPartException if the list is empty, not strictly ascending, or names a part
     *                              that is not stored with that ETag; the upload is unchanged
     */
    public ObjectMetadata complete(String key, String uploadId, CompleteMultipartUploadRequest request) {
        MultipartUpload upload = requireUpload(key, uploadId);
        List<CompleteMultipartUploadRequest.Part> wanted = request.parts();
        if (wanted.isEmpty()) {
            throw new InvalidPartException(0, "a completion must list at least one part");
        }
        Instant now = Instant.now(clock);
        MetadataStore.CompleteResult result = metadata.completeUpload(uploadId,
                stored -> assemble(upload, wanted, stored, now));
        storage.unlinkOrphans(result.orphans());
        ObjectMetadata object = result.object();
        log.debug("Completed multipart upload {} as {} ({} bytes, {} parts, {} blobs reclaimed)",
                uploadId, key, object.size(), object.parts(), result.orphans().size());
        return object;
    }

    /** Runs under the metadata store's lock: pure computation only. */
    private static ObjectMetadata assemble(MultipartUpload upload, List<CompleteMultipartUploadRequest.Part> wanted,
                                           List<PartMetadata> stored, Instant now) {
        Map<Integer, PartMetadata> byNumber = new HashMap<>();
        for (PartMetadata part : stored) {
            byNumber.put(part.partNumber(), part);
        }
        MessageDigest composite = newDigest("SHA-256");
        MessageDigest compositeMd5 = newDigest("MD5");
        boolean everyPartHasMd5 = true;
        HexFormat hex = HexFormat.of();
        List<String> chunkHashes = new ArrayList<>();
        long size = 0;
        int previous = 0;
        for (CompleteMultipartUploadRequest.Part ref : wanted) {
            int number = ref.partNumber();
            if (number <= previous) {
                throw new InvalidPartException(number, "parts must be listed in strictly ascending order; "
                        + number + " follows " + previous);
            }
            previous = number;
            PartMetadata part = byNumber.get(number);
            if (part == null) {
                throw new InvalidPartException(number, "part " + number + " has not been uploaded");
            }
            String given = ref.bareEtag();
            if (!given.equals(part.etag()) && !given.equals(part.md5())) {
                throw new InvalidPartException(number, "part " + number + " is stored with ETag \"sha256:"
                        + part.etag() + "\", not " + ref.etag() + "; it may have been uploaded again since");
            }
            composite.update(hex.parseHex(part.etag()));
            if (part.md5() == null) {
                everyPartHasMd5 = false;   // stored before MD5s were: the object gets none either
            } else {
                compositeMd5.update(hex.parseHex(part.md5()));
            }
            chunkHashes.addAll(part.chunkHashes());
            size += part.size();
        }
        return new ObjectMetadata(upload.key(), size, hex.formatHex(composite.digest()), upload.contentType(),
                now, chunkHashes, wanted.size(),
                everyPartHasMd5 ? hex.formatHex(compositeMd5.digest()) : null);
    }

    /** Discards the upload and every part stored for it. */
    public void abort(String key, String uploadId) {
        requireUpload(key, uploadId);
        List<String> orphans = metadata.abortUpload(uploadId, upload -> true)
                .orElseThrow(() -> new UploadNotFoundException(uploadId));
        storage.unlinkOrphans(orphans);
        log.debug("Aborted multipart upload {} for {} ({} blobs reclaimed)", uploadId, key, orphans.size());
    }

    /**
     * Aborts every upload idle for longer than {@code expire-after}.
     *
     * <p>Each decision is re-made under the metadata store's lock, so an upload that stores a part
     * between being listed here and being aborted survives.
     *
     * @return how many uploads were aborted
     */
    @Scheduled(initialDelayString = "${deepstorage.multipart.reap-initial-delay:10m}",
               fixedDelayString = "${deepstorage.multipart.reap-interval:1h}")
    public int expireIdleUploads() {
        Instant cutoff = Instant.now(clock).minus(expireAfter);
        int expired = 0;
        String after = null;
        while (true) {
            List<MultipartUpload> page = metadata.uploadsAfter(after, REAP_PAGE);
            for (MultipartUpload upload : page) {
                if (!upload.updatedAt().isBefore(cutoff)) {
                    continue;
                }
                try {
                    Optional<List<String>> orphans = metadata.abortUpload(upload.uploadId(),
                            current -> current.updatedAt().isBefore(cutoff));
                    if (orphans.isPresent()) {
                        storage.unlinkOrphans(orphans.get());
                        expired++;
                        log.info("Expired multipart upload {} for {}: idle since {}",
                                upload.uploadId(), upload.key(), upload.updatedAt());
                    }
                } catch (RuntimeException e) {
                    log.error("Failed to expire multipart upload {}", upload.uploadId(), e);
                }
            }
            if (page.size() < REAP_PAGE) {
                return expired;
            }
            after = page.getLast().uploadId();
        }
    }

    /** The upload, if it exists and is for {@code key}; an upload for another key is not found. */
    private MultipartUpload requireUpload(String key, String uploadId) {
        return metadata.getUpload(uploadId)
                .filter(upload -> upload.key().equals(key))
                .orElseThrow(() -> new UploadNotFoundException(uploadId));
    }

    private static MessageDigest newDigest(String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(algorithm + " is required by every Java platform", e);
        }
    }
}
