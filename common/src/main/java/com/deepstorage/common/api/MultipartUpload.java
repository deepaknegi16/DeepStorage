package com.deepstorage.common.api;

import java.time.Instant;

/**
 * A multipart upload in progress: the object it will become, and when it was last added to.
 *
 * @param uploadId    32 lowercase hex characters, unguessable; names the upload in every later
 *                    request, together with its key
 * @param contentType the content type the completed object will carry
 * @param updatedAt   when the upload was created or last had a part stored. An upload idle for
 *                    longer than the configured expiry is aborted and its parts reclaimed
 */
public record MultipartUpload(
        String uploadId,
        String key,
        String contentType,
        Instant createdAt,
        Instant updatedAt) {

    /** The same upload, with {@code updatedAt} moved to {@code at} if that is later. */
    public MultipartUpload touchedAt(Instant at) {
        return at.isAfter(updatedAt) ? new MultipartUpload(uploadId, key, contentType, createdAt, at) : this;
    }
}
