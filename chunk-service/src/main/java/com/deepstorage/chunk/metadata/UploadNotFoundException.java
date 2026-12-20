package com.deepstorage.chunk.metadata;

/**
 * No multipart upload by this id: never created, already completed or aborted, expired, or
 * created for a different key.
 */
public class UploadNotFoundException extends RuntimeException {

    private final String uploadId;

    public UploadNotFoundException(String uploadId) {
        super("No multipart upload " + uploadId + " is in progress for this key");
        this.uploadId = uploadId;
    }

    public String uploadId() {
        return uploadId;
    }
}
