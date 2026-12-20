package com.deepstorage.data.s3;

import java.io.IOException;

/**
 * An {@link S3Exception} raised while a request body is being streamed to storage. It travels as an
 * {@code IOException} because that is all a body writer may throw; the gateway finds it in the
 * cause chain and answers with the S3 error it carries. Throwing it before the body ends is what
 * stops the upload: the storage hop is aborted mid-body and nothing is committed.
 */
final class S3StreamException extends IOException {

    private final S3Exception error;

    S3StreamException(S3Exception error) {
        super(error.getMessage());
        this.error = error;
    }

    S3Exception error() {
        return error;
    }
}
