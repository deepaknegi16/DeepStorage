package com.deepstorage.chunk.web;

import com.deepstorage.chunk.metadata.UploadNotFoundException;
import com.deepstorage.chunk.service.DigestMismatchException;
import com.deepstorage.chunk.service.InvalidPartException;
import com.deepstorage.chunk.service.PreconditionFailedException;
import com.deepstorage.common.api.ObjectKeys.InvalidObjectKeyException;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.io.IOException;

/** Maps storage failures onto RFC 9457 problem responses. */
@RestControllerAdvice
class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(ObjectNotFoundException.class)
    ProblemDetail handleNotFound(ObjectNotFoundException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
        problem.setTitle("Object not found");
        problem.setProperty("key", e.key());
        return problem;
    }

    @ExceptionHandler(UploadNotFoundException.class)
    ProblemDetail handleUploadNotFound(UploadNotFoundException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
        problem.setTitle("Upload not found");
        problem.setProperty("uploadId", e.uploadId());
        return problem;
    }

    /** Carries which digest failed, so the S3 gateway can answer BadDigest or XAmzContentSHA256Mismatch. */
    @ExceptionHandler(DigestMismatchException.class)
    ProblemDetail handleDigestMismatch(DigestMismatchException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
        problem.setTitle("Digest mismatch");
        problem.setProperty("algorithm", e.algorithm());
        return problem;
    }

    /** A 404 when the condition needed an object and there is none, as S3 answers it. */
    @ExceptionHandler(PreconditionFailedException.class)
    ProblemDetail handlePreconditionFailed(PreconditionFailedException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                e.objectExists() ? HttpStatus.PRECONDITION_FAILED : HttpStatus.NOT_FOUND, e.getMessage());
        problem.setTitle(e.objectExists() ? "Precondition failed" : "Object not found");
        return problem;
    }

    @ExceptionHandler(InvalidPartException.class)
    ProblemDetail handleInvalidPart(InvalidPartException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
        problem.setTitle("Invalid part");
        if (e.partNumber() > 0) {
            problem.setProperty("partNumber", e.partNumber());
        }
        return problem;
    }

    @ExceptionHandler({InvalidObjectKeyException.class, IllegalArgumentException.class})
    ProblemDetail handleBadRequest(RuntimeException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
        problem.setTitle("Invalid request");
        return problem;
    }

    /**
     * A storage-side I/O failure. Also catches a client that disconnects mid-upload, which is
     * routine rather than exceptional, so it is logged without a stack trace at warn level.
     *
     * <p>If the response is already committed &mdash; a download that failed mid-stream, such as
     * on a corrupt chunk &mdash; no status or body can be sent any more. Rethrowing lets the
     * container abort the connection, so the client sees a body shorter than its declared
     * {@code Content-Length} and fails the download; writing a problem body there would only
     * fail again, with a converter error that buries the real cause.
     */
    @ExceptionHandler(IOException.class)
    ProblemDetail handleIoFailure(IOException e, HttpServletResponse response) throws IOException {
        if (response.isCommitted()) {
            log.warn("I/O failure after the response was committed; aborting it: {}", e.toString());
            throw e;
        }
        log.warn("I/O failure while serving a storage request: {}", e.toString());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR, "Storage I/O failure");
        problem.setTitle("Storage failure");
        return problem;
    }
}
