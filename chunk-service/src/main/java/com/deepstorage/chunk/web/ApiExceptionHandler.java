package com.deepstorage.chunk.web;

import com.deepstorage.common.api.ObjectKeys.InvalidObjectKeyException;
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

    @ExceptionHandler({InvalidObjectKeyException.class, IllegalArgumentException.class})
    ProblemDetail handleBadRequest(RuntimeException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
        problem.setTitle("Invalid request");
        return problem;
    }

    /**
     * A storage-side I/O failure. Also catches a client that disconnects mid-upload, which is
     * routine rather than exceptional, so it is logged without a stack trace at warn level.
     */
    @ExceptionHandler(IOException.class)
    ProblemDetail handleIoFailure(IOException e) {
        log.warn("I/O failure while serving a storage request: {}", e.toString());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR, "Storage I/O failure");
        problem.setTitle("Storage failure");
        return problem;
    }
}
