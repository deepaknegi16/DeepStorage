package com.deepstorage.data.web;

import com.deepstorage.common.api.ObjectKeys.InvalidObjectKeyException;
import com.deepstorage.data.client.UpstreamProblemException;
import com.deepstorage.data.web.ObjectController.UnsupportedUploadEncodingException;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.client.ResourceAccessException;

import java.io.IOException;

@RestControllerAdvice
class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    /**
     * Forwards a storage error to the caller unchanged, so a 404 for a missing object reads the
     * same at the edge as it does inside.
     */
    @ExceptionHandler(UpstreamProblemException.class)
    ResponseEntity<byte[]> handleUpstreamProblem(UpstreamProblemException e) {
        return ResponseEntity.status(e.status())
                .contentType(e.contentType() == null ? MediaType.APPLICATION_PROBLEM_JSON : e.contentType())
                .body(e.body());
    }

    @ExceptionHandler(InvalidObjectKeyException.class)
    ProblemDetail handleInvalidKey(InvalidObjectKeyException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
        problem.setTitle("Invalid object key");
        return problem;
    }

    @ExceptionHandler(UnsupportedUploadEncodingException.class)
    ProblemDetail handleUnsupportedEncoding(UnsupportedUploadEncodingException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.UNSUPPORTED_MEDIA_TYPE, e.getMessage());
        problem.setTitle("Unsupported upload encoding");
        return problem;
    }

    /**
     * chunk-service unreachable, or the connection died mid-transfer.
     *
     * <p>Once the response is committed, the failure is a download that storage aborted partway,
     * most often deliberately, on a corrupt chunk. Storage is reachable, so saying otherwise
     * would mislead whoever reads the log. No status can be sent any more, so the exception is
     * rethrown and the container aborts this connection too, which passes the truncation on to
     * the client instead of ending the body cleanly.
     */
    @ExceptionHandler(ResourceAccessException.class)
    ProblemDetail handleStorageUnreachable(ResourceAccessException e, HttpServletResponse response) {
        if (response.isCommitted()) {
            log.warn("Storage aborted a response mid-transfer; aborting it here too: {}", e.toString());
            throw e;
        }
        log.error("chunk-service is unreachable: {}", e.toString());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.BAD_GATEWAY, "Storage is unavailable");
        problem.setTitle("Storage unavailable");
        return problem;
    }

    /**
     * Most often the caller disconnecting mid-transfer: routine, so logged without a stack trace.
     * After the response is committed nothing more can be sent, so the exception is rethrown and
     * the connection aborted rather than a problem body attempted.
     */
    @ExceptionHandler(IOException.class)
    ProblemDetail handleIoFailure(IOException e, HttpServletResponse response) throws IOException {
        if (response.isCommitted()) {
            log.warn("I/O failure after the response was committed; aborting it: {}", e.toString());
            throw e;
        }
        log.warn("I/O failure while proxying a request: {}", e.toString());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR, "Transfer failed");
        problem.setTitle("Transfer failed");
        return problem;
    }
}
