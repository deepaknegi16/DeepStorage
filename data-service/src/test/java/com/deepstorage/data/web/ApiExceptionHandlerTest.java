package com.deepstorage.data.web;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.client.ResourceAccessException;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ApiExceptionHandlerTest {

    private final ApiExceptionHandler handler = new ApiExceptionHandler();

    @Test
    @DisplayName("storage unreachable before anything was sent is a 502")
    void unreachableIsBadGateway() {
        assertEquals(502, handler.handleStorageUnreachable(
                new ResourceAccessException("refused"), new MockHttpServletResponse()).getStatus());
    }

    /**
     * Storage aborting a download mid-body (on a corrupt chunk) must abort this hop too; ending
     * the body cleanly would hide the truncation from a client that does not check lengths.
     */
    @Test
    @DisplayName("an upstream abort after the response is committed is rethrown, not reported as unreachable")
    void committedUpstreamAbortIsRethrown() {
        MockHttpServletResponse response = new MockHttpServletResponse();
        response.setCommitted(true);
        ResourceAccessException failure = new ResourceAccessException("premature EOF");

        assertSame(failure, assertThrows(ResourceAccessException.class,
                () -> handler.handleStorageUnreachable(failure, response)));
    }

    @Test
    @DisplayName("an I/O failure after the response is committed is rethrown")
    void committedIoFailureIsRethrown() {
        MockHttpServletResponse response = new MockHttpServletResponse();
        response.setCommitted(true);
        IOException failure = new IOException("client went away");

        assertSame(failure, assertThrows(IOException.class, () -> handler.handleIoFailure(failure, response)));
    }
}
