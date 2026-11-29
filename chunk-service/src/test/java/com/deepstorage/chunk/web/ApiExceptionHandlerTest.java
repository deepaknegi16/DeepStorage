package com.deepstorage.chunk.web;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ApiExceptionHandlerTest {

    private final ApiExceptionHandler handler = new ApiExceptionHandler();

    @Test
    @DisplayName("an I/O failure before the response is committed becomes a 500 problem")
    void uncommittedBecomesProblem() throws IOException {
        assertEquals(500, handler.handleIoFailure(new IOException("disk"), new MockHttpServletResponse()).getStatus());
    }

    /** A failed mid-stream download must abort the connection, not end the body cleanly. */
    @Test
    @DisplayName("an I/O failure after the response is committed is rethrown so the connection aborts")
    void committedIsRethrown() {
        MockHttpServletResponse response = new MockHttpServletResponse();
        response.setCommitted(true);
        IOException failure = new IOException("corrupt chunk");

        assertSame(failure, assertThrows(IOException.class, () -> handler.handleIoFailure(failure, response)));
    }
}
