package com.deepstorage.data.client;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.headerDoesNotExist;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;

/**
 * The storage hop's range handling against a stubbed chunk-service: what goes up, and what of
 * the answer comes back to the caller.
 */
class ChunkServiceClientTest {

    private static final String URL = "http://chunk/internal/objects?key=report.bin";

    private MockRestServiceServer server;
    private ChunkServiceClient client;

    @BeforeEach
    void setUp() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://chunk");
        server = MockRestServiceServer.bindTo(builder).build();
        client = new ChunkServiceClient(builder.build());
    }

    @Test
    @DisplayName("forwards Range and If-Range, and relays 206 with its Content-Range and body")
    void relaysPartialContent() throws Exception {
        server.expect(requestTo(URL))
                .andExpect(method(HttpMethod.GET))
                .andExpect(header(HttpHeaders.RANGE, "bytes=2-4"))
                .andExpect(header(HttpHeaders.IF_RANGE, "\"sha256:abc\""))
                .andRespond(withStatus(HttpStatus.PARTIAL_CONTENT)
                        .header(HttpHeaders.CONTENT_RANGE, "bytes 2-4/10")
                        .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                        .header(HttpHeaders.ETAG, "\"sha256:abc\"")
                        .body("cde"));
        MockHttpServletResponse response = new MockHttpServletResponse();

        client.download("report.bin", "bytes=2-4", "\"sha256:abc\"", response);

        server.verify();
        assertEquals(206, response.getStatus());
        assertEquals("bytes 2-4/10", response.getHeader(HttpHeaders.CONTENT_RANGE));
        assertEquals("bytes", response.getHeader(HttpHeaders.ACCEPT_RANGES));
        assertEquals("cde", response.getContentAsString());
    }

    @Test
    @DisplayName("relays 416 as a status with Content-Range, not as an upstream error")
    void relaysUnsatisfiable() throws Exception {
        server.expect(requestTo(URL))
                .andRespond(withStatus(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                        .header(HttpHeaders.CONTENT_RANGE, "bytes */10"));
        MockHttpServletResponse response = new MockHttpServletResponse();

        client.download("report.bin", "bytes=50-", null, response);

        assertEquals(416, response.getStatus());
        assertEquals("bytes */10", response.getHeader(HttpHeaders.CONTENT_RANGE));
        assertEquals(0, response.getContentAsByteArray().length);
    }

    @Test
    @DisplayName("sends no range headers when the caller sent none, and relays 200")
    void plainDownload() throws Exception {
        server.expect(requestTo(URL))
                .andExpect(headerDoesNotExist(HttpHeaders.RANGE))
                .andExpect(headerDoesNotExist(HttpHeaders.IF_RANGE))
                .andRespond(withStatus(HttpStatus.OK).body("0123456789"));
        MockHttpServletResponse response = new MockHttpServletResponse();

        client.download("report.bin", null, null, response);

        assertEquals(200, response.getStatus());
        assertNull(response.getHeader(HttpHeaders.CONTENT_RANGE));
        assertEquals("0123456789", response.getContentAsString());
    }
}
