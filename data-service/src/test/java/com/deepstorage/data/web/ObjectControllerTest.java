package com.deepstorage.data.web;

import com.deepstorage.common.api.ListObjectsResponse;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.ObjectSummary;
import com.deepstorage.data.client.ChunkServiceClient;
import com.deepstorage.data.client.UpstreamProblemException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.io.InputStream;
import java.time.Instant;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.head;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Routing, key handling, and error forwarding, with the storage hop stubbed out. */
@WebMvcTest(ObjectController.class)
class ObjectControllerTest {

    private static final Instant NOW = Instant.parse("2026-09-28T10:15:30Z");

    @Autowired
    MockMvc mvc;

    @MockitoBean
    ChunkServiceClient storage;

    private static ObjectMetadata metadata(String key) {
        return new ObjectMetadata(key, 42L, "deadbeef", "application/octet-stream", NOW,
                List.of("a".repeat(64)));
    }

    @Test
    @DisplayName("PUT returns 201 with the public summary and no chunk hashes")
    void putReturnsPublicSummary() throws Exception {
        when(storage.upload(eq("docs/report.bin"), anyString(), anyLong(), any(InputStream.class)))
                .thenReturn(metadata("docs/report.bin"));

        mvc.perform(put("/objects/docs/report.bin")
                        .contentType(MediaType.APPLICATION_OCTET_STREAM)
                        .content("payload"))
                .andExpect(status().isCreated())
                .andExpect(header().string("ETag", "\"sha256:deadbeef\""))
                .andExpect(jsonPath("$.key").value("docs/report.bin"))
                .andExpect(jsonPath("$.etag").value("deadbeef"))
                .andExpect(jsonPath("$.chunkHashes").doesNotExist());
    }

    @Test
    @DisplayName("a deeply nested key is captured whole, with the leading slash stripped")
    void capturesNestedKeys() throws Exception {
        String key = "a/b/c/d/report 2026.bin";
        when(storage.upload(anyString(), any(), anyLong(), any(InputStream.class)))
                .thenReturn(metadata(key));

        mvc.perform(put("/objects/" + key)
                        .contentType(MediaType.APPLICATION_OCTET_STREAM)
                        .content("x"))
                .andExpect(status().isCreated());

        ArgumentCaptor<String> captured = ArgumentCaptor.forClass(String.class);
        verify(storage).upload(captured.capture(), any(), anyLong(), any(InputStream.class));
        assertEqualsKey(key, captured.getValue());
    }

    private static void assertEqualsKey(String expected, String actual) {
        org.junit.jupiter.api.Assertions.assertEquals(expected, actual,
                "the leading slash a {*key} capture adds must be stripped");
    }

    @Test
    @DisplayName("the container-reported content length is passed through, not a client header")
    void passesThroughContentLength() throws Exception {
        when(storage.upload(anyString(), any(), anyLong(), any(InputStream.class)))
                .thenReturn(metadata("k.bin"));

        mvc.perform(put("/objects/k.bin")
                        .contentType(MediaType.APPLICATION_OCTET_STREAM)
                        .content("1234567"))
                .andExpect(status().isCreated());

        verify(storage).upload(eq("k.bin"), anyString(), eq(7L), any(InputStream.class));
    }

    /**
     * Only container-independent cases belong here. Dot segments and {@code //} are resolved or
     * rejected by the servlet container's URI handling before a handler ever runs, and MockMvc
     * does not reproduce Tomcat's behaviour: MockMvc collapses {@code //} and preserves
     * {@code /../}, while Tomcat rejects {@code //} with 400 and resolves {@code /../} away. What
     * Tomcat actually does is asserted against a running server in the end-to-end test instead.
     */
    @ParameterizedTest
    @ValueSource(strings = {"/objects/trailing/", "/objects/"})
    @DisplayName("a structurally invalid key is rejected before the storage hop")
    void rejectsInvalidKeys(String path) throws Exception {
        mvc.perform(put(path).contentType(MediaType.APPLICATION_OCTET_STREAM).content("x"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));

        verify(storage, never()).upload(anyString(), any(), anyLong(), any(InputStream.class));
    }

    /**
     * Tomcat consumes a form-encoded body into request parameters before a handler runs, so
     * accepting one would store a zero-byte object and report success.
     */
    @Test
    @DisplayName("a form-encoded upload is refused rather than silently stored as empty")
    void refusesFormEncodedUpload() throws Exception {
        mvc.perform(put("/objects/k.bin")
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .content("a=b"))
                .andExpect(status().isUnsupportedMediaType());

        verify(storage, never()).upload(anyString(), any(), anyLong(), any(InputStream.class));
    }

    @Test
    @DisplayName("GET delegates the streaming to the client")
    void getDelegatesStreaming() throws Exception {
        mvc.perform(get("/objects/docs/report.bin")).andExpect(status().isOk());

        verify(storage).download(eq("docs/report.bin"), any(), any(), any());
    }

    @Test
    @DisplayName("GET passes Range and If-Range through to storage untouched")
    void getForwardsRangeHeaders() throws Exception {
        mvc.perform(get("/objects/docs/report.bin")
                        .header("Range", "bytes=10-19")
                        .header("If-Range", "\"sha256:abc\""))
                .andExpect(status().isOk());

        verify(storage).download(eq("docs/report.bin"), eq("bytes=10-19"), eq("\"sha256:abc\""), any());
    }

    @Test
    @DisplayName("HEAD fetches metadata only; it never pulls the object body")
    void headDoesNotDownload() throws Exception {
        mvc.perform(head("/objects/docs/report.bin")).andExpect(status().isOk());

        verify(storage).head(eq("docs/report.bin"), any());
        verify(storage, never()).download(anyString(), any(), any(), any());
    }

    @Test
    @DisplayName("DELETE returns 204")
    void deleteReturnsNoContent() throws Exception {
        mvc.perform(delete("/objects/docs/report.bin")).andExpect(status().isNoContent());

        verify(storage).delete("docs/report.bin");
    }

    /**
     * {@code /objects} matches both the listing mapping and {@code /objects/{*key}}. If the
     * catch-all won, a listing request would be treated as a read of an empty key.
     */
    @Test
    @DisplayName("GET /objects lists rather than matching the catch-all key route")
    void listingWinsOverTheCatchAllRoute() throws Exception {
        when(storage.list("docs/", 50)).thenReturn(
                new ListObjectsResponse("docs/", List.of(
                        new ObjectSummary("docs/a.bin", 1L, "e1", "text/plain", NOW)), false));

        mvc.perform(get("/objects").param("prefix", "docs/").param("limit", "50"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.prefix").value("docs/"))
                .andExpect(jsonPath("$.objects[0].key").value("docs/a.bin"))
                .andExpect(jsonPath("$.truncated").value(false));

        verify(storage, never()).download(anyString(), any(), any(), any());
    }

    @Test
    @DisplayName("listing defaults are applied when no parameters are given")
    void listingDefaults() throws Exception {
        when(storage.list(eq(""), anyInt()))
                .thenReturn(new ListObjectsResponse("", List.of(), false));

        mvc.perform(get("/objects")).andExpect(status().isOk());

        verify(storage).list("", 1000);
    }

    @Test
    @DisplayName("a storage 404 is forwarded verbatim, body and content type included")
    void forwardsUpstream404() throws Exception {
        byte[] problem = """
                {"status":404,"title":"Object not found","detail":"No such object: gone.bin"}""".getBytes();
        doThrow(new UpstreamProblemException(HttpStatus.NOT_FOUND, MediaType.APPLICATION_PROBLEM_JSON, problem))
                .when(storage).download(eq("gone.bin"), any(), any(), any());

        mvc.perform(get("/objects/gone.bin"))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value("No such object: gone.bin"));
    }

    @Test
    @DisplayName("a storage 404 on DELETE is forwarded as 404, not swallowed into 204")
    void forwardsUpstream404OnDelete() throws Exception {
        doThrow(new UpstreamProblemException(HttpStatus.NOT_FOUND, MediaType.APPLICATION_PROBLEM_JSON,
                "{\"status\":404}".getBytes())).when(storage).delete("gone.bin");

        mvc.perform(delete("/objects/gone.bin")).andExpect(status().isNotFound());
    }

    @Test
    @DisplayName("an unreachable storage service surfaces as 502")
    void unreachableStorageIsBadGateway() throws Exception {
        doThrow(new org.springframework.web.client.ResourceAccessException("connection refused"))
                .when(storage).download(eq("k.bin"), any(), any(), any());

        mvc.perform(get("/objects/k.bin"))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.title").value("Storage unavailable"));
    }
}
