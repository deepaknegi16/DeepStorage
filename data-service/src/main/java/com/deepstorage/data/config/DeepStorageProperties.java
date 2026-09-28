package com.deepstorage.data.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param chunkService where the storage service lives
 */
@ConfigurationProperties(prefix = "deepstorage")
public record DeepStorageProperties(ChunkService chunkService) {

    /**
     * @param baseUrl        base URL of chunk-service, no trailing slash
     * @param connectTimeout how long to wait for the TCP connection.
     *                       <p>Note what is deliberately absent: a read timeout. In the JDK's
     *                       HTTP client that is a deadline for receiving the <em>response</em>,
     *                       and an upload's response only arrives once the whole body has been
     *                       sent &mdash; so any read timeout silently caps how long an upload may
     *                       take. A 30 s timeout would fail every upload slower than 30 s.
     */
    public record ChunkService(String baseUrl, Duration connectTimeout) {
        public ChunkService {
            if (baseUrl == null || baseUrl.isBlank()) {
                throw new IllegalArgumentException("deepstorage.chunk-service.base-url is required");
            }
            if (baseUrl.endsWith("/")) {
                baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
            }
            if (connectTimeout == null) {
                connectTimeout = Duration.ofSeconds(5);
            }
        }
    }
}
