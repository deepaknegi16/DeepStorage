package com.deepstorage.data.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;

/**
 * The client for the storage hop. Every choice here exists to keep an upload streaming.
 */
@Configuration
public class ChunkServiceClientConfig {

    @Bean
    // Named for the type it produces, not for its consumer: 'chunkServiceClient' is already the
    // component name of ChunkServiceClient itself, and the collision stops the context starting.
    RestClient chunkServiceRestClient(RestClient.Builder builder, DeepStorageProperties properties) {
        DeepStorageProperties.ChunkService config = properties.chunkService();

        HttpClient httpClient = HttpClient.newBuilder()
                // HTTP/1.1 explicitly. The JDK client defaults to HTTP/2, which over cleartext
                // means attempting an h2c upgrade on every request; Tomcat does not enable h2c by
                // default, so that is a wasted round trip and an awkward interaction with a
                // request body that is still being streamed.
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(config.connectTimeout())
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();

        return builder
                .baseUrl(config.baseUrl())
                // JdkClientHttpRequest is a streaming request (AbstractStreamingClientHttpRequest),
                // so a body written through StreamingHttpOutputMessage.Body goes straight to the
                // socket. Pinned rather than left to Boot's classpath-order detection, and
                // constructed here rather than configured through spring.http.clients.* so no
                // read timeout can be injected into it.
                .requestFactory(new JdkClientHttpRequestFactory(httpClient))
                .build();

        // Do NOT add a requestInterceptor to this builder. An interceptor swaps the request for
        // an InterceptingClientHttpRequest, which extends AbstractBufferingClientHttpRequest and
        // accumulates the entire body in a ByteArrayOutputStream first — turning a multi-gigabyte
        // upload into an OutOfMemoryError. Use requestInitializer(...) for header mutation; it
        // does not buffer. (Observability is safe: it is applied inline by DefaultRestClient,
        // not as an interceptor.)
    }
}
