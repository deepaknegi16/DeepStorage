package com.deepstorage.chunk.config;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.blob.FileSystemBlobStore;
import com.deepstorage.chunk.chunk.Chunker;
import com.deepstorage.chunk.chunk.FixedSizeChunker;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.time.Clock;

@Configuration
public class StorageConfig {

    @Bean
    Chunker chunker(StorageProperties properties) {
        return new FixedSizeChunker(properties.chunkSizeBytes());
    }

    @Bean
    BlobStore blobStore(StorageProperties properties) throws IOException {
        return new FileSystemBlobStore(properties.root());
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
