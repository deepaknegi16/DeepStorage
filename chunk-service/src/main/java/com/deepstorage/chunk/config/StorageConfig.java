package com.deepstorage.chunk.config;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.blob.FileSystemBlobStore;
import com.deepstorage.chunk.chunk.Chunker;
import com.deepstorage.chunk.chunk.FixedSizeChunker;
import com.deepstorage.chunk.metadata.InMemoryMetadataStore;
import com.deepstorage.chunk.metadata.MetadataStore;
import com.deepstorage.chunk.metadata.RocksDbMetadataStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.time.Clock;

@Configuration
public class StorageConfig {

    private static final Logger log = LoggerFactory.getLogger(StorageConfig.class);

    @Bean
    Chunker chunker(StorageProperties properties) {
        return new FixedSizeChunker(properties.chunkSizeBytes());
    }

    @Bean
    BlobStore blobStore(StorageProperties properties) throws IOException {
        return new FileSystemBlobStore(properties.root());
    }

    /**
     * The metadata store. {@code destroyMethod} is named explicitly so RocksDB is closed on
     * shutdown — it holds native resources and an exclusive directory lock, and leaking either
     * would stop the next start.
     *
     * <p>Spring would infer {@code close()} from {@link java.io.Closeable} anyway; stating it
     * keeps the requirement visible next to the bean it applies to.
     */
    @Bean(destroyMethod = "close")
    MetadataStore metadataStore(StorageProperties storage, MetadataProperties metadata) {
        return switch (metadata.engine()) {
            case ROCKSDB -> new RocksDbMetadataStore(
                    metadata.resolveDirectory(storage.root()), metadata.syncWrites());
            case MEMORY -> {
                log.warn("Using the in-memory metadata store: metadata will be LOST on restart, "
                        + "leaving every blob under {} orphaned. Set deepstorage.metadata.engine=rocksdb "
                        + "for anything whose data matters.", storage.root().toAbsolutePath());
                yield new InMemoryMetadataStore();
            }
        };
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
