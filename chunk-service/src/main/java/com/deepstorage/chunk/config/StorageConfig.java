package com.deepstorage.chunk.config;

import com.deepstorage.chunk.blob.BlobStore;
import com.deepstorage.chunk.blob.FileSystemBlobStore;
import com.deepstorage.chunk.chunk.Chunker;
import com.deepstorage.chunk.chunk.ContentDefinedChunker;
import com.deepstorage.chunk.chunk.FixedSizeChunker;
import com.deepstorage.chunk.metadata.InMemoryMetadataStore;
import com.deepstorage.chunk.metadata.MetadataStore;
import com.deepstorage.chunk.metadata.RocksDbMetadataStore;
import com.deepstorage.chunk.service.IntegrityScrubber;
import com.deepstorage.chunk.service.ObjectStorageService;
import com.deepstorage.chunk.service.OrphanSweeper;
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
        return switch (properties.chunking()) {
            case FIXED -> new FixedSizeChunker(properties.chunkSizeBytes());
            case CONTENT_DEFINED -> ContentDefinedChunker.forMaxChunkSize(properties.chunkSizeBytes());
        };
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

    /**
     * The orphan sweep. Built disabled for the in-memory engine whatever the configuration says:
     * after a restart that store knows no objects, so the sweep would see every blob as an orphan
     * and delete all of them.
     */
    @Bean
    OrphanSweeper orphanSweeper(ObjectStorageService storage, BlobStore blobs, MetadataStore metadataStore,
                                Clock clock, MetadataProperties metadata, SweepProperties sweep) {
        boolean enabled = sweep.enabled();
        if (enabled && metadata.engine() == MetadataProperties.Engine.MEMORY) {
            log.warn("Orphan sweep disabled: it cannot run safely against the in-memory metadata store");
            enabled = false;
        }
        return new OrphanSweeper(storage, blobs, metadataStore, clock, enabled, sweep.stagingGrace());
    }

    /** The integrity scrub. Safe with either engine: it only checks what metadata commits to. */
    @Bean
    IntegrityScrubber integrityScrubber(ObjectStorageService storage, BlobStore blobs, MetadataStore metadataStore,
                                        Clock clock, ScrubProperties scrub) {
        return new IntegrityScrubber(storage, blobs, metadataStore, clock, scrub.enabled(),
                scrub.maxReadRate().toBytes());
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
