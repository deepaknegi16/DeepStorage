package com.deepstorage.chunk.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.file.Path;

/**
 * @param engine     which {@code MetadataStore} implementation to use
 * @param directory  where RocksDB keeps its files. Defaults to {@code <storage root>/metadata},
 *                   so the whole of a node's state lives under one root
 * @param syncWrites fsync each metadata write before it is acknowledged. On by default: a
 *                   {@code 201} must not be able to outlive the metadata it reports. Turning it
 *                   off trades that guarantee for throughput, and a machine crash may then lose
 *                   recently acknowledged objects
 */
@ConfigurationProperties(prefix = "deepstorage.metadata")
public record MetadataProperties(Engine engine, Path directory, Boolean syncWrites) {

    public enum Engine {
        /** Persistent, embedded RocksDB. */
        ROCKSDB,
        /**
         * Process-local maps. Lost on restart, which leaves every blob on disk orphaned — useful
         * for tests and throwaway runs, not for anything whose data matters.
         */
        MEMORY
    }

    public MetadataProperties {
        if (engine == null) {
            engine = Engine.ROCKSDB;
        }
        if (syncWrites == null) {
            syncWrites = true;
        }
    }

    public Path resolveDirectory(Path storageRoot) {
        return directory != null ? directory : storageRoot.resolve("metadata");
    }
}
