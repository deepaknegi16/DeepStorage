package com.deepstorage.chunk;

import com.deepstorage.chunk.config.MetadataProperties;
import com.deepstorage.chunk.config.StorageProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties({StorageProperties.class, MetadataProperties.class})
public class ChunkServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ChunkServiceApplication.class, args);
    }
}
