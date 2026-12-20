package com.deepstorage.chunk;

import com.deepstorage.chunk.config.MetadataProperties;
import com.deepstorage.chunk.config.MultipartProperties;
import com.deepstorage.chunk.config.ScrubProperties;
import com.deepstorage.chunk.config.StorageProperties;
import com.deepstorage.chunk.config.SweepProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableConfigurationProperties({StorageProperties.class, MetadataProperties.class, SweepProperties.class,
        ScrubProperties.class, MultipartProperties.class})
@EnableScheduling
public class ChunkServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ChunkServiceApplication.class, args);
    }
}
