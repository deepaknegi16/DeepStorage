package com.deepstorage.chunk.config;

import com.deepstorage.chunk.config.StorageProperties.Chunking;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import java.util.function.BooleanSupplier;

/**
 * How a store cuts chunks, recorded in {@code <root>/layout.properties} when the store is created
 * and read back on every start.
 *
 * <h2>Why it is recorded</h2>
 * Dedup only works between uploads chunked the same way. Changing {@code chunking} or
 * {@code chunk-size} on an existing store never breaks a read, because each object's chunk list
 * is stored with it, but from then on new uploads stop sharing chunks with everything already
 * stored. The store keeps working and simply grows faster, so a mistaken setting is easy to miss.
 * Recording the layout turns that mistake into a refusal to start.
 *
 * <h2>Resolution</h2>
 * <ul>
 *   <li><strong>Recorded:</strong> an unset setting adopts the recorded value. A set one that
 *       differs refuses to start, unless {@code allow-layout-change} is on, in which case the new
 *       value is recorded and used.</li>
 *   <li><strong>Not recorded, store empty:</strong> a new store. Unset settings get the
 *       defaults, {@link #DEFAULT_CHUNKING} and {@link #DEFAULT_CHUNK_SIZE}.</li>
 *   <li><strong>Not recorded, store has data:</strong> a store from before layouts were
 *       recorded, when the only default was fixed chunking. An unset {@code chunking} resolves to
 *       {@link Chunking#FIXED}, so an upgrade does not silently switch it.</li>
 * </ul>
 * Either way the resolved layout is then recorded.
 */
public record StoreLayout(Chunking chunking, int chunkSize) {

    private static final Logger log = LoggerFactory.getLogger(StoreLayout.class);

    static final String FILE_NAME = "layout.properties";
    static final Chunking DEFAULT_CHUNKING = Chunking.CONTENT_DEFINED;
    static final int DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024;

    private static final String CHUNKING = "chunking";
    private static final String CHUNK_SIZE = "chunk-size";

    /**
     * @param hasData whether the store already holds blobs or objects; asked only when no layout
     *                is recorded
     * @throws IllegalStateException if a setting contradicts the recorded layout and changes are
     *                               not allowed, or the record cannot be parsed
     */
    public static StoreLayout resolve(Path root, Chunking chunking, Integer chunkSize,
                                      boolean allowChange, BooleanSupplier hasData) {
        Path file = root.resolve(FILE_NAME);
        Optional<StoreLayout> recorded = read(file);
        StoreLayout layout;
        if (recorded.isPresent()) {
            StoreLayout was = recorded.get();
            layout = new StoreLayout(chunking != null ? chunking : was.chunking,
                    chunkSize != null ? chunkSize : was.chunkSize);
            if (layout.equals(was)) {
                return layout;
            }
            if (!allowChange) {
                throw new IllegalStateException("The store at " + root.toAbsolutePath() + " was created with "
                        + was + ", but the configuration asks for " + layout + ". Stored objects would still "
                        + "read, but new uploads would stop deduplicating against them. Remove the setting to "
                        + "keep the recorded layout, or set deepstorage.storage.allow-layout-change=true to "
                        + "switch deliberately.");
            }
            log.warn("Changing the store layout from {} to {}: new uploads will not deduplicate against "
                    + "content already stored", was, layout);
        } else if (hasData.getAsBoolean()) {
            layout = new StoreLayout(chunking != null ? chunking : Chunking.FIXED,
                    chunkSize != null ? chunkSize : DEFAULT_CHUNK_SIZE);
            log.info("Recording the layout of an existing store: {}", layout);
        } else {
            layout = new StoreLayout(chunking != null ? chunking : DEFAULT_CHUNKING,
                    chunkSize != null ? chunkSize : DEFAULT_CHUNK_SIZE);
            log.info("New store: recording layout {}", layout);
        }
        write(file, layout);
        return layout;
    }

    private static Optional<StoreLayout> read(Path file) {
        if (!Files.exists(file)) {
            return Optional.empty();
        }
        Properties props = new Properties();
        try (Reader in = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            props.load(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read the store layout at " + file, e);
        }
        String chunking = props.getProperty(CHUNKING);
        String chunkSize = props.getProperty(CHUNK_SIZE);
        try {
            return Optional.of(new StoreLayout(
                    Chunking.valueOf(chunking.trim().toUpperCase(Locale.ROOT).replace('-', '_')),
                    Integer.parseInt(chunkSize.trim())));
        } catch (RuntimeException e) {
            // Never guess and overwrite: the record exists to stop exactly that.
            throw new IllegalStateException("Unreadable store layout at " + file + " (chunking=" + chunking
                    + ", chunk-size=" + chunkSize + "); fix or remove it by hand", e);
        }
    }

    /** Staged, fsynced and renamed into place, so a crash leaves the old record or the new one. */
    private static void write(Path file, StoreLayout layout) {
        Path tmp = file.resolveSibling(FILE_NAME + ".tmp");
        String body = "# Written by chunk-service when this store was created. Uploads only deduplicate\n"
                + "# against content chunked the same way, so the service refuses to start with a\n"
                + "# different layout unless deepstorage.storage.allow-layout-change=true.\n"
                + CHUNKING + "=" + layout.chunking.name().toLowerCase(Locale.ROOT).replace('_', '-') + "\n"
                + CHUNK_SIZE + "=" + layout.chunkSize + "\n";
        try {
            Files.createDirectories(file.getParent());
            Files.writeString(tmp, body, StandardCharsets.UTF_8);
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ch.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot record the store layout at " + file, e);
        }
    }

    @Override
    public String toString() {
        return "chunking=" + chunking.name().toLowerCase(Locale.ROOT).replace('_', '-')
                + ", chunk-size=" + chunkSize + "B";
    }
}
