package com.deepstorage.chunk.metadata;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The in-flight half of a chunk's reference count: pins held by uploads that have not committed
 * yet and by downloads that are still streaming.
 *
 * <h2>Why pins are kept apart from committed references</h2>
 * A pin only has to outlive the request that took it, and a request does not outlive the
 * process. So a pin never needs to reach disk &mdash; and a durable pin is actively harmful: a
 * crash mid-upload would leave its retains counted forever with no object behind them. Keeping
 * pins here means ingest pays no I/O per chunk, a restart starts with no pins at all, and only
 * {@link MetadataStore#commit commit} writes counts, turning the upload's pins into committed
 * references in the same atomic batch that installs the object.
 *
 * <p>Pins stay visible to concurrent operations from the moment they are taken because the
 * owning store consults this table, under the same lock, whenever it decides whether a chunk is
 * orphaned. That is the property retain-before-write depends on.
 *
 * <p><strong>Not thread-safe.</strong> Every call must be made under the owning store's write
 * lock (or read lock, for {@link #count} and {@link #snapshot}).
 */
final class PinTable {

    /** Invariant: every value is >= 1. Entries are removed when they reach zero. */
    private final Map<String, Integer> pins = new HashMap<>();

    int count(String hash) {
        return pins.getOrDefault(hash, 0);
    }

    void pin(String hash) {
        pins.merge(hash, 1, Integer::sum);
    }

    void pinAll(List<String> hashes) {
        for (String hash : hashes) {
            pin(hash);
        }
    }

    /**
     * Drops one pin per element. Validates the whole list first, so on failure nothing changes.
     *
     * @return hashes whose pin count reached zero, each once, in the order they reached it
     * @throws IllegalStateException if any occurrence is not pinned
     */
    List<String> unpinAll(List<String> hashes) {
        requireHeld(hashes);
        List<String> unpinned = new ArrayList<>();
        for (String hash : hashes) {
            int current = pins.get(hash);
            if (current == 1) {
                pins.remove(hash);
                unpinned.add(hash);
            } else {
                pins.put(hash, current - 1);
            }
        }
        return unpinned;
    }

    Map<String, Integer> snapshot() {
        return Map.copyOf(pins);
    }

    private void requireHeld(List<String> hashes) {
        Map<String, Integer> needed = new HashMap<>();
        for (String hash : hashes) {
            needed.merge(hash, 1, Integer::sum);
        }
        needed.forEach((hash, occurrences) -> {
            if (count(hash) < occurrences) {
                // A pin and an unpin have gone out of balance. Loud rather than silent: the
                // alternative is a store that quietly drifts and reports blobs as reclaimable
                // while something still reads or is about to commit them.
                throw new IllegalStateException("release of unpinned chunk " + hash + " (" + occurrences
                        + " needed, " + count(hash) + " held); retain/release are unbalanced");
            }
        });
    }
}
