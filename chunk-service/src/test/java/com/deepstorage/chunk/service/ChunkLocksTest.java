package com.deepstorage.chunk.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChunkLocksTest {

    @Test
    @DisplayName("the same hash always maps to the same lock, even from a different String")
    void stableMapping() {
        ChunkLocks locks = new ChunkLocks();
        String hash = "ab".repeat(32);

        assertSame(locks.lockFor(hash), locks.lockFor(new String(hash.toCharArray())));
    }

    @Test
    @DisplayName("hashes spread across the stripes")
    void spreadsAcrossStripes() {
        ChunkLocks locks = new ChunkLocks(16);
        Random rnd = new Random(42);
        Map<ReentrantLock, Integer> used = new IdentityHashMap<>();
        for (int i = 0; i < 1000; i++) {
            byte[] digest = new byte[32];
            rnd.nextBytes(digest);
            used.merge(locks.lockFor(HexFormat.of().formatHex(digest)), 1, Integer::sum);
        }

        assertTrue(used.size() == 16, "1000 random hashes should touch all 16 stripes, touched " + used.size());
    }

    @Test
    @DisplayName("the stripe count must be a power of two")
    void rejectsNonPowerOfTwo() {
        assertThrows(IllegalArgumentException.class, () -> new ChunkLocks(100));
        assertThrows(IllegalArgumentException.class, () -> new ChunkLocks(0));
    }
}
