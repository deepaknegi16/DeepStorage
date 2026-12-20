package com.deepstorage.common.api;

import com.deepstorage.common.api.ObjectKeys.InvalidObjectKeyException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ObjectKeysTest {

    @Test
    @DisplayName("strips the leading slash a {*key} capture adds")
    void stripsLeadingSlash() {
        assertEquals("docs/report.bin", ObjectKeys.normalize("/docs/report.bin"));
        assertEquals("report.bin", ObjectKeys.normalize("/report.bin"));
    }

    @Test
    @DisplayName("accepts an already-normalised key unchanged")
    void acceptsNormalised() {
        assertEquals("docs/report.bin", ObjectKeys.normalize("docs/report.bin"));
    }

    @Test
    @DisplayName("passes Unicode and unusual-but-legal characters through verbatim")
    void allowsUnicode() {
        assertEquals("報告/2026 Q1 (final).bin", ObjectKeys.normalize("/報告/2026 Q1 (final).bin"));
        assertEquals("a=b&c+d%20e.bin", ObjectKeys.normalize("a=b&c+d%20e.bin"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "/", "//", "docs//", "/docs//report.bin", "//a", "a/./b", "a/../b", "..", ".",
            "./", "a/../"})
    @DisplayName("rejects empty, empty-segment, and dot-segment keys")
    void rejectsStructurallyBadKeys(String captured) {
        assertThrows(InvalidObjectKeyException.class, () -> ObjectKeys.normalize(captured));
    }

    @ParameterizedTest
    @ValueSource(strings = {"docs/", "/docs/", "a/b/c/", "x/"})
    @DisplayName("accepts one trailing slash: the folder marker S3 clients create")
    void acceptsFolderMarkers(String captured) {
        String key = ObjectKeys.normalize(captured);
        assertEquals(captured.startsWith("/") ? captured.substring(1) : captured, key);
    }

    @Test
    @DisplayName("rejects a null key rather than NPEing")
    void rejectsNull() {
        assertThrows(InvalidObjectKeyException.class, () -> ObjectKeys.normalize(null));
    }

    @ParameterizedTest
    @ValueSource(chars = {'\0', '\n', '\r', '\t', 0x1F, 0x7F, 0x9F})
    @DisplayName("rejects control characters anywhere in the key")
    void rejectsControlCharacters(char c) {
        assertThrows(InvalidObjectKeyException.class, () -> ObjectKeys.normalize("docs/rep" + c + "ort.bin"));
    }

    @Test
    @DisplayName("enforces the length cap in UTF-8 bytes, not chars")
    void enforcesByteLengthCap() {
        String maxAscii = "a".repeat(ObjectKeys.MAX_KEY_BYTES);
        assertEquals(maxAscii, ObjectKeys.normalize(maxAscii));
        assertThrows(InvalidObjectKeyException.class, () -> ObjectKeys.normalize(maxAscii + "a"));

        // 3 bytes per char, so 341 chars (1023 bytes) fit and 342 (1026) do not.
        String multibyte = "報".repeat(341);
        assertEquals(1023, multibyte.getBytes(StandardCharsets.UTF_8).length);
        assertEquals(multibyte, ObjectKeys.normalize(multibyte));
        assertThrows(InvalidObjectKeyException.class, () -> ObjectKeys.normalize("報".repeat(342)));
    }
}
