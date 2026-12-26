package com.deepstorage.chunk.service;

import com.deepstorage.common.api.ObjectMetadata;

import java.util.Optional;

/**
 * What must be true of a key for an upload to replace it: the {@code If-Match} and
 * {@code If-None-Match} headers of a PUT.
 *
 * <p>Only a check made under the metadata store's lock, together with the commit, means anything.
 * Checked beforehand, two uploads that both asked to create the key could both find it absent.
 *
 * @param ifMatch     null, {@code "*"} (the key must exist), or the ETags one of which must be the
 *                    current object's, in its native or its S3 form
 * @param ifNoneMatch null, or {@code "*"}: the key must not exist
 */
public record WriteCondition(String ifMatch, String ifNoneMatch) {

    public static final WriteCondition NONE = new WriteCondition(null, null);

    public WriteCondition {
        if (ifNoneMatch != null && !ifNoneMatch.strip().equals("*")) {
            throw new IllegalArgumentException("If-None-Match on an upload must be *, was " + ifNoneMatch);
        }
    }

    boolean isNone() {
        return ifMatch == null && ifNoneMatch == null;
    }

    /** @throws PreconditionFailedException if {@code current}, the object at the key, does not satisfy this */
    void check(Optional<ObjectMetadata> current) {
        if (ifMatch != null && !matches(current)) {
            throw new PreconditionFailedException(current.isPresent());
        }
        if (ifNoneMatch != null && current.isPresent()) {
            throw new PreconditionFailedException(true);
        }
    }

    private boolean matches(Optional<ObjectMetadata> current) {
        if (current.isEmpty()) {
            return false;
        }
        String s3 = current.get().toSummary().s3Etag();
        String nativeForm = current.get().toSummary().etagHeader();
        for (String candidate : ifMatch.split(",")) {
            String tag = candidate.strip();
            String quoted = tag.startsWith("\"") ? tag : "\"" + tag + "\"";   // some S3 clients omit the quotes
            if (tag.equals("*") || quoted.equals(s3) || quoted.equals(nativeForm)) {
                return true;
            }
        }
        return false;
    }
}
