package com.deepstorage.common.api;

import java.util.List;

/**
 * Result of a prefix listing.
 *
 * @param truncated      true when the listing stopped at {@code limit} and more entries match
 * @param commonPrefixes with a delimiter, the distinct "folders" directly under the prefix: each
 *                       is the prefix plus everything up to and including the next delimiter.
 *                       Empty without one
 * @param nextStartAfter when truncated, what to pass as {@code startAfter} for the next page: the
 *                       last key or common prefix returned. Null otherwise
 */
public record ListObjectsResponse(String prefix, List<ObjectSummary> objects, boolean truncated,
                                  List<String> commonPrefixes, String nextStartAfter) {

    public ListObjectsResponse {
        objects = List.copyOf(objects);
        // Null when read from a build that predates delimiters.
        commonPrefixes = commonPrefixes == null ? List.of() : List.copyOf(commonPrefixes);
    }

    public ListObjectsResponse(String prefix, List<ObjectSummary> objects, boolean truncated) {
        this(prefix, objects, truncated, List.of(), null);
    }
}
