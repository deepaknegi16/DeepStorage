package com.deepstorage.common.api;

import java.util.List;

/**
 * Result of a prefix listing.
 *
 * @param truncated true when the listing stopped at {@code limit} and more keys match
 */
public record ListObjectsResponse(String prefix, List<ObjectSummary> objects, boolean truncated) {

    public ListObjectsResponse {
        objects = List.copyOf(objects);
    }
}
