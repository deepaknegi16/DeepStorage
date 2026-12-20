package com.deepstorage.common.api;

import java.util.List;

/** The parts stored so far for one multipart upload, in part-number order. */
public record ListPartsResponse(String uploadId, String key, List<UploadedPart> parts) {

    public ListPartsResponse {
        parts = List.copyOf(parts);
    }
}
