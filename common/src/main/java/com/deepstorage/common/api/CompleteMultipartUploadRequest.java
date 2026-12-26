package com.deepstorage.common.api;

import java.util.List;
import java.util.Locale;

/**
 * Which parts make up the object, in order. Part numbers must be strictly ascending; gaps are
 * allowed, and stored parts that are not listed are discarded.
 *
 * <p>Each part names the ETag the client was given when it uploaded that part, so a completion
 * can never assemble bytes the client did not see acknowledged: a part re-uploaded since, by a
 * retry the client lost track of, fails the completion rather than being included silently.
 */
public record CompleteMultipartUploadRequest(List<Part> parts) {

    public CompleteMultipartUploadRequest {
        parts = parts == null ? List.of() : List.copyOf(parts);
    }

    /**
     * @param etag the part's ETag, either bare hex or as the {@code ETag} header carried it
     *             ({@code "sha256:<hex>"}, quotes included). The part's hex MD5 is accepted too:
     *             that is the ETag S3 clients are given
     */
    public record Part(int partNumber, String etag) {

        /** The ETag as bare lowercase hex, whichever form it was given in. */
        public String bareEtag() {
            if (etag == null) {
                return "";
            }
            String bare = etag.strip();
            if (bare.length() >= 2 && bare.startsWith("\"") && bare.endsWith("\"")) {
                bare = bare.substring(1, bare.length() - 1);
            }
            if (bare.startsWith("sha256:")) {
                bare = bare.substring("sha256:".length());
            }
            return bare.toLowerCase(Locale.ROOT);
        }
    }
}
