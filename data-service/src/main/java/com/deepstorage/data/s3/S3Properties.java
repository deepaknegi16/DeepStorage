package com.deepstorage.data.s3;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.regex.Pattern;

/**
 * The S3-compatible API: one bucket, served on its own port, signed with one key pair.
 *
 * <p>The bucket is the whole store: key {@code k} in the bucket is key {@code k} of the native
 * API, so objects stored through either API are visible through the other.
 *
 * @param enabled      off by default: turning it on requires a key pair, because S3 clients will
 *                     not talk to an unauthenticated endpoint and this one will not accept one
 * @param port         a port of its own, so S3's root-level routes ({@code GET /},
 *                     {@code /{bucket}/{key}}) cannot collide with the native {@code /objects}
 *                     API. 0 picks a free port, for tests
 * @param bucket       the single bucket's name; S3 naming rules apply
 * @param region       what {@code GetBucketLocation} reports. Signatures are checked against the
 *                     region the client signed for, whatever it is
 * @param maxClockSkew how far a request's {@code x-amz-date} may be from this host's clock, as in
 *                     S3 (15 minutes); bounds how long a captured request can be replayed
 */
@ConfigurationProperties(prefix = "deepstorage.s3")
public record S3Properties(Boolean enabled, Integer port, String bucket, String region,
                           String accessKey, String secretKey, Duration maxClockSkew) {

    private static final Pattern BUCKET_NAME = Pattern.compile("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]");

    public S3Properties {
        if (enabled == null) {
            enabled = false;
        }
        if (port == null) {
            port = 9000;
        }
        if (bucket == null || bucket.isBlank()) {
            bucket = "deepstorage";
        }
        if (region == null || region.isBlank()) {
            region = "us-east-1";
        }
        if (maxClockSkew == null) {
            maxClockSkew = Duration.ofMinutes(15);
        }
        if (!BUCKET_NAME.matcher(bucket).matches() || bucket.contains("..")) {
            throw new IllegalArgumentException("deepstorage.s3.bucket '" + bucket + "' is not a valid S3 bucket name "
                    + "(3-63 characters: lowercase letters, digits, dots and hyphens)");
        }
        if (enabled && (accessKey == null || accessKey.isBlank() || secretKey == null || secretKey.isBlank())) {
            throw new IllegalArgumentException("deepstorage.s3.enabled=true needs deepstorage.s3.access-key and "
                    + "deepstorage.s3.secret-key: every S3 request is signed, and checked against them");
        }
    }
}
