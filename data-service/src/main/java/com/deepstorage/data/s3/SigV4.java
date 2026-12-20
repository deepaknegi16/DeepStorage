package com.deepstorage.data.s3;

import jakarta.servlet.http.HttpServletRequest;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * AWS Signature Version 4, server side: rebuilds the canonical request from what arrived, signs it
 * with the configured secret, and compares.
 *
 * <p>The rules are S3's variant of SigV4: the path is URI-encoded once (not twice, as other AWS
 * services do), it is not normalised, and the payload hash is whatever {@code x-amz-content-sha256}
 * says, which may be a hex digest or a marker such as {@code UNSIGNED-PAYLOAD}. What that value
 * promises about the body is enforced elsewhere, as the body streams.
 *
 * <p>Path and query are rebuilt by percent-decoding what the client sent and re-encoding it to the
 * canonical form, rather than trusting its encoding, so a client that encodes a character S3 would
 * leave alone (or the reverse) still verifies.
 */
final class SigV4 {

    static final String ALGORITHM = "AWS4-HMAC-SHA256";
    static final String EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final HexFormat HEX = HexFormat.of();

    /**
     * What a verified request was signed with: everything needed to verify the signatures of an
     * {@code aws-chunked} body, which chain from the request's own.
     *
     * @param payloadHash the {@code x-amz-content-sha256} value as signed
     */
    record Verified(String amzDate, String scope, byte[] signingKey, String signature, String payloadHash) {
    }

    private final String accessKey;
    private final String secretKey;
    private final Duration maxClockSkew;

    SigV4(String accessKey, String secretKey, Duration maxClockSkew) {
        this.accessKey = accessKey;
        this.secretKey = secretKey;
        this.maxClockSkew = maxClockSkew;
    }

    /**
     * @throws S3Exception {@code AccessDenied} if unsigned or signed another way,
     *                     {@code InvalidAccessKeyId}, {@code RequestTimeTooSkewed},
     *                     {@code SignatureDoesNotMatch}, or {@code InvalidRequest} if malformed
     */
    Verified verify(HttpServletRequest request, Instant now) {
        String authorization = request.getHeader("Authorization");
        if (authorization == null) {
            if (request.getQueryString() != null && request.getQueryString().contains("X-Amz-Signature=")) {
                throw S3Exception.accessDenied("Presigned URLs are not supported by this server.");
            }
            throw S3Exception.accessDenied("Anonymous requests are not allowed: sign requests with Signature Version 4.");
        }
        if (!authorization.startsWith(ALGORITHM + " ")) {
            throw S3Exception.accessDenied("Only Signature Version 4 (AWS4-HMAC-SHA256) is supported.");
        }
        Map<String, String> parts = parseAuthorization(authorization.substring(ALGORITHM.length() + 1));
        String credential = parts.get("Credential");
        String signedHeaders = parts.get("SignedHeaders");
        String signature = parts.get("Signature");
        if (credential == null || signedHeaders == null || signature == null) {
            throw new S3Exception(400, "AuthorizationHeaderMalformed",
                    "The Authorization header needs Credential, SignedHeaders and Signature.");
        }
        String[] scopeParts = credential.split("/", -1);
        if (scopeParts.length != 5 || !scopeParts[3].equals("s3") || !scopeParts[4].equals("aws4_request")) {
            throw new S3Exception(400, "AuthorizationHeaderMalformed",
                    "The credential must be <access-key>/<yyyymmdd>/<region>/s3/aws4_request.");
        }
        if (!MessageDigest.isEqual(scopeParts[0].getBytes(StandardCharsets.UTF_8), accessKey.getBytes(StandardCharsets.UTF_8))) {
            throw new S3Exception(403, "InvalidAccessKeyId",
                    "The access key ID you provided does not exist in our records.");
        }

        String amzDate = request.getHeader("x-amz-date");
        if (amzDate == null) {
            amzDate = request.getHeader("Date");   // allowed by SigV4 when in the same basic ISO form
        }
        Instant signedAt = parseAmzDate(amzDate);
        if (!amzDate.startsWith(scopeParts[1])) {
            throw new S3Exception(400, "AuthorizationHeaderMalformed",
                    "The credential's date " + scopeParts[1] + " does not match the request date " + amzDate + ".");
        }
        if (Duration.between(signedAt, now).abs().compareTo(maxClockSkew) > 0) {
            throw new S3Exception(403, "RequestTimeTooSkewed",
                    "The difference between the request time and the server's time is too large.");
        }

        String payloadHash = request.getHeader("x-amz-content-sha256");
        if (payloadHash == null) {
            throw S3Exception.invalidRequest("Missing required header for this request: x-amz-content-sha256");
        }
        List<String> headerNames = List.of(signedHeaders.split(";"));
        if (!headerNames.contains("host")) {
            throw new S3Exception(400, "AuthorizationHeaderMalformed", "The host header must be signed.");
        }

        String canonicalRequest = request.getMethod() + "\n"
                + canonicalUri(request.getRequestURI()) + "\n"
                + canonicalQuery(request.getQueryString()) + "\n"
                + canonicalHeaders(request, headerNames) + "\n"
                + signedHeaders + "\n"
                + payloadHash;
        String scope = scopeParts[1] + "/" + scopeParts[2] + "/s3/aws4_request";
        String stringToSign = ALGORITHM + "\n" + amzDate + "\n" + scope + "\n" + sha256Hex(canonicalRequest);
        byte[] signingKey = signingKey(secretKey, scopeParts[1], scopeParts[2]);
        String expected = HEX.formatHex(hmac(signingKey, stringToSign));
        if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII),
                signature.toLowerCase(Locale.ROOT).getBytes(StandardCharsets.US_ASCII))) {
            throw S3Exception.signatureMismatch();
        }
        return new Verified(amzDate, scope, signingKey, expected, payloadHash);
    }

    /** "Credential=a, SignedHeaders=b, Signature=c": commas between, optional spaces after. */
    private static Map<String, String> parseAuthorization(String value) {
        Map<String, String> parts = new LinkedHashMap<>();
        for (String component : value.split(",")) {
            String trimmed = component.strip();
            int eq = trimmed.indexOf('=');
            if (eq > 0) {
                parts.put(trimmed.substring(0, eq), trimmed.substring(eq + 1));
            }
        }
        return parts;
    }

    private static Instant parseAmzDate(String value) {
        if (value == null) {
            throw new S3Exception(403, "AccessDenied", "The request needs an x-amz-date header.");
        }
        try {
            return Instant.from(AMZ_DATE.parse(value));
        } catch (DateTimeParseException e) {
            throw new S3Exception(403, "AccessDenied", "x-amz-date must be yyyyMMdd'T'HHmmss'Z', was " + value);
        }
    }

    /** Each segment decoded, then encoded once; slashes kept, nothing normalised. */
    static String canonicalUri(String rawPath) {
        if (rawPath == null || rawPath.isEmpty()) {
            return "/";
        }
        StringBuilder out = new StringBuilder(rawPath.length() + 16);
        int start = 0;
        while (true) {
            int slash = rawPath.indexOf('/', start);
            String segment = slash < 0 ? rawPath.substring(start) : rawPath.substring(start, slash);
            out.append(uriEncode(percentDecode(segment)));
            if (slash < 0) {
                return out.toString();
            }
            out.append('/');
            start = slash + 1;
        }
    }

    /** Parameters decoded, encoded, sorted by name then value; a bare name gets an empty value. */
    static String canonicalQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return "";
        }
        List<String[]> pairs = new ArrayList<>();
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String name = eq < 0 ? pair : pair.substring(0, eq);
            String value = eq < 0 ? "" : pair.substring(eq + 1);
            pairs.add(new String[]{uriEncode(percentDecode(name)), uriEncode(percentDecode(value))});
        }
        pairs.sort((a, b) -> a[0].equals(b[0]) ? a[1].compareTo(b[1]) : a[0].compareTo(b[0]));
        StringBuilder out = new StringBuilder();
        for (String[] pair : pairs) {
            if (!out.isEmpty()) {
                out.append('&');
            }
            out.append(pair[0]).append('=').append(pair[1]);
        }
        return out.toString();
    }

    /** "name:value\n" per signed header: values trimmed, inner runs of spaces collapsed, repeats comma-joined. */
    private static String canonicalHeaders(HttpServletRequest request, List<String> names) {
        StringBuilder out = new StringBuilder();
        for (String name : names) {
            List<String> values = new ArrayList<>();
            for (String value : Collections.list(request.getHeaders(name))) {
                values.add(value.strip().replaceAll(" +", " "));
            }
            out.append(name).append(':').append(String.join(",", values)).append('\n');
        }
        return out.toString();
    }

    /** RFC 3986 unreserved characters pass; every other UTF-8 byte becomes %XX, uppercase. */
    static String uriEncode(String value) {
        StringBuilder out = new StringBuilder(value.length() + 8);
        for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
            char c = (char) (b & 0xFF);
            if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
                    || c == '-' || c == '_' || c == '.' || c == '~') {
                out.append(c);
            } else {
                out.append('%').append(Character.toUpperCase(Character.forDigit((c >> 4) & 0xF, 16)))
                        .append(Character.toUpperCase(Character.forDigit(c & 0xF, 16)));
            }
        }
        return out.toString();
    }

    /** %XX sequences only: a '+' is a plus, not a space, in both path and query here. */
    static String percentDecode(String value) {
        if (value.indexOf('%') < 0) {
            return value;
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '%' && i + 2 < value.length()
                    && Character.digit(value.charAt(i + 1), 16) >= 0 && Character.digit(value.charAt(i + 2), 16) >= 0) {
                bytes.write(Character.digit(value.charAt(i + 1), 16) << 4 | Character.digit(value.charAt(i + 2), 16));
                i += 2;
            } else if (c == '%') {
                throw new S3Exception(400, "InvalidURI", "Malformed percent-encoding in the request URI.");
            } else {
                byte[] utf8 = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
                if (Character.isHighSurrogate(c) && i + 1 < value.length()) {
                    utf8 = value.substring(i, i + 2).getBytes(StandardCharsets.UTF_8);
                    i++;
                }
                bytes.writeBytes(utf8);
            }
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }

    static byte[] signingKey(String secret, String date, String region) {
        byte[] key = hmac(("AWS4" + secret).getBytes(StandardCharsets.UTF_8), date);
        key = hmac(key, region);
        key = hmac(key, "s3");
        return hmac(key, "aws4_request");
    }

    static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 is required by every Java platform", e);
        }
    }

    static String sha256Hex(String data) {
        return sha256Hex(data.getBytes(StandardCharsets.UTF_8));
    }

    static String sha256Hex(byte[] data) {
        try {
            return HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
    }

    static String formatAmzDate(Instant at) {
        return AMZ_DATE.format(at);
    }
}
