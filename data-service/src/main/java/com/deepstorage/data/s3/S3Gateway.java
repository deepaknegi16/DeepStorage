package com.deepstorage.data.s3;

import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.InternalHeaders;
import com.deepstorage.common.api.ListObjectsResponse;
import com.deepstorage.common.api.ObjectKeys;
import com.deepstorage.common.api.ObjectKeys.InvalidObjectKeyException;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.UploadedPart;
import com.deepstorage.data.client.ChunkServiceClient;
import com.deepstorage.data.client.UpstreamProblemException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.IntSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The S3-compatible API: translates S3 requests on the S3 connector into calls on chunk-service.
 *
 * <h2>Scope</h2>
 * One bucket, which is the whole store. Supported: ListBuckets, HeadBucket, GetBucketLocation,
 * GetBucketVersioning (always unversioned), ListObjects v1 and v2 with delimiter and paging,
 * PutObject, GetObject with ranges, HeadObject, DeleteObject and DeleteObjects; and multipart
 * upload: Create, UploadPart, ListParts, Complete and Abort. Everything else,
 * CopyObject and UploadPartCopy included, is answered {@code 501 NotImplemented} rather than
 * mistaken for something else: a CopyObject is a PUT with an empty body, and treating it as a
 * PutObject would replace the target with zero bytes.
 *
 * <h2>Why a filter on its own port</h2>
 * S3 puts buckets at the root of the URL space, where they would collide with the native API's
 * routes. On a port of its own every request is unambiguously S3, and handling it in a filter
 * keeps Spring MVC's path matching, which normalises and maps differently from S3's rules, out of
 * the way. Requests on the main port pass straight through.
 *
 * <h2>Integrity</h2>
 * Every request is authenticated with SigV4 before anything else happens. For uploads, what the
 * request promises about its body is enforced without buffering it: a hex
 * {@code x-amz-content-sha256} and a {@code Content-MD5} are handed to chunk-service, which checks
 * them before it commits; {@code aws-chunked} signatures and {@code x-amz-checksum-*} values are
 * checked here as the body streams, and a failure aborts the storage hop before the body ends, so
 * nothing commits. Those uploads go to storage without a declared length for that reason: with
 * one, storage could see the last byte, and commit, before the final check had run.
 */
final class S3Gateway extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(S3Gateway.class);

    private static final Pattern HEX_SHA256 = Pattern.compile("[0-9a-fA-F]{64}");
    private static final Pattern PROBLEM_TITLE = Pattern.compile("\"title\"\\s*:\\s*\"([^\"]*)\"");
    private static final Pattern PROBLEM_DETAIL = Pattern.compile("\"detail\"\\s*:\\s*\"([^\"]*)\"");
    private static final Pattern PROBLEM_ALGORITHM = Pattern.compile("\"algorithm\"\\s*:\\s*\"([^\"]*)\"");
    private static final int MAX_LIST_KEYS = 1000;
    private static final int MAX_LIST_PARTS = 1000;
    private static final int MAX_PART_NUMBER = 10_000;
    /**
     * An XML request body. The largest are a DeleteObjects of 1000 keys of 1 KiB and a
     * CompleteMultipartUpload of 10,000 parts, each under 400 bytes even with a checksum.
     */
    private static final int MAX_XML_BODY = 4 * 1024 * 1024;

    /** Bucket subresources this server does not implement; asked for, they get 501. */
    private static final Set<String> BUCKET_SUBRESOURCES = Set.of("acl", "policy", "policyStatus", "cors",
            "lifecycle", "tagging", "encryption", "object-lock", "logging", "website", "replication",
            "notification", "requestPayment", "accelerate", "ownershipControls", "publicAccessBlock",
            "analytics", "metrics", "inventory", "intelligent-tiering", "versions", "uploads");
    /** Object subresources this server does not implement. */
    private static final Set<String> OBJECT_SUBRESOURCES = Set.of("acl", "tagging", "retention", "legal-hold",
            "attributes", "torrent", "restore", "select");

    private final S3Properties properties;
    private final ChunkServiceClient storage;
    private final SigV4 sigV4;
    private final IntSupplier s3Port;
    private final Clock clock;
    private final Instant startedAt;
    private final SecureRandom random = new SecureRandom();

    /** @param s3Port the S3 connector's actual port, read per request so a port of 0 works */
    S3Gateway(S3Properties properties, ChunkServiceClient storage, IntSupplier s3Port, Clock clock) {
        this.properties = properties;
        this.storage = storage;
        this.sigV4 = new SigV4(properties.accessKey(), properties.secretKey(), properties.maxClockSkew());
        this.s3Port = s3Port;
        this.clock = clock;
        this.startedAt = clock.instant();
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (request.getLocalPort() != s3Port.getAsInt()) {
            chain.doFilter(request, response);
            return;
        }
        byte[] id = new byte[8];
        random.nextBytes(id);
        String requestId = HexFormat.of().withUpperCase().formatHex(id);
        response.setHeader("x-amz-request-id", requestId);
        response.setHeader("x-amz-id-2", requestId);
        try {
            handle(request, response);
        } catch (Exception e) {
            S3Exception error = translate(e);
            if (response.isCommitted()) {
                // Mid-download: no status can be sent any more. Rethrowing aborts the connection, so
                // the client sees a short body rather than a clean end.
                log.warn("S3 {} {} failed after the response was committed: {}",
                        request.getMethod(), request.getRequestURI(), e.toString());
                throw e instanceof IOException io ? io : new IOException(e);
            }
            if (error.status() == 500 || error.status() == 503) {
                log.warn("S3 {} {} failed: {}", request.getMethod(), request.getRequestURI(), e.toString(), e);
            } else {   // refusals, NotImplemented included: expected, and clients probe for features
                log.debug("S3 {} {} refused: {} {}", request.getMethod(), request.getRequestURI(),
                        error.code(), error.getMessage());
            }
            response.resetBuffer();
            response.setStatus(error.status());
            if (!"HEAD".equals(request.getMethod())) {
                writeXml(response, S3Xml.error(error.code(), error.getMessage(), request.getRequestURI(), requestId));
            }
        }
    }

    private void handle(HttpServletRequest request, HttpServletResponse response) throws IOException {
        SigV4.Verified signed = sigV4.verify(request, clock.instant());
        Target target = target(request);
        Map<String, List<String>> query = query(request.getQueryString());
        String method = request.getMethod();

        if (target.bucket() == null) {
            if (!method.equals("GET")) {
                throw new S3Exception(405, "MethodNotAllowed", "The specified method is not allowed against this resource.");
            }
            writeXml(response, S3Xml.listBuckets(properties.bucket(), startedAt));
            return;
        }
        if (!target.bucket().equals(properties.bucket())) {
            throw new S3Exception(404, "NoSuchBucket", "The specified bucket does not exist. This server has one bucket, "
                    + properties.bucket() + ".");
        }
        if (target.key() == null) {
            bucketOperation(method, query, signed, request, response);
        } else {
            objectOperation(method, target.key(), query, signed, request, response);
        }
    }

    // --- bucket ---------------------------------------------------------------------------------

    private void bucketOperation(String method, Map<String, List<String>> query, SigV4.Verified signed,
                                 HttpServletRequest request, HttpServletResponse response) throws IOException {
        switch (method) {
            case "HEAD" -> {
                response.setHeader("x-amz-bucket-region", properties.region());
                response.setStatus(200);
            }
            case "GET" -> {
                if (query.containsKey("location")) {
                    writeXml(response, S3Xml.location(properties.region()));
                } else if (query.containsKey("versioning")) {
                    writeXml(response, S3Xml.versioning());
                } else {
                    rejectSubresources(query, BUCKET_SUBRESOURCES, "This bucket operation");
                    list(query, response);
                }
            }
            case "POST" -> {
                if (!query.containsKey("delete")) {
                    throw S3Exception.notImplemented("This bucket operation");
                }
                deleteObjects(signed, request, response);
            }
            case "PUT" -> {
                rejectSubresources(query, BUCKET_SUBRESOURCES, "This bucket operation");
                throw new S3Exception(409, "BucketAlreadyOwnedByYou",
                        "This server has one bucket, " + properties.bucket() + ", and it already exists.");
            }
            case "DELETE" -> throw S3Exception.notImplemented("DeleteBucket");
            default -> throw new S3Exception(405, "MethodNotAllowed", "The specified method is not allowed against this resource.");
        }
    }

    private void list(Map<String, List<String>> query, HttpServletResponse response) throws IOException {
        boolean v2 = "2".equals(first(query, "list-type"));
        String prefix = orEmpty(first(query, "prefix"));
        String delimiter = emptyToNull(first(query, "delimiter"));
        String encoding = first(query, "encoding-type");
        if (encoding != null && !encoding.equals("url")) {
            throw new S3Exception(400, "InvalidArgument", "Invalid Encoding Method specified in Request");
        }
        int maxKeys = Math.min(MAX_LIST_KEYS, intParam(query, "max-keys", MAX_LIST_KEYS));

        String token = v2 ? first(query, "continuation-token") : null;
        String startAfterParam = v2 ? emptyToNull(first(query, "start-after")) : emptyToNull(first(query, "marker"));
        String startAfter = token != null ? decodeToken(token) : startAfterParam;

        ListObjectsResponse page = maxKeys == 0
                ? new ListObjectsResponse(prefix, List.of(), false)
                : storage.list(prefix, maxKeys, startAfter, delimiter);
        S3Xml.Listing listing = new S3Xml.Listing(properties.bucket(), prefix, delimiter, maxKeys, encoding != null,
                page.objects(), page.commonPrefixes(), page.truncated());
        String next = page.truncated() ? page.nextStartAfter() : null;
        writeXml(response, v2
                ? S3Xml.listObjectsV2(listing, token, next == null ? null : encodeToken(next), startAfterParam)
                : S3Xml.listObjectsV1(listing, startAfterParam, next));
    }

    /** Opaque to clients; here simply the next start-after key, so a token survives a restart. */
    private static String encodeToken(String startAfter) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(startAfter.getBytes(StandardCharsets.UTF_8));
    }

    private static String decodeToken(String token) {
        try {
            return new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new S3Exception(400, "InvalidArgument", "The continuation token provided is incorrect.");
        }
    }

    /**
     * Buffered, unlike an object body, because it is small (bounded at 4 MiB) and must be parsed
     * whole; its signature and checksums are checked before any key is deleted.
     */
    private void deleteObjects(SigV4.Verified signed, HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        byte[] body = readXmlBody(signed, request);
        try (InputStream in = new ChecksumHeaders(request).wrap(new ByteArrayInputStream(body))) {
            in.transferTo(OutputStream.nullOutputStream());
        }

        S3Xml.DeleteRequest delete = S3Xml.parseDelete(new ByteArrayInputStream(body));
        List<String> deleted = new ArrayList<>();
        List<S3Xml.DeleteFailure> failures = new ArrayList<>();
        for (String key : delete.keys()) {
            try {
                deleteKey(key);
                deleted.add(key);
            } catch (RuntimeException e) {
                S3Exception error = translate(e);
                failures.add(new S3Xml.DeleteFailure(key, error.code(), error.getMessage()));
            }
        }
        writeXml(response, S3Xml.deleteResult(delete.quiet() ? List.of() : deleted, failures));
    }

    /** A small XML request body, read whole, with its signed hash and Content-MD5 checked. */
    private static byte[] readXmlBody(SigV4.Verified signed, HttpServletRequest request) throws IOException {
        byte[] body;
        try (InputStream in = request.getInputStream()) {
            body = in.readNBytes(MAX_XML_BODY + 1);
        }
        if (body.length > MAX_XML_BODY) {
            throw new S3Exception(400, "MaxMessageLengthExceeded", "Your request was too large.");
        }
        String payloadHash = signed.payloadHash();
        if (HEX_SHA256.matcher(payloadHash).matches() && !SigV4.sha256Hex(body).equalsIgnoreCase(payloadHash)) {
            throw new S3Exception(400, "XAmzContentSHA256Mismatch",
                    "The provided 'x-amz-content-sha256' header does not match what was computed.");
        }
        String contentMd5 = request.getHeader("Content-MD5");
        if (contentMd5 != null && !md5Hex(body).equals(expectedMd5(contentMd5))) {
            throw new S3Exception(400, "BadDigest", "The Content-MD5 you specified did not match what we received.");
        }
        return body;
    }

    // --- object ---------------------------------------------------------------------------------

    private void objectOperation(String method, String key, Map<String, List<String>> query, SigV4.Verified signed,
                                 HttpServletRequest request, HttpServletResponse response) throws IOException {
        rejectSubresources(query, OBJECT_SUBRESOURCES, "This object operation");
        if (query.containsKey("uploads") || query.containsKey("uploadId")) {
            multipartOperation(method, key, query, signed, request, response);
            return;
        }
        String partNumber = first(query, "partNumber");
        if (partNumber != null) {
            if (method.equals("PUT")) {
                // Never a PutObject: that would replace the whole object with one part's bytes.
                throw new S3Exception(400, "InvalidArgument", "A part upload needs an uploadId as well as a partNumber.");
            }
            // Part 1 is answered with the whole object and no x-amz-mp-parts-count, which tells a
            // client there are no further parts to fetch. Any other part would be the wrong bytes.
            if (!partNumber.equals("1")) {
                throw S3Exception.notImplemented("Reading an object by part number");
            }
        }
        String versionId = first(query, "versionId");
        if (versionId != null && !versionId.equals("null")) {
            throw S3Exception.notImplemented("Object versions");
        }
        switch (method) {
            case "PUT" -> putObject(key, signed, request, response);
            case "GET" -> getObject(key, request, response);
            case "HEAD" -> headObject(key, request, response);
            case "DELETE" -> {
                deleteKey(key);
                response.setStatus(204);
            }
            default -> throw new S3Exception(405, "MethodNotAllowed", "The specified method is not allowed against this resource.");
        }
    }

    private void putObject(String key, SigV4.Verified signed, HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        if (request.getHeader("x-amz-copy-source") != null) {
            throw S3Exception.notImplemented("CopyObject");
        }
        ObjectKeys.validate(key);
        String ifNoneMatch = request.getHeader(HttpHeaders.IF_NONE_MATCH);
        if (ifNoneMatch != null && !ifNoneMatch.strip().equals("*")) {
            throw S3Exception.notImplemented("If-None-Match with a value other than * on PutObject");   // as in S3
        }
        UploadBody body = uploadBody(signed, request);
        ObjectMetadata stored = storage.upload(key, request.getContentType(), body.length(), body.stream(),
                body.expectedSha256(), body.expectedMd5(), request.getHeader(HttpHeaders.IF_MATCH), ifNoneMatch);
        response.setStatus(200);
        response.setHeader(HttpHeaders.ETAG, stored.toSummary().s3Etag());
        response.setContentLength(0);
    }

    /**
     * An object's or a part's bytes as they go to storage.
     *
     * @param length         -1 when the final checks run here as the body ends; see the class comment
     * @param expectedSha256 for storage to enforce, or null
     * @param expectedMd5    for storage to enforce, or null
     */
    private record UploadBody(InputStream stream, long length, String expectedSha256, String expectedMd5) {
    }

    /** Decodes the body and arranges for every promise the request makes about it to be checked. */
    private static UploadBody uploadBody(SigV4.Verified signed, HttpServletRequest request) throws IOException {
        InputStream body = request.getInputStream();
        long length = request.getContentLengthLong();
        String expectedSha256 = null;
        String payloadHash = signed.payloadHash();
        AwsChunkedInputStream.Mode chunked = AwsChunkedInputStream.modeFor(payloadHash);
        if (chunked != null) {
            body = new AwsChunkedInputStream(body, chunked, signed,
                    parseLong(request.getHeader("x-amz-decoded-content-length")), request.getHeader("x-amz-trailer"));
            length = -1;   // the final checks run as the body ends; see the class comment
        } else if (HEX_SHA256.matcher(payloadHash).matches()) {
            expectedSha256 = payloadHash.toLowerCase(Locale.ROOT);
        } else if (!payloadHash.equals("UNSIGNED-PAYLOAD")) {
            throw S3Exception.invalidRequest("Unsupported x-amz-content-sha256 value: " + payloadHash);
        }
        ChecksumHeaders checksums = new ChecksumHeaders(request);
        if (chunked == null && checksums.present()) {
            body = checksums.wrap(body);
            length = -1;
        }
        String contentMd5 = request.getHeader("Content-MD5");
        return new UploadBody(body, length, expectedSha256, contentMd5 == null ? null : expectedMd5(contentMd5));
    }

    // --- multipart upload -----------------------------------------------------------------------

    /** Everything addressed by {@code ?uploads} or {@code ?uploadId=}. */
    private void multipartOperation(String method, String key, Map<String, List<String>> query, SigV4.Verified signed,
                                    HttpServletRequest request, HttpServletResponse response) throws IOException {
        ObjectKeys.validate(key);
        String uploadId = first(query, "uploadId");
        if (uploadId == null && method.equals("POST")) {
            writeXml(response, S3Xml.initiateMultipartUpload(properties.bucket(), key,
                    storage.initiateUpload(key, request.getContentType()).uploadId()));
            return;
        }
        if (uploadId == null) {
            throw new S3Exception(405, "MethodNotAllowed", "The specified method is not allowed against this resource.");
        }
        if (uploadId.isBlank()) {
            throw noSuchUpload();
        }
        switch (method) {
            case "PUT" -> uploadPart(key, uploadId, query, signed, request, response);
            case "GET" -> listParts(key, uploadId, query, response);
            case "POST" -> completeUpload(key, uploadId, signed, request, response);
            case "DELETE" -> {
                storage.abortUpload(key, uploadId);
                response.setStatus(204);
            }
            default -> throw new S3Exception(405, "MethodNotAllowed", "The specified method is not allowed against this resource.");
        }
    }

    private void uploadPart(String key, String uploadId, Map<String, List<String>> query, SigV4.Verified signed,
                            HttpServletRequest request, HttpServletResponse response) throws IOException {
        if (request.getHeader("x-amz-copy-source") != null) {
            throw S3Exception.notImplemented("UploadPartCopy");   // as for CopyObject, its body is empty
        }
        int partNumber = intParam(query, "partNumber", 0);
        if (partNumber < 1 || partNumber > MAX_PART_NUMBER) {
            throw new S3Exception(400, "InvalidArgument",
                    "Part number must be an integer between 1 and " + MAX_PART_NUMBER + ", inclusive");
        }
        UploadBody body = uploadBody(signed, request);
        UploadedPart part = storage.uploadPart(key, uploadId, partNumber, body.length(), body.stream(),
                body.expectedSha256(), body.expectedMd5());
        response.setStatus(200);
        response.setHeader(HttpHeaders.ETAG, part.s3Etag());
        response.setContentLength(0);
    }

    private void listParts(String key, String uploadId, Map<String, List<String>> query, HttpServletResponse response)
            throws IOException {
        int maxParts = Math.min(MAX_LIST_PARTS, intParam(query, "max-parts", MAX_LIST_PARTS));
        int marker = intParam(query, "part-number-marker", 0);
        List<UploadedPart> rest = storage.listParts(key, uploadId).parts().stream()
                .filter(part -> part.partNumber() > marker).toList();
        List<UploadedPart> page = rest.subList(0, Math.min(maxParts, rest.size()));
        // A page of no parts cannot advance the marker, so it never claims there is more.
        writeXml(response, S3Xml.listParts(properties.bucket(), key, uploadId, marker, maxParts, page,
                maxParts > 0 && page.size() < rest.size()));
    }

    /**
     * Conditions this server cannot honour are refused, not ignored: a client that asked not to
     * overwrite, or for the whole object to match a checksum, must not be told that it did.
     */
    private void completeUpload(String key, String uploadId, SigV4.Verified signed, HttpServletRequest request,
                                HttpServletResponse response) throws IOException {
        if (request.getHeader(HttpHeaders.IF_MATCH) != null || request.getHeader(HttpHeaders.IF_NONE_MATCH) != null) {
            throw S3Exception.notImplemented("A conditional CompleteMultipartUpload");
        }
        // On this request the header describes the assembled object, not the body.
        if (new ChecksumHeaders(request).present()) {
            throw S3Exception.notImplemented("A whole-object checksum on CompleteMultipartUpload");
        }
        CompleteMultipartUploadRequest parts = S3Xml.parseComplete(new ByteArrayInputStream(readXmlBody(signed, request)));
        int previous = 0;
        for (CompleteMultipartUploadRequest.Part part : parts.parts()) {
            if (part.partNumber() <= previous) {
                throw new S3Exception(400, "InvalidPartOrder", "The list of parts was not in ascending order. "
                        + "Parts must be ordered by part number.");
            }
            previous = part.partNumber();
        }
        String expectedSize = request.getHeader("x-amz-mp-object-size");
        if (expectedSize != null) {
            requireSize(key, uploadId, parts, expectedSize.strip());
        }
        ObjectMetadata object = storage.completeUpload(key, uploadId, parts);
        writeXml(response, S3Xml.completeMultipartUpload(request.getRequestURL().toString(), properties.bucket(), key,
                object.toSummary().s3Etag()));
    }

    /**
     * Checked before completing, yet safe against a part replaced in between: a replacement of
     * another size has another ETag, which storage refuses when it completes.
     */
    private void requireSize(String key, String uploadId, CompleteMultipartUploadRequest parts, String expected) {
        Set<Integer> listed = new HashSet<>();
        parts.parts().forEach(part -> listed.add(part.partNumber()));
        long size = storage.listParts(key, uploadId).parts().stream()
                .filter(part -> listed.contains(part.partNumber())).mapToLong(UploadedPart::size).sum();
        if (!expected.equals(Long.toString(size))) {
            throw S3Exception.invalidRequest("The provided 'x-amz-mp-object-size' header does not match what was computed.");
        }
    }

    private static S3Exception noSuchUpload() {
        return new S3Exception(404, "NoSuchUpload", "The specified multipart upload does not exist. The upload ID might "
                + "be invalid, or the multipart upload might have been aborted or completed.");
    }

    private void getObject(String key, HttpServletRequest request, HttpServletResponse response) {
        ObjectKeys.validate(key);
        String range = request.getHeader(HttpHeaders.RANGE);
        String ifRange = request.getHeader(HttpHeaders.IF_RANGE);
        boolean pinned = false;
        if (Preconditions.present(request)) {
            HttpHeaders current = storage.headers(key);
            if (Preconditions.evaluate(request, current, response)) {
                return;   // 304 written
            }
            // Pin the range to the version just checked: if the object is replaced before the body
            // is fetched, storage answers 200 instead of 206, and that is refused below rather than
            // served as a range of a different object.
            if (range != null && ifRange == null && current.getETag() != null) {
                ifRange = current.getETag();
                pinned = true;
            }
        }
        boolean rangePinned = pinned;
        storage.download(key, range, ifRange,
                (status, headers, body) -> {
                    if (status == 416) {
                        throw new S3Exception(416, "InvalidRange", "The requested range is not satisfiable.");
                    }
                    if (rangePinned && status == 200) {
                        throw new S3Exception(412, "PreconditionFailed",
                                "At least one of the pre-conditions you specified did not hold.");
                    }
                    response.setStatus(status);
                    objectHeaders(headers, response);
                    String contentRange = headers.getFirst(HttpHeaders.CONTENT_RANGE);
                    if (contentRange != null) {
                        response.setHeader(HttpHeaders.CONTENT_RANGE, contentRange);
                    }
                    OutputStream out = response.getOutputStream();
                    body.transferTo(out);
                    out.flush();
                });
    }

    private void headObject(String key, HttpServletRequest request, HttpServletResponse response) {
        ObjectKeys.validate(key);
        HttpHeaders headers = storage.headers(key);
        if (Preconditions.present(request) && Preconditions.evaluate(request, headers, response)) {
            return;
        }
        objectHeaders(headers, response);
        response.setStatus(200);
    }

    /**
     * {@code If-Match}, {@code If-None-Match}, {@code If-Modified-Since} and
     * {@code If-Unmodified-Since}, evaluated against the object's S3 ETag in RFC 9110's order. The
     * one that matters most is {@code If-Match} on a resumed download: without it, a client resuming
     * after the object was replaced would splice a range of the new object onto the old one.
     */
    static final class Preconditions {

        private Preconditions() {
        }

        static boolean present(HttpServletRequest request) {
            return request.getHeader(HttpHeaders.IF_MATCH) != null || request.getHeader(HttpHeaders.IF_NONE_MATCH) != null
                    || request.getHeader(HttpHeaders.IF_MODIFIED_SINCE) != null
                    || request.getHeader(HttpHeaders.IF_UNMODIFIED_SINCE) != null;
        }

        /**
         * @return true if a {@code 304} was written and the request is done
         * @throws S3Exception {@code 412 PreconditionFailed}
         */
        static boolean evaluate(HttpServletRequest request, HttpHeaders object, HttpServletResponse response) {
            String etag = s3Etag(object);
            long modified = object.getLastModified();
            String ifMatch = request.getHeader(HttpHeaders.IF_MATCH);
            String ifNoneMatch = request.getHeader(HttpHeaders.IF_NONE_MATCH);
            if (ifMatch != null ? !matches(ifMatch, etag)
                    : modifiedSince(request, HttpHeaders.IF_UNMODIFIED_SINCE, modified) == Boolean.TRUE) {
                throw new S3Exception(412, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold.");
            }
            if (ifNoneMatch != null ? matches(ifNoneMatch, etag)
                    : modifiedSince(request, HttpHeaders.IF_MODIFIED_SINCE, modified) == Boolean.FALSE) {
                response.setStatus(304);
                if (etag != null) {
                    response.setHeader(HttpHeaders.ETAG, etag);
                }
                String lastModified = object.getFirst(HttpHeaders.LAST_MODIFIED);
                if (lastModified != null) {
                    response.setHeader(HttpHeaders.LAST_MODIFIED, lastModified);
                }
                return true;
            }
            return false;
        }

        /** A list of entity tags, or "*"; a weak prefix is ignored, as S3 does. */
        private static boolean matches(String header, String etag) {
            for (String candidate : header.split(",")) {
                String tag = candidate.strip();
                if (tag.startsWith("W/")) {
                    tag = tag.substring(2);
                }
                if (tag.equals("*") || (etag != null && (tag.equals(etag) || ("\"" + tag + "\"").equals(etag)))) {
                    return true;
                }
            }
            return false;
        }

        /** Whether the object changed after the header's date; null if absent or unparseable (ignored). */
        private static Boolean modifiedSince(HttpServletRequest request, String header, long modified) {
            long since;
            try {
                since = request.getDateHeader(header);
            } catch (IllegalArgumentException e) {
                return null;
            }
            if (since < 0 || modified < 0) {
                return null;
            }
            return modified / 1000 > since / 1000;   // HTTP dates have one-second resolution
        }
    }

    /** The object's headers as S3 presents them: its ETag is the S3 one, not the native one. */
    private static void objectHeaders(HttpHeaders headers, HttpServletResponse response) {
        for (String name : List.of(HttpHeaders.CONTENT_TYPE, HttpHeaders.LAST_MODIFIED, HttpHeaders.ACCEPT_RANGES)) {
            String value = headers.getFirst(name);
            if (value != null) {
                response.setHeader(name, value);
            }
        }
        long length = headers.getContentLength();
        if (length >= 0) {
            response.setContentLengthLong(length);
        }
        String etag = s3Etag(headers);
        if (etag != null) {
            response.setHeader(HttpHeaders.ETAG, etag);
        }
    }

    /** {@code "<md5>"} or {@code "<md5>-<parts>"} when storage recorded one, else the native ETag without its prefix. */
    private static String s3Etag(HttpHeaders headers) {
        String md5 = headers.getFirst(InternalHeaders.CONTENT_MD5);
        if (md5 != null) {
            return "\"" + md5 + "\"";
        }
        String etag = headers.getETag();
        return etag == null ? null : etag.replace("sha256:", "");
    }

    /** S3 semantics: deleting a key that is not there succeeds. */
    private void deleteKey(String key) {
        ObjectKeys.validate(key);
        try {
            storage.delete(key);
        } catch (UpstreamProblemException e) {
            if (e.status().value() != 404) {
                throw e;
            }
        }
    }

    // --- request parsing ------------------------------------------------------------------------

    /** @param bucket null for the service (ListBuckets); @param key null for the bucket itself */
    private record Target(String bucket, String key) {
    }

    /**
     * Virtual-hosted style ({@code <bucket>.<host>/key}) when the Host header starts with the
     * bucket's name and a dot; path style ({@code <host>/<bucket>/key}) otherwise. A key keeps a
     * trailing slash: that is a folder marker.
     */
    private Target target(HttpServletRequest request) {
        String path = SigV4.percentDecode(request.getRequestURI());
        String host = orEmpty(request.getHeader("Host"));
        int colon = host.lastIndexOf(':');
        String hostName = (colon > 0 && host.indexOf(']') < colon ? host.substring(0, colon) : host).toLowerCase(Locale.ROOT);
        if (hostName.startsWith(properties.bucket() + ".")) {
            String key = path.length() > 1 ? path.substring(1) : null;
            return new Target(properties.bucket(), key);
        }
        if (path.equals("/") || path.isEmpty()) {
            return new Target(null, null);
        }
        String rest = path.substring(1);
        int slash = rest.indexOf('/');
        if (slash < 0) {
            return new Target(rest, null);
        }
        String key = rest.substring(slash + 1);
        return new Target(rest.substring(0, slash), key.isEmpty() ? null : key);
    }

    /** The query, decoded; a bare name ({@code ?location}) maps to an empty value. */
    private static Map<String, List<String>> query(String raw) {
        Map<String, List<String>> params = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) {
            return params;
        }
        for (String pair : raw.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String name = SigV4.percentDecode(eq < 0 ? pair : pair.substring(0, eq));
            String value = eq < 0 ? "" : SigV4.percentDecode(pair.substring(eq + 1));
            params.computeIfAbsent(name, n -> new ArrayList<>()).add(value);
        }
        return params;
    }

    private static void rejectSubresources(Map<String, List<String>> query, Set<String> unsupported, String what) {
        for (String name : query.keySet()) {
            if (unsupported.contains(name)) {
                throw S3Exception.notImplemented(what + " (?" + name + ")");
            }
        }
    }

    /** The {@code x-amz-checksum-*} headers of a request, at most one algorithm, as S3 allows. */
    private static final class ChecksumHeaders {
        private final String algorithm;
        private final String value;

        ChecksumHeaders(HttpServletRequest request) {
            String foundAlgorithm = null;
            String foundValue = null;
            for (String name : Collections.list(request.getHeaderNames())) {
                String algorithm = Checksums.algorithmOf(name);
                if (algorithm == null) {
                    continue;
                }
                if (foundAlgorithm != null && !foundAlgorithm.equals(algorithm)) {
                    throw S3Exception.invalidRequest("Expecting a single x-amz-checksum- header.");
                }
                foundAlgorithm = algorithm;
                foundValue = request.getHeader(name);
            }
            this.algorithm = foundAlgorithm;
            this.value = foundValue;
            if (algorithm != null) {
                Checksums.start(algorithm);   // refuses an unknown algorithm before the body is read
            }
        }

        boolean present() {
            return algorithm != null;
        }

        InputStream wrap(InputStream in) {
            return algorithm == null ? in : new ChecksumVerifyingInputStream(in, algorithm, value);
        }
    }

    // --- errors and responses -------------------------------------------------------------------

    /** Every failure becomes the S3 error a client expects for it. */
    private static S3Exception translate(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof S3Exception s3) {
                return s3;
            }
            if (t instanceof S3StreamException stream) {
                return stream.error();
            }
        }
        if (e instanceof InvalidObjectKeyException invalid) {
            return invalid.getMessage().contains("at most")
                    ? new S3Exception(400, "KeyTooLongError", invalid.getMessage())
                    : new S3Exception(400, "InvalidArgument", invalid.getMessage());
        }
        if (e instanceof UpstreamProblemException upstream) {
            return fromUpstream(upstream);
        }
        if (e instanceof ResourceAccessException) {
            return new S3Exception(503, "ServiceUnavailable", "Storage is unavailable.");
        }
        return new S3Exception(500, "InternalError", "We encountered an internal error. Please try again.");
    }

    private static S3Exception fromUpstream(UpstreamProblemException e) {
        String body = new String(e.body(), StandardCharsets.UTF_8);
        String title = group(PROBLEM_TITLE, body);
        String detail = group(PROBLEM_DETAIL, body);
        int status = e.status().value();
        if (status == 404 && "Upload not found".equals(title)) {
            return noSuchUpload();
        }
        if (status == 412) {
            return new S3Exception(412, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold.");
        }
        if (status == 400 && "Invalid part".equals(title)) {
            return new S3Exception(400, "InvalidPart", "One or more of the specified parts could not be found. The part "
                    + "might not have been uploaded, or the specified entity tag might not have matched the part's entity tag.");
        }
        if (status == 404) {
            return new S3Exception(404, "NoSuchKey", "The specified key does not exist.");
        }
        if (status == 400 && "Digest mismatch".equals(title)) {
            return "md5".equals(group(PROBLEM_ALGORITHM, body))
                    ? new S3Exception(400, "BadDigest", "The Content-MD5 you specified did not match what we received.")
                    : new S3Exception(400, "XAmzContentSHA256Mismatch",
                    "The provided 'x-amz-content-sha256' header does not match what was computed.");
        }
        if (status >= 400 && status < 500) {
            return new S3Exception(400, "InvalidArgument", detail != null ? detail : "Invalid request.");
        }
        return new S3Exception(500, "InternalError", "We encountered an internal error. Please try again.");
    }

    private static String group(Pattern pattern, String text) {
        Matcher m = pattern.matcher(text);
        return m.find() ? m.group(1) : null;
    }

    private static void writeXml(HttpServletResponse response, byte[] xml) throws IOException {
        response.setContentType("application/xml");
        response.setContentLength(xml.length);
        response.getOutputStream().write(xml);
    }

    private static String expectedMd5(String contentMd5Base64) {
        try {
            byte[] raw = Base64.getDecoder().decode(contentMd5Base64.strip());
            if (raw.length == 16) {
                return HexFormat.of().formatHex(raw);
            }
        } catch (IllegalArgumentException e) {
            // falls through
        }
        throw new S3Exception(400, "InvalidDigest", "The Content-MD5 you specified is not valid.");
    }

    private static String md5Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(java.security.MessageDigest.getInstance("MD5").digest(data));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is required by every Java platform", e);
        }
    }

    private static long parseLong(String value) {
        if (value == null) {
            return -1;
        }
        try {
            return Long.parseLong(value.strip());
        } catch (NumberFormatException e) {
            throw S3Exception.invalidRequest("x-amz-decoded-content-length must be a number.");
        }
    }

    /** @throws S3Exception if the parameter is present and not a non-negative integer */
    private static int intParam(Map<String, List<String>> query, String name, int absent) {
        String value = first(query, name);
        if (value == null) {
            return absent;
        }
        try {
            int parsed = Integer.parseInt(value);
            if (parsed >= 0) {
                return parsed;
            }
        } catch (NumberFormatException e) {
            // falls through
        }
        throw new S3Exception(400, "InvalidArgument", name + " must be a non-negative integer.");
    }

    private static String first(Map<String, List<String>> query, String name) {
        List<String> values = query.get(name);
        return values == null || values.isEmpty() ? null : values.getFirst();
    }

    private static String orEmpty(String value) {
        return value == null ? "" : value;
    }

    private static String emptyToNull(String value) {
        return value == null || value.isEmpty() ? null : value;
    }
}
