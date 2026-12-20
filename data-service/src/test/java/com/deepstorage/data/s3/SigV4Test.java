package com.deepstorage.data.s3;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checked against the worked examples in AWS's S3 SigV4 documentation, which use the documentation
 * key pair below. They are the independent reference: a verifier that agreed only with a signer
 * written alongside it could share its mistakes.
 */
class SigV4Test {

    static final String ACCESS_KEY = "AKIAIOSFODNN7EXAMPLE";
    static final String SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    static final Instant SIGNED_AT = Instant.parse("2013-05-24T00:00:00Z");
    private static final String SCOPE = "Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request";

    private final SigV4 sigV4 = new SigV4(ACCESS_KEY, SECRET_KEY, Duration.ofMinutes(15));

    private static MockHttpServletRequest awsGetObjectExample() {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/test.txt");
        request.addHeader("Host", "examplebucket.s3.amazonaws.com");
        request.addHeader("Range", "bytes=0-9");
        request.addHeader("x-amz-content-sha256", SigV4.EMPTY_SHA256);
        request.addHeader("x-amz-date", "20130524T000000Z");
        request.addHeader("Authorization", "AWS4-HMAC-SHA256 " + SCOPE
                + ",SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,"
                + "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41");
        return request;
    }

    @Test
    @DisplayName("AWS example: GET Object")
    void awsGetObject() {
        SigV4.Verified verified = sigV4.verify(awsGetObjectExample(), SIGNED_AT);
        assertEquals("20130524/us-east-1/s3/aws4_request", verified.scope());
    }

    @Test
    @DisplayName("AWS example: PUT Object, with a Date header signed and a '$' in the key, however it was sent")
    void awsPutObject() {
        for (String path : new String[]{"/test$file.text", "/test%24file.text"}) {
            MockHttpServletRequest request = new MockHttpServletRequest("PUT", path);
            request.addHeader("Host", "examplebucket.s3.amazonaws.com");
            request.addHeader("Date", "Fri, 24 May 2013 00:00:00 GMT");
            request.addHeader("x-amz-date", "20130524T000000Z");
            request.addHeader("x-amz-storage-class", "REDUCED_REDUNDANCY");
            request.addHeader("x-amz-content-sha256", "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072");
            request.addHeader("Authorization", "AWS4-HMAC-SHA256 " + SCOPE
                    + ",SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class,"
                    + "Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd");
            sigV4.verify(request, SIGNED_AT);
        }
    }

    @Test
    @DisplayName("AWS example: GET Bucket Lifecycle (a bare subresource in the query)")
    void awsGetLifecycle() {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/");
        request.setQueryString("lifecycle");
        request.addHeader("Host", "examplebucket.s3.amazonaws.com");
        request.addHeader("x-amz-date", "20130524T000000Z");
        request.addHeader("x-amz-content-sha256", SigV4.EMPTY_SHA256);
        request.addHeader("Authorization", "AWS4-HMAC-SHA256 " + SCOPE
                + ",SignedHeaders=host;x-amz-content-sha256;x-amz-date,"
                + "Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543");
        sigV4.verify(request, SIGNED_AT);
    }

    @Test
    @DisplayName("AWS example: GET Bucket (list objects), with the query out of canonical order")
    void awsListObjects() {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/");
        request.setQueryString("prefix=J&max-keys=2");
        request.addHeader("Host", "examplebucket.s3.amazonaws.com");
        request.addHeader("x-amz-date", "20130524T000000Z");
        request.addHeader("x-amz-content-sha256", SigV4.EMPTY_SHA256);
        request.addHeader("Authorization", "AWS4-HMAC-SHA256 " + SCOPE
                + ",SignedHeaders=host;x-amz-content-sha256;x-amz-date,"
                + "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7");
        sigV4.verify(request, SIGNED_AT);
    }

    @Test
    @DisplayName("a tampered header, a wrong signature, or another key is refused")
    void tampering() {
        MockHttpServletRequest changedRange = awsGetObjectExample();
        changedRange.removeHeader("Range");
        changedRange.addHeader("Range", "bytes=0-99");
        assertEquals("SignatureDoesNotMatch",
                assertThrows(S3Exception.class, () -> sigV4.verify(changedRange, SIGNED_AT)).code());

        SigV4 otherSecret = new SigV4(ACCESS_KEY, "another-secret", Duration.ofMinutes(15));
        assertEquals("SignatureDoesNotMatch",
                assertThrows(S3Exception.class, () -> otherSecret.verify(awsGetObjectExample(), SIGNED_AT)).code());

        SigV4 otherKey = new SigV4("AKIAOTHER", SECRET_KEY, Duration.ofMinutes(15));
        assertEquals("InvalidAccessKeyId",
                assertThrows(S3Exception.class, () -> otherKey.verify(awsGetObjectExample(), SIGNED_AT)).code());
    }

    @Test
    @DisplayName("a request outside the clock-skew window is refused, however well signed")
    void clockSkew() {
        assertEquals("RequestTimeTooSkewed", assertThrows(S3Exception.class,
                () -> sigV4.verify(awsGetObjectExample(), SIGNED_AT.plus(Duration.ofMinutes(16)))).code());
        sigV4.verify(awsGetObjectExample(), SIGNED_AT.minus(Duration.ofMinutes(14)));
    }

    @Test
    @DisplayName("unsigned, SigV2, presigned, and a missing x-amz-content-sha256 are each refused with a reason")
    void refusals() {
        MockHttpServletRequest anonymous = new MockHttpServletRequest("GET", "/");
        assertEquals("AccessDenied", assertThrows(S3Exception.class, () -> sigV4.verify(anonymous, SIGNED_AT)).code());

        MockHttpServletRequest v2 = new MockHttpServletRequest("GET", "/");
        v2.addHeader("Authorization", "AWS AKIAIOSFODNN7EXAMPLE:frJIUN8DYpKDtOLCwo//yllqDzg=");
        assertEquals("AccessDenied", assertThrows(S3Exception.class, () -> sigV4.verify(v2, SIGNED_AT)).code());

        MockHttpServletRequest presigned = new MockHttpServletRequest("GET", "/k");
        presigned.setQueryString("X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=abc");
        S3Exception thrown = assertThrows(S3Exception.class, () -> sigV4.verify(presigned, SIGNED_AT));
        assertEquals("AccessDenied", thrown.code());

        MockHttpServletRequest noPayloadHash = awsGetObjectExample();
        noPayloadHash.removeHeader("x-amz-content-sha256");
        assertEquals("InvalidRequest", assertThrows(S3Exception.class, () -> sigV4.verify(noPayloadHash, SIGNED_AT)).code());
    }

    @Test
    @DisplayName("canonical encoding: unreserved characters pass, everything else is %XX once, '+' is a plus")
    void canonicalEncoding() {
        assertEquals("/a%20b/c%2Bd/%E5%A0%B1~_-.", SigV4.canonicalUri("/a b/c+d/報~_-."));
        assertEquals("/a%20b", SigV4.canonicalUri("/a%20b"), "already-encoded input is decoded first, not encoded twice");
        assertEquals("/folder/", SigV4.canonicalUri("/folder/"));
        assertEquals("a=&b=2&b=3&c=%2F", SigV4.canonicalQuery("c=%2F&b=3&a&b=2"));
        assertEquals("S3Exception", assertThrows(S3Exception.class, () -> SigV4.percentDecode("%zz")).getClass().getSimpleName());
    }
}
