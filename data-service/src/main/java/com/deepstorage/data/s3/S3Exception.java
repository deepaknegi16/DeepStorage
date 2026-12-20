package com.deepstorage.data.s3;

/**
 * A request refused with an S3 error: the HTTP status and the {@code <Code>} S3 clients act on.
 * The codes are S3's own, because clients branch on them (a {@code NoSuchKey} is "absent", a
 * {@code SignatureDoesNotMatch} is "check your secret").
 */
class S3Exception extends RuntimeException {

    private final int status;
    private final String code;

    S3Exception(int status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    int status() {
        return status;
    }

    String code() {
        return code;
    }

    static S3Exception accessDenied(String message) {
        return new S3Exception(403, "AccessDenied", message);
    }

    static S3Exception signatureMismatch() {
        return new S3Exception(403, "SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided. "
                        + "Check your key and signing method.");
    }

    static S3Exception invalidRequest(String message) {
        return new S3Exception(400, "InvalidRequest", message);
    }

    static S3Exception notImplemented(String what) {
        return new S3Exception(501, "NotImplemented", what + " is not implemented by this server.");
    }
}
