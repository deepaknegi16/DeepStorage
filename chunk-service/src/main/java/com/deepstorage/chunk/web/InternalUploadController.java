package com.deepstorage.chunk.web;

import com.deepstorage.chunk.service.MultipartUploadService;
import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.InternalHeaders;
import com.deepstorage.common.api.ListPartsResponse;
import com.deepstorage.common.api.MultipartUpload;
import com.deepstorage.common.api.ObjectKeys;
import com.deepstorage.common.api.ObjectMetadata;
import com.deepstorage.common.api.UploadedPart;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.io.InputStream;

/**
 * The internal multipart API. Every request names the key as well as the upload id, and an
 * upload is found only under the key it was created for. Internal like the rest of this service:
 * no authentication.
 */
@RestController
@RequestMapping("/internal/uploads")
class InternalUploadController {

    private final MultipartUploadService uploads;

    InternalUploadController(MultipartUploadService uploads) {
        this.uploads = uploads;
    }

    @PostMapping
    ResponseEntity<MultipartUpload> initiate(
            @RequestParam String key,
            @RequestHeader(value = InternalHeaders.OBJECT_CONTENT_TYPE, required = false) String objectContentType) {
        ObjectKeys.validate(key);
        return ResponseEntity.status(HttpStatus.CREATED).body(uploads.initiate(key, objectContentType));
    }

    /** Streams the body into storage as one part; nothing buffers it, as for a whole object. */
    @PutMapping("/{uploadId}/parts/{partNumber}")
    UploadedPart uploadPart(@PathVariable String uploadId, @PathVariable int partNumber,
                            @RequestParam String key,
                            @RequestHeader(value = InternalHeaders.EXPECTED_SHA256, required = false) String expectedSha256,
                            @RequestHeader(value = InternalHeaders.EXPECTED_MD5, required = false) String expectedMd5,
                            HttpServletRequest request) throws IOException {
        ObjectKeys.validate(key);
        try (InputStream body = request.getInputStream()) {
            return uploads.uploadPart(key, uploadId, partNumber, body, expectedSha256, expectedMd5);
        }
    }

    @GetMapping("/{uploadId}")
    ListPartsResponse listParts(@PathVariable String uploadId, @RequestParam String key) {
        ObjectKeys.validate(key);
        return uploads.listParts(key, uploadId);
    }

    @PostMapping("/{uploadId}/complete")
    ResponseEntity<ObjectMetadata> complete(@PathVariable String uploadId, @RequestParam String key,
                                            @RequestBody CompleteMultipartUploadRequest request) {
        ObjectKeys.validate(key);
        return ResponseEntity.status(HttpStatus.CREATED).body(uploads.complete(key, uploadId, request));
    }

    @DeleteMapping("/{uploadId}")
    ResponseEntity<Void> abort(@PathVariable String uploadId, @RequestParam String key) {
        ObjectKeys.validate(key);
        uploads.abort(key, uploadId);
        return ResponseEntity.noContent().build();
    }
}
