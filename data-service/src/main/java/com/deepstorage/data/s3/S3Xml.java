package com.deepstorage.data.s3;

import com.deepstorage.common.api.CompleteMultipartUploadRequest;
import com.deepstorage.common.api.ObjectSummary;
import com.deepstorage.common.api.UploadedPart;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.XMLStreamWriter;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * The S3 XML documents this server reads and writes. Written with StAX, which escapes every value,
 * so a key containing {@code <} or {@code &} cannot break the document.
 */
final class S3Xml {

    static final String NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/";
    private static final DateTimeFormatter ISO_MILLIS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private static final XMLOutputFactory OUTPUT = XMLOutputFactory.newFactory();
    private static final XMLInputFactory INPUT = newSafeInputFactory();
    static final String OWNER = "deepstorage";

    private S3Xml() {
    }

    /** No DTDs and no external entities: a request body must not make this server fetch or expand anything. */
    private static XMLInputFactory newSafeInputFactory() {
        XMLInputFactory factory = XMLInputFactory.newFactory();
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        factory.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, false);
        return factory;
    }

    @FunctionalInterface
    interface Body {
        void write(XMLStreamWriter xml) throws XMLStreamException;
    }

    static byte[] document(String root, Body body) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(512);
        write(bytes, root, body);
        return bytes.toByteArray();
    }

    static void write(OutputStream out, String root, Body body) {
        try {
            XMLStreamWriter xml = OUTPUT.createXMLStreamWriter(out, "UTF-8");
            xml.writeStartDocument("UTF-8", "1.0");
            xml.writeStartElement(root);
            xml.writeDefaultNamespace(NAMESPACE);
            body.write(xml);
            xml.writeEndElement();
            xml.writeEndDocument();
            xml.flush();
            xml.close();
        } catch (XMLStreamException e) {
            throw new IllegalStateException("writing " + root + " failed", e);
        }
    }

    static void element(XMLStreamWriter xml, String name, Object value) throws XMLStreamException {
        xml.writeStartElement(name);
        if (value != null) {
            xml.writeCharacters(String.valueOf(value));
        }
        xml.writeEndElement();
    }

    static String timestamp(Instant at) {
        return ISO_MILLIS.format(at);
    }

    static byte[] error(String code, String message, String resource, String requestId) {
        // S3's <Error> has no namespace.
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(256);
        try {
            XMLStreamWriter xml = OUTPUT.createXMLStreamWriter(bytes, "UTF-8");
            xml.writeStartDocument("UTF-8", "1.0");
            xml.writeStartElement("Error");
            element(xml, "Code", code);
            element(xml, "Message", message);
            element(xml, "Resource", resource);
            element(xml, "RequestId", requestId);
            xml.writeEndElement();
            xml.writeEndDocument();
            xml.close();
        } catch (XMLStreamException e) {
            throw new IllegalStateException("writing an error failed", e);
        }
        return bytes.toByteArray();
    }

    static byte[] listBuckets(String bucket, Instant created) {
        return document("ListAllMyBucketsResult", xml -> {
            xml.writeStartElement("Owner");
            element(xml, "ID", OWNER);
            element(xml, "DisplayName", OWNER);
            xml.writeEndElement();
            xml.writeStartElement("Buckets");
            xml.writeStartElement("Bucket");
            element(xml, "Name", bucket);
            element(xml, "CreationDate", timestamp(created));
            xml.writeEndElement();
            xml.writeEndElement();
        });
    }

    /** Empty for us-east-1, as S3 reports it. */
    static byte[] location(String region) {
        return document("LocationConstraint", xml -> {
            if (!region.equals("us-east-1")) {
                xml.writeCharacters(region);
            }
        });
    }

    static byte[] versioning() {
        return document("VersioningConfiguration", xml -> { });
    }

    /**
     * A page of a listing, as ListObjects (v1) or ListObjectsV2 renders it.
     *
     * @param urlEncode {@code encoding-type=url}: keys and prefixes are form-encoded, which is
     *                  what AWS SDKs decode them with
     */
    record Listing(String bucket, String prefix, String delimiter, int maxKeys, boolean urlEncode,
                   List<ObjectSummary> objects, List<String> commonPrefixes, boolean truncated) {
    }

    static byte[] listObjectsV1(Listing page, String marker, String nextMarker) {
        UnaryOperator<String> enc = encoder(page.urlEncode());
        return document("ListBucketResult", xml -> {
            element(xml, "Name", page.bucket());
            element(xml, "Prefix", enc.apply(page.prefix()));
            element(xml, "Marker", enc.apply(marker == null ? "" : marker));
            element(xml, "MaxKeys", page.maxKeys());
            if (page.delimiter() != null) {
                element(xml, "Delimiter", enc.apply(page.delimiter()));
            }
            if (page.urlEncode()) {
                element(xml, "EncodingType", "url");
            }
            element(xml, "IsTruncated", page.truncated());
            if (nextMarker != null) {
                element(xml, "NextMarker", enc.apply(nextMarker));
            }
            entries(xml, page, enc);
        });
    }

    static byte[] listObjectsV2(Listing page, String continuationToken, String nextToken, String startAfter) {
        UnaryOperator<String> enc = encoder(page.urlEncode());
        return document("ListBucketResult", xml -> {
            element(xml, "Name", page.bucket());
            element(xml, "Prefix", enc.apply(page.prefix()));
            element(xml, "MaxKeys", page.maxKeys());
            element(xml, "KeyCount", page.objects().size() + page.commonPrefixes().size());
            if (page.delimiter() != null) {
                element(xml, "Delimiter", enc.apply(page.delimiter()));
            }
            if (page.urlEncode()) {
                element(xml, "EncodingType", "url");
            }
            element(xml, "IsTruncated", page.truncated());
            if (continuationToken != null) {
                element(xml, "ContinuationToken", continuationToken);
            }
            if (nextToken != null) {
                element(xml, "NextContinuationToken", nextToken);
            }
            if (startAfter != null) {
                element(xml, "StartAfter", enc.apply(startAfter));
            }
            entries(xml, page, enc);
        });
    }

    private static void entries(XMLStreamWriter xml, Listing page, UnaryOperator<String> enc) throws XMLStreamException {
        for (ObjectSummary object : page.objects()) {
            xml.writeStartElement("Contents");
            element(xml, "Key", enc.apply(object.key()));
            element(xml, "LastModified", timestamp(object.createdAt()));
            element(xml, "ETag", object.s3Etag());
            element(xml, "Size", object.size());
            element(xml, "StorageClass", "STANDARD");
            xml.writeEndElement();
        }
        for (String prefix : page.commonPrefixes()) {
            xml.writeStartElement("CommonPrefixes");
            element(xml, "Prefix", enc.apply(prefix));
            xml.writeEndElement();
        }
    }

    private static UnaryOperator<String> encoder(boolean urlEncode) {
        return urlEncode ? value -> URLEncoder.encode(value, StandardCharsets.UTF_8) : value -> value;
    }

    /** One {@code <Object>} of a DeleteObjects request. */
    record DeleteRequest(List<String> keys, boolean quiet) {
    }

    /** At most 1000 keys, as in S3. */
    static DeleteRequest parseDelete(InputStream in) {
        List<String> keys = new ArrayList<>();
        boolean quiet = false;
        try {
            XMLStreamReader xml = INPUT.createXMLStreamReader(in);
            String current = null;
            while (xml.hasNext()) {
                int event = xml.next();
                if (event == XMLStreamConstants.DTD) {
                    throw new S3Exception(400, "MalformedXML", "DTDs are not allowed.");
                }
                if (event == XMLStreamConstants.START_ELEMENT) {
                    current = xml.getLocalName();
                    if (current.equals("Key")) {
                        keys.add(xml.getElementText());
                        current = null;
                    } else if (current.equals("Quiet")) {
                        quiet = Boolean.parseBoolean(xml.getElementText().strip());
                        current = null;
                    }
                }
            }
        } catch (XMLStreamException e) {
            throw new S3Exception(400, "MalformedXML", "The XML you provided was not well-formed.");
        }
        if (keys.isEmpty() || keys.size() > 1000) {
            throw new S3Exception(400, "MalformedXML", "A delete request names 1 to 1000 keys, not " + keys.size() + ".");
        }
        return new DeleteRequest(keys, quiet);
    }

    // --- multipart uploads --------------------------------------------------------------------

    static byte[] initiateMultipartUpload(String bucket, String key, String uploadId) {
        return document("InitiateMultipartUploadResult", xml -> {
            element(xml, "Bucket", bucket);
            element(xml, "Key", key);
            element(xml, "UploadId", uploadId);
        });
    }

    /** @param parts the page: the stored parts after {@code marker}, at most {@code maxParts} of them */
    static byte[] listParts(String bucket, String key, String uploadId, int marker, int maxParts,
                            List<UploadedPart> parts, boolean truncated) {
        return document("ListPartsResult", xml -> {
            element(xml, "Bucket", bucket);
            element(xml, "Key", key);
            element(xml, "UploadId", uploadId);
            for (String who : List.of("Initiator", "Owner")) {
                xml.writeStartElement(who);
                element(xml, "ID", OWNER);
                element(xml, "DisplayName", OWNER);
                xml.writeEndElement();
            }
            element(xml, "StorageClass", "STANDARD");
            element(xml, "PartNumberMarker", marker);
            element(xml, "NextPartNumberMarker", parts.isEmpty() ? marker : parts.getLast().partNumber());
            element(xml, "MaxParts", maxParts);
            element(xml, "IsTruncated", truncated);
            for (UploadedPart part : parts) {
                xml.writeStartElement("Part");
                element(xml, "PartNumber", part.partNumber());
                element(xml, "LastModified", timestamp(part.createdAt()));
                element(xml, "ETag", part.s3Etag());
                element(xml, "Size", part.size());
                xml.writeEndElement();
            }
        });
    }

    static byte[] completeMultipartUpload(String location, String bucket, String key, String etag) {
        return document("CompleteMultipartUploadResult", xml -> {
            element(xml, "Location", location);
            element(xml, "Bucket", bucket);
            element(xml, "Key", key);
            element(xml, "ETag", etag);
        });
    }

    /**
     * The part list of a CompleteMultipartUpload request. Per-part checksums in it are not read: each
     * part was checked against its checksum when it was uploaded, and the ETag names those bytes.
     */
    static CompleteMultipartUploadRequest parseComplete(InputStream in) {
        List<CompleteMultipartUploadRequest.Part> parts = new ArrayList<>();
        try {
            XMLStreamReader xml = INPUT.createXMLStreamReader(in);
            String number = null;
            String etag = null;
            while (xml.hasNext()) {
                int event = xml.next();
                if (event == XMLStreamConstants.DTD) {
                    throw new S3Exception(400, "MalformedXML", "DTDs are not allowed.");
                }
                if (event == XMLStreamConstants.START_ELEMENT) {
                    switch (xml.getLocalName()) {
                        case "Part" -> {
                            number = null;
                            etag = null;
                        }
                        case "PartNumber" -> number = xml.getElementText().strip();
                        case "ETag" -> etag = xml.getElementText().strip();
                        default -> { }
                    }
                } else if (event == XMLStreamConstants.END_ELEMENT && xml.getLocalName().equals("Part")) {
                    if (number == null || etag == null) {
                        throw new S3Exception(400, "MalformedXML", "Every Part needs a PartNumber and an ETag.");
                    }
                    parts.add(new CompleteMultipartUploadRequest.Part(Integer.parseInt(number), etag));
                }
            }
        } catch (XMLStreamException e) {
            throw new S3Exception(400, "MalformedXML", "The XML you provided was not well-formed.");
        } catch (NumberFormatException e) {
            throw new S3Exception(400, "MalformedXML", "A PartNumber must be an integer.");
        }
        if (parts.isEmpty()) {
            throw new S3Exception(400, "MalformedXML", "A completion must list at least one part.");
        }
        return new CompleteMultipartUploadRequest(parts);
    }

    record DeleteFailure(String key, String code, String message) {
    }

    static byte[] deleteResult(List<String> deleted, List<DeleteFailure> failures) {
        return document("DeleteResult", xml -> {
            for (String key : deleted) {
                xml.writeStartElement("Deleted");
                element(xml, "Key", key);
                xml.writeEndElement();
            }
            for (DeleteFailure failure : failures) {
                xml.writeStartElement("Error");
                element(xml, "Key", failure.key());
                element(xml, "Code", failure.code());
                element(xml, "Message", failure.message());
                xml.writeEndElement();
            }
        });
    }
}
