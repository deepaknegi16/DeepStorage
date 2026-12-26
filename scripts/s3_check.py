"""
End-to-end checks of the S3-compatible API with boto3, the AWS SDK for Python: real SigV4
signing, real XML parsing, real paginators. Run through scripts/s3.sh, which provides boto3.

    s3_check.py <s3-endpoint> <native-endpoint> <access-key> <secret-key> <bucket>
"""
import base64, hashlib, http.client, os, sys, tempfile, urllib.parse, warnings, zlib

warnings.filterwarnings("ignore")
import boto3, botocore
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from boto3.s3.transfer import TransferConfig
from concurrent.futures import ThreadPoolExecutor

S3, NATIVE, AK, SK, BUCKET = sys.argv[1:6]
MIB = 1024 * 1024
passed = failed = 0


def check(name, actual, expected):
    global passed, failed
    if actual == expected:
        passed += 1
        print(f"  \033[32mok\033[0m   {name}")
    else:
        failed += 1
        print(f"  \033[31mFAIL\033[0m {name} (expected {expected!r}, got {actual!r})")


def section(title):
    print(f"\n\033[1m{title}\033[0m")


def client(secret=SK, **s3cfg):
    cfg = {"addressing_style": "path"}
    cfg.update(s3cfg)
    return boto3.client("s3", endpoint_url=S3, aws_access_key_id=AK, aws_secret_access_key=secret,
                        region_name="us-east-1", config=Config(s3=cfg, retries={"max_attempts": 1}))


def code(f):
    try:
        f()
        return "ok"
    except botocore.exceptions.ClientError as e:
        return e.response["Error"]["Code"]
    except boto3.exceptions.S3UploadFailedError as e:
        return "upload failed: " + str(e).split("(")[1].split(")")[0]


s3 = client()


def exists(key):
    return code(lambda: s3.head_object(Bucket=BUCKET, Key=key)) == "ok"


def md5(data):
    return hashlib.md5(data).hexdigest()


section("service and bucket")
check("ListBuckets shows the one bucket", [b["Name"] for b in s3.list_buckets()["Buckets"]], [BUCKET])
check("HeadBucket", code(lambda: s3.head_bucket(Bucket=BUCKET)), "ok")
check("GetBucketLocation", s3.get_bucket_location(Bucket=BUCKET)["LocationConstraint"], None)
check("another bucket is NoSuchBucket", code(lambda: s3.list_objects_v2(Bucket="nope-" + BUCKET)), "NoSuchBucket")
check("a wrong secret is SignatureDoesNotMatch", code(lambda: client("wrong").list_buckets()), "SignatureDoesNotMatch")

section("objects")
body = os.urandom(3 * 1024 * 1024 + 17)
key = "s3check/a+b c&d=é.bin"
put = s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/x-test")
check("PUT returns the MD5 as ETag", put["ETag"], f'"{md5(body)}"')
got = s3.get_object(Bucket=BUCKET, Key=key)
check("GET is byte-identical (key with + space & = é)", got["Body"].read() == body, True)
check("GET keeps the content type", got["ContentType"], "application/x-test")
check("GET ETag is the MD5", got["ETag"], f'"{md5(body)}"')
check("a range is exact", s3.get_object(Bucket=BUCKET, Key=key, Range="bytes=1000-1999")["Body"].read(), body[1000:2000])
check("a resumed range with a matching If-Match", s3.get_object(Bucket=BUCKET, Key=key, Range="bytes=10-19",
      IfMatch=f'"{md5(body)}"')["Body"].read(), body[10:20])
check("If-Match against a replaced object is PreconditionFailed",
      code(lambda: s3.get_object(Bucket=BUCKET, Key=key, Range="bytes=10-19", IfMatch=f'"{md5(b"old")}"')), "PreconditionFailed")
check("If-None-Match on the current ETag is 304", code(lambda: s3.get_object(Bucket=BUCKET, Key=key, IfNoneMatch=f'"{md5(body)}"')), "304")
check("HEAD honours If-Match too", code(lambda: s3.head_object(Bucket=BUCKET, Key=key, IfMatch='"nope"')), "412")
check("a range past the end is InvalidRange", code(lambda: s3.get_object(Bucket=BUCKET, Key=key, Range=f"bytes={len(body)}-")), "InvalidRange")
head = s3.head_object(Bucket=BUCKET, Key=key)
check("HEAD reports size and ETag", (head["ContentLength"], head["ETag"]), (len(body), f'"{md5(body)}"'))
check("a missing key is 404 on HEAD", code(lambda: s3.head_object(Bucket=BUCKET, Key="s3check/missing")), "404")
check("and NoSuchKey on GET", code(lambda: s3.get_object(Bucket=BUCKET, Key="s3check/missing")), "NoSuchKey")
check("an empty object", (s3.put_object(Bucket=BUCKET, Key="s3check/empty", Body=b"")["ETag"],
                          s3.get_object(Bucket=BUCKET, Key="s3check/empty")["Body"].read()), (f'"{md5(b"")}"', b""))
check("a folder marker can be created", code(lambda: s3.put_object(Bucket=BUCKET, Key="s3check/folder/", Body=b"")), "ok")

section("conditional PutObject")
ck = "s3check/conditional"
v1 = s3.put_object(Bucket=BUCKET, Key=ck, Body=b"one", IfNoneMatch="*")["ETag"]
check("IfNoneMatch=* creates a new key", v1, f'"{md5(b"one")}"')
check("and refuses an existing one", code(lambda: s3.put_object(Bucket=BUCKET, Key=ck, Body=os.urandom(20 * MIB), IfNoneMatch="*")), "PreconditionFailed")
check("which is unchanged", s3.get_object(Bucket=BUCKET, Key=ck)["Body"].read(), b"one")
check("IfMatch on the current ETag replaces", code(lambda: s3.put_object(Bucket=BUCKET, Key=ck, Body=b"two", IfMatch=v1)), "ok")
check("IfMatch on a stale ETag is refused", code(lambda: s3.put_object(Bucket=BUCKET, Key=ck, Body=b"three", IfMatch=v1)), "PreconditionFailed")
check("IfMatch with no object is NoSuchKey", code(lambda: s3.put_object(Bucket=BUCKET, Key=ck + "-none", Body=b"x", IfMatch=v1)), "NoSuchKey")
with ThreadPoolExecutor(8) as pool:
    results = list(pool.map(lambda i: code(lambda: s3.put_object(Bucket=BUCKET, Key=ck + "-race",
                                                                 Body=os.urandom(MIB), IfNoneMatch="*")), range(8)))
check("of 8 concurrent creates exactly one wins", sorted(results), ["PreconditionFailed"] * 7 + ["ok"])

section("the native API sees the same store")
conn = http.client.HTTPConnection(urllib.parse.urlparse(NATIVE).netloc)
conn.request("GET", "/objects/" + urllib.parse.quote(key))
r = conn.getresponse()
check("an S3 upload reads back through /objects", (r.status, hashlib.sha256(r.read()).hexdigest()),
      (200, hashlib.sha256(body).hexdigest()))
native_body = b"stored natively"
conn.request("PUT", "/objects/s3check/native.txt", body=native_body, headers={"Content-Type": "text/plain"})
conn.getresponse().read()
check("a native upload reads back through S3", s3.get_object(Bucket=BUCKET, Key="s3check/native.txt")["Body"].read(), native_body)

section("payload modes and integrity")
check("UNSIGNED-PAYLOAD upload", code(lambda: client(payload_signing_enabled=False).put_object(Bucket=BUCKET, Key="s3check/unsigned", Body=b"u")), "ok")
check("a wrong CRC32 header is BadDigest", code(lambda: s3.put_object(Bucket=BUCKET, Key="s3check/badcrc", Body=b"x" * 5000, ChecksumCRC32="AAAAAA==")), "BadDigest")
check("and stores nothing", exists("s3check/badcrc"), False)
check("a right CRC32 header is accepted", code(lambda: s3.put_object(Bucket=BUCKET, Key="s3check/goodcrc", Body=b"x" * 5000,
      ChecksumCRC32=base64.b64encode(zlib.crc32(b"x" * 5000).to_bytes(4, "big")).decode())), "ok")
wrong_md5 = base64.b64encode(hashlib.md5(b"other").digest()).decode()
check("a wrong Content-MD5 is BadDigest", code(lambda: s3.put_object(Bucket=BUCKET, Key="s3check/badmd5", Body=b"abc", ContentMD5=wrong_md5)), "BadDigest")
check("and stores nothing", exists("s3check/badmd5"), False)


def raw_put(key, framed, content_sha, extra, sign_with_botocore, tamper=None):
    """PUTs a hand-framed aws-chunked body. Headers are signed by botocore's own SigV4 signer when it
    supports the mode; for signed chunks (which botocore never sends) by this script."""
    url = f"{S3}/{BUCKET}/{urllib.parse.quote(key)}"
    headers = {"Content-Encoding": "aws-chunked", **extra}
    request = AWSRequest(method="PUT", url=url, data=b"", headers=headers)
    if sign_with_botocore:
        request.context["checksum"] = {"request_algorithm": {"in": "trailer", "algorithm": "crc32",
                                                             "name": "x-amz-checksum-crc32"}}
        S3SigV4Auth(Credentials(AK, SK), "s3", "us-east-1").add_auth(request)
        body = framed(None)
    else:
        body, signature = None, None
        request.headers["X-Amz-Content-SHA256"] = content_sha
        auth = S3SigV4Auth(Credentials(AK, SK), "s3", "us-east-1")
        auth._modify_request_before_signing = lambda r: r.headers.__setitem__(
            "X-Amz-Date", __import__("datetime").datetime.utcnow().strftime("%Y%m%dT%H%M%SZ"))
        auth.payload = lambda r: content_sha
        auth.add_auth(request)
        seed = request.headers["Authorization"].split("Signature=")[1]
        body = framed((auth, request, seed))
    if tamper:
        body = tamper(body)
    request.headers["Content-Length"] = str(len(body))
    parsed = urllib.parse.urlparse(url)
    c = http.client.HTTPConnection(parsed.netloc)
    c.request("PUT", parsed.path, body=body, headers=dict(request.headers.items()))
    r = c.getresponse()
    return r.status, r.read().decode()


data = os.urandom(200_000)
crc = base64.b64encode(zlib.crc32(data).to_bytes(4, "big")).decode()


def unsigned_trailer(_):
    out = b""
    for i in range(0, len(data), 64 * 1024):
        part = data[i:i + 64 * 1024]
        out += f"{len(part):x}\r\n".encode() + part + b"\r\n"
    return out + f"0\r\nx-amz-checksum-crc32:{crc}\r\n\r\n".encode()


trailer_headers = {"x-amz-trailer": "x-amz-checksum-crc32", "x-amz-decoded-content-length": str(len(data))}
status, _ = raw_put("s3check/trailer.bin", unsigned_trailer, None, trailer_headers, True)
check("STREAMING-UNSIGNED-PAYLOAD-TRAILER, signed by botocore", status, 200)
check("decodes to the right bytes", s3.get_object(Bucket=BUCKET, Key="s3check/trailer.bin")["Body"].read() == data, True)
status, text = raw_put("s3check/trailer-bad.bin", unsigned_trailer, None, trailer_headers, True,
                       tamper=lambda b: b.replace(crc.encode(), b"AAAAAA=="))
check("a wrong trailer checksum is refused", (status, "<Code>BadDigest</Code>" in text), (400, True))
check("and stores nothing", exists("s3check/trailer-bad.bin"), False)


def signed_chunks(ctx):
    auth, request, seed = ctx
    amz_date = request.headers["X-Amz-Date"]
    scope = f"{amz_date[:8]}/us-east-1/s3/aws4_request"
    key = auth._derive_signing_key(request) if hasattr(auth, "_derive_signing_key") else None
    import hmac
    k = ("AWS4" + SK).encode()
    for part in (amz_date[:8], "us-east-1", "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    previous, out = seed, b""
    chunks = [data[i:i + 64 * 1024] for i in range(0, len(data), 64 * 1024)] + [b""]
    for part in chunks:
        sts = "\n".join(["AWS4-HMAC-SHA256-PAYLOAD", amz_date, scope, previous,
                         hashlib.sha256(b"").hexdigest(), hashlib.sha256(part).hexdigest()])
        previous = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
        out += f"{len(part):x};chunk-signature={previous}\r\n".encode() + part + b"\r\n"
    return out


signed_headers = {"x-amz-decoded-content-length": str(len(data))}
status, text = raw_put("s3check/signed.bin", signed_chunks, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", signed_headers, False)
check("STREAMING-AWS4-HMAC-SHA256-PAYLOAD (signed chunks)", status, 200)
check("decodes to the right bytes", s3.get_object(Bucket=BUCKET, Key="s3check/signed.bin")["Body"].read() == data, True)


def flip_last_chunk(b):
    i = len(b) - 200   # inside the last data chunk, after every signature but the last two
    return b[:i] + bytes([b[i] ^ 1]) + b[i + 1:]


status, text = raw_put("s3check/signed-bad.bin", signed_chunks, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", signed_headers,
                       False, tamper=flip_last_chunk)
check("a flipped byte in the last chunk is SignatureDoesNotMatch", (status, "SignatureDoesNotMatch" in text), (403, True))
check("and stores nothing, although every byte had reached storage", exists("s3check/signed-bad.bin"), False)

section("listing")
for i in range(7):
    s3.put_object(Bucket=BUCKET, Key=f"s3check/page/{i}.txt", Body=b"p")
s3.put_object(Bucket=BUCKET, Key="s3check/page/sub/deep.txt", Body=b"d")
v2 = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="s3check/page/",
      PaginationConfig={"PageSize": 3}) for o in p.get("Contents", [])]
check("ListObjectsV2 pages through every key in order", (len(v2), v2 == sorted(v2)), (8, True))
v1 = [o["Key"] for p in s3.get_paginator("list_objects").paginate(Bucket=BUCKET, Prefix="s3check/page/",
      PaginationConfig={"PageSize": 3}) for o in p.get("Contents", [])]
check("ListObjects (v1) pages through every key", len(v1), 8)
root = s3.list_objects_v2(Bucket=BUCKET, Prefix="s3check/", Delimiter="/")
check("a delimiter shows folders", sorted(c["Prefix"] for c in root.get("CommonPrefixes", [])), ["s3check/folder/", "s3check/page/"])
folders = [p.get("CommonPrefixes", []) for p in s3.get_paginator("list_objects_v2").paginate(
    Bucket=BUCKET, Prefix="s3check/page/", Delimiter="/", PaginationConfig={"PageSize": 2})]
check("paging with a delimiter returns the subfolder exactly once", sum(len(f) for f in folders), 1)
check("keys come back decoded (encoding-type=url round trip)", key in [o["Key"] for o in root.get("Contents", [])] or
      key in [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="s3check/a")["Contents"]], True)

section("what is not implemented says so")
check("CopyObject is NotImplemented", code(lambda: s3.copy_object(Bucket=BUCKET, Key="s3check/copy", CopySource=f"{BUCKET}/{key}")), "NotImplemented")
check("and creates nothing", exists("s3check/copy"), False)
big = os.urandom(20 * 1024 * 1024)
path = os.path.join(tempfile.mkdtemp(), "big.bin")
open(path, "wb").write(big)
mp = "s3check/multi part+é.bin"
check("UploadPartCopy is NotImplemented", code(lambda: s3.upload_part_copy(Bucket=BUCKET, Key=mp, UploadId="0" * 32,
      PartNumber=1, CopySource=f"{BUCKET}/{key}")), "NotImplemented")

section("multipart upload")


def composite(*parts):
    return f'"{md5(b"".join(hashlib.md5(p).digest() for p in parts))}-{len(parts)}"'


check("upload_file with default settings uses multipart", code(lambda: s3.upload_file(path, BUCKET, mp,
      ExtraArgs={"ContentType": "video/mp4"})), "ok")
head = s3.head_object(Bucket=BUCKET, Key=mp)
check("the ETag is S3's composite of 8 MiB parts", head["ETag"], composite(big[:8 * MIB], big[8 * MIB:16 * MIB], big[16 * MIB:]))
check("size and content type", (head["ContentLength"], head["ContentType"]), (len(big), "video/mp4"))
check("the listing shows the same ETag", [o["ETag"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=mp)["Contents"]], [head["ETag"]])
back = path + ".back"
s3.download_file(BUCKET, mp, back)
check("download_file (parallel ranges) is byte-identical", open(back, "rb").read() == big, True)
check("a range across a part boundary, pinned by the ETag", s3.get_object(Bucket=BUCKET, Key=mp, IfMatch=head["ETag"],
      Range=f"bytes={8 * MIB - 5}-{8 * MIB + 4}")["Body"].read(), big[8 * MIB - 5:8 * MIB + 5])
check("with signed payloads over an existing key", code(lambda: client(payload_signing_enabled=True).upload_file(path, BUCKET, mp)), "ok")
check("raising the multipart threshold still sends one PutObject", (code(lambda: s3.upload_file(path, BUCKET, "s3check/single.bin",
      Config=TransferConfig(multipart_threshold=5 * 1024 ** 3))), s3.head_object(Bucket=BUCKET, Key="s3check/single.bin")["ETag"]),
      ("ok", f'"{md5(big)}"'))

mk = "s3check/manual.bin"
p1, p2, p3 = big[:5 * MIB], big[5 * MIB:10 * MIB], b"tail"
up = s3.create_multipart_upload(Bucket=BUCKET, Key=mk)["UploadId"]
part_args = dict(Bucket=BUCKET, Key=mk, UploadId=up)
e3 = s3.upload_part(**part_args, PartNumber=3, Body=p3)["ETag"]
e1 = s3.upload_part(**part_args, PartNumber=1, Body=p1, ContentMD5=base64.b64encode(hashlib.md5(p1).digest()).decode())["ETag"]
stale = s3.upload_part(**part_args, PartNumber=2, Body=b"first try")["ETag"]
e2 = s3.upload_part(**part_args, PartNumber=2, Body=p2)["ETag"]
check("a part's ETag is its MD5", (e1, e2, e3), tuple(f'"{md5(p)}"' for p in (p1, p2, p3)))
check("a part with a wrong Content-MD5 is BadDigest", code(lambda: s3.upload_part(**part_args, PartNumber=4, Body=b"abc", ContentMD5=wrong_md5)), "BadDigest")
check("a part with a wrong CRC32 is BadDigest", code(lambda: s3.upload_part(**part_args, PartNumber=4, Body=b"x" * 5000, ChecksumCRC32="AAAAAA==")), "BadDigest")
listed = [(p["PartNumber"], p["Size"], p["ETag"]) for page in s3.get_paginator("list_parts").paginate(
    **part_args, PaginationConfig={"PageSize": 2}) for p in page.get("Parts", [])]
check("ListParts pages through exactly the good parts", listed, [(1, len(p1), e1), (2, len(p2), e2), (3, len(p3), e3)])
check("nothing is visible before completion", exists(mk), False)


def finish(*parts, **more):
    return s3.complete_multipart_upload(**part_args, **more, MultipartUpload={"Parts": [
        {"PartNumber": n, "ETag": e} for n, e in parts]})


check("a replaced part's ETag is InvalidPart", code(lambda: finish((1, e1), (2, stale), (3, e3))), "InvalidPart")
check("a part never uploaded is InvalidPart", code(lambda: finish((1, e1), (7, e2))), "InvalidPart")
check("parts out of order are InvalidPartOrder", code(lambda: finish((2, e2), (1, e1))), "InvalidPartOrder")
check("the upload survives those and completes", finish((1, e1), (2, e2), (3, e3))["ETag"], composite(p1, p2, p3))
check("byte-identical", s3.get_object(Bucket=BUCKET, Key=mk)["Body"].read() == p1 + p2 + p3, True)
check("a completed upload is NoSuchUpload", code(lambda: s3.list_parts(**part_args)), "NoSuchUpload")

part_args["UploadId"] = s3.create_multipart_upload(Bucket=BUCKET, Key=mk)["UploadId"]
s3.upload_part(**part_args, PartNumber=1, Body=p2)
check("AbortMultipartUpload", code(lambda: s3.abort_multipart_upload(**part_args)), "ok")
check("a large part to an aborted upload is NoSuchUpload", code(lambda: s3.upload_part(**part_args, PartNumber=2, Body=big)), "NoSuchUpload")
check("aborting left the object alone", s3.head_object(Bucket=BUCKET, Key=mk)["ETag"], composite(p1, p2, p3))

section("delete")
keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="s3check/")
        for o in p.get("Contents", [])]
result = s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in keys] + [{"Key": "s3check/never"}]})
check("DeleteObjects deletes every key, a missing one included", (len(result.get("Deleted", [])), result.get("Errors")), (len(keys) + 1, None))
check("DeleteObject of a missing key succeeds", code(lambda: s3.delete_object(Bucket=BUCKET, Key="s3check/never")), "ok")
check("nothing is left", s3.list_objects_v2(Bucket=BUCKET, Prefix="s3check/")["KeyCount"], 0)

print(f"\n\033[1m{passed} passed, {failed} failed\033[0m")
sys.exit(1 if failed else 0)
