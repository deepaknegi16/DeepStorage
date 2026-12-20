#!/usr/bin/env bash
#
# End-to-end verification of the two-service loop against running services.
#
#   scripts/e2e.sh [data-service-url] [storage-root] [chunk-service-url]
#
# Starts nothing: bring both services up first (see README). Exits non-zero on the first
# failed check, so it is usable as a gate.
set -uo pipefail

EDGE="${1:-http://localhost:8080}"
ROOT="${2:-/tmp/ds-e2e}"
CHUNK="${3:-http://localhost:8081}"   # chunk-service itself, for the maintenance endpoints
W="$(mktemp -d)"
trap 'rm -rf "$W"' EXIT

pass=0; fail=0
ok()   { printf '  \033[32mok\033[0m   %s\n' "$1"; pass=$((pass+1)); }
bad()  { printf '  \033[31mFAIL\033[0m %s\n' "$1"; fail=$((fail+1)); }
check(){ if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (expected '$3', got '$2')"; fi; }
section(){ printf '\n\033[1m%s\033[0m\n' "$1"; }

# Counting blobs on disk is what makes dedup and reclamation observable; it needs the storage
# root, so these checks are skipped when running against a remote deployment.
have_root=0; [ -d "$ROOT" ] && have_root=1
blobs() { [ "$have_root" = 1 ] && find "$ROOT/blobs" -type f 2>/dev/null | wc -l | tr -d ' ' || echo -1; }
checkblobs(){ [ "$have_root" = 1 ] && check "$1" "$(blobs)" "$2" || printf '  skip %s (no storage root)\n' "$1"; }

# The blob counts below assume fixed 4 MiB chunks; content-defined chunking cuts elsewhere.
if [ "$have_root" = 1 ] && [ -f "$ROOT/layout.properties" ] && \
   ! grep -q '^chunking=fixed$' "$ROOT/layout.properties"; then
  echo "e2e.sh needs a store with fixed chunking: start chunk-service on a fresh root with"
  echo "  --deepstorage.storage.chunking=fixed"
  exit 2
fi

code() { curl -sS -o /dev/null -w '%{http_code}' "$@"; }
# Header lookup, case-insensitive and CR-stripped. Deliberately not awk with IGNORECASE:
# that is a GNU extension, and BSD awk ignores it silently rather than erroring.
hdr()    { tr -d '\r' < "$1" | grep -i "^$2:" | tail -1 | sed 's/^[^:]*:[[:space:]]*//'; }
status() { tr -d '\r' < "$1" | awk 'NR==1{print $2}'; }
# -T streams from disk, so the body is never held in the client's memory either.
upload() { curl -sS -X PUT -T "$2" -H 'Content-Type: application/octet-stream' -H 'Expect:' \
             -o /dev/null -w '%{http_code}' "$EDGE/objects/$1"; }
digest() { shasum -a 256 "$1" | awk '{print $1}'; }

section "fixtures"
dd if=/dev/urandom of="$W/in.bin" bs=1m count=10 status=none && printf 'x' >> "$W/in.bin"
dd if=/dev/zero    of="$W/zeros.bin" bs=1m count=12 status=none
cp "$W/in.bin" "$W/in2.bin" && printf 'yy' >> "$W/in2.bin"
: > "$W/empty.bin"
echo "  10 MiB + 1 byte, 12 MiB of zeros, and an empty file"

section "upload, download, byte-for-byte"
check "PUT returns 201" "$(upload docs/report.bin "$W/in.bin")" 201
checkblobs "10 MiB + 1 byte is 3 chunks at 4 MiB" 3
curl -sS -D "$W/get.h" -o "$W/out.bin" "$EDGE/objects/docs/report.bin"
check "GET body is byte-identical"       "$(digest "$W/out.bin")" "$(digest "$W/in.bin")"
check "GET declares Content-Length"      "$(hdr "$W/get.h" content-length)" "$(wc -c < "$W/in.bin" | tr -d ' ')"
check "ETag is the whole-object digest"  "$(hdr "$W/get.h" etag | tr -d '\"')" "sha256:$(digest "$W/in.bin")"

section "HEAD"
curl -sS -I -o "$W/head.h" -w '' "$EDGE/objects/docs/report.bin"
check "HEAD is 200"                 "$(status "$W/head.h")" 200
check "HEAD reports the full size"  "$(hdr "$W/head.h" content-length)" "$(wc -c < "$W/in.bin" | tr -d ' ')"
check "HEAD sends no body"          "$(curl -sS -o "$W/head.body" -w '%{size_download}' -I "$EDGE/objects/docs/report.bin")" 0

section "range reads"
# Through both services. Slices come from dd over the same file, so a wrong offset anywhere in
# either hop shows up as a digest mismatch. 4194304 is the first chunk boundary at 4 MiB.
size=$(wc -c < "$W/in.bin" | tr -d ' ')
slice() { dd if="$W/in.bin" bs=1 skip="$1" count="$2" status=none 2>/dev/null; }
# bs=1 over 4 MiB is slow; take the boundary slice with a block-aligned read instead.
dd if="$W/in.bin" bs=1024 skip=4095 count=2 status=none > "$W/expect.bin"
curl -sS -r 4193280-4195327 -D "$W/range.h" -o "$W/range.bin" "$EDGE/objects/docs/report.bin"
check "a range across a chunk boundary is 206"       "$(status "$W/range.h")" 206
check "its Content-Range is exact"                   "$(hdr "$W/range.h" content-range)" "bytes 4193280-4195327/$size"
check "its bytes match the same slice of the file"   "$(digest "$W/range.bin")" "$(digest "$W/expect.bin")"
slice $((size - 10)) 10 > "$W/expect-tail.bin"
curl -sS -r -10 -o "$W/tail.bin" "$EDGE/objects/docs/report.bin"
check "a suffix range is the last bytes"             "$(digest "$W/tail.bin")" "$(digest "$W/expect-tail.bin")"
curl -sS -r "$size-" -D "$W/416.h" -o /dev/null "$EDGE/objects/docs/report.bin"
check "a range past the end is 416"                  "$(status "$W/416.h")" 416
check "and says how long the object is"              "$(hdr "$W/416.h" content-range)" "bytes */$size"
check "GET advertises byte ranges"                   "$(hdr "$W/get.h" accept-ranges)" bytes

section "deterministic chunking and dedup"
# Chunked transfer-encoding: the server sees a body of unknown length, framed by the transport.
# Boundaries must still come from byte offsets, or these two uploads would not dedup.
curl -sS -X PUT -H 'Transfer-Encoding: chunked' -H 'Content-Type: application/octet-stream' \
     -H 'Expect:' --data-binary @"$W/in.bin" -o /dev/null "$EDGE/objects/docs/report-chunked.bin"
checkblobs "a chunked upload of the same bytes adds no blobs" 3
check "PUT of identical content under a new key" "$(upload copies/again.bin "$W/in.bin")" 201
checkblobs "dedup across keys adds no blobs" 3

before=$(blobs)
check "PUT 12 MiB of zeros" "$(upload zeros.bin "$W/zeros.bin")" 201
[ "$have_root" = 1 ] && check "3 identical chunks store exactly 1 blob" "$(( $(blobs) - before ))" 1

section "empty object"
check "PUT empty is 201" "$(upload empty.txt "$W/empty.bin")" 201
curl -sS -D "$W/empty.h" -o "$W/empty.out" "$EDGE/objects/empty.txt"
check "GET empty is 200, not 404"  "$(status "$W/empty.h")" 200
check "GET empty declares length 0" "$(hdr "$W/empty.h" content-length)" 0
check "GET empty body is 0 bytes"   "$(wc -c < "$W/empty.out" | tr -d ' ')" 0

section "overwrite keeps shared chunks"
check "PUT overwriting with a changed tail" "$(upload docs/report.bin "$W/in2.bin")" 201
curl -sS -o "$W/out2.bin" "$EDGE/objects/docs/report.bin"
check "the overwritten object reads back as the new content" "$(digest "$W/out2.bin")" "$(digest "$W/in2.bin")"
curl -sS -o "$W/out3.bin" "$EDGE/objects/copies/again.bin"
check "an object sharing those chunks is untouched" "$(digest "$W/out3.bin")" "$(digest "$W/in.bin")"

section "listing"
check "prefix listing finds the key"     "$(curl -sS "$EDGE/objects?prefix=docs/&limit=10" | grep -c 'docs/report.bin')" 1
check "prefix does not leak sideways"    "$(curl -sS "$EDGE/objects?prefix=docs/&limit=10" | grep -c 'copies/')" 0
check "listings hide chunk hashes"       "$(curl -sS "$EDGE/objects?limit=50" | grep -c 'chunkHashes')" 0
check "limit reports truncation"         "$(curl -sS "$EDGE/objects?limit=1" | grep -c '"truncated":true')" 1

section "errors"
check "GET of a missing key is 404"          "$(code "$EDGE/objects/missing.bin")" 404
check "404 is problem+json"                  "$(curl -sS -o /dev/null -w '%{content_type}' "$EDGE/objects/missing.bin")" "application/problem+json"
check "DELETE of a missing key is 404"        "$(code -X DELETE "$EDGE/objects/missing.bin")" 404
check "a form-encoded upload is refused"     "$(code -X PUT -d 'a=b' "$EDGE/objects/form.bin")" 415
check "a trailing-slash key is a folder marker" "$(code -X PUT --data-binary x -H 'Content-Type: application/octet-stream' "$EDGE/objects/trailing/")" 201
check "a key with '+' keeps its plus"        "$(curl -sS -X PUT --data-binary x -H 'Content-Type: application/octet-stream' "$EDGE/objects/plus+sign.txt" | python3 -c 'import sys,json;print(json.load(sys.stdin)["key"])')" "plus+sign.txt"

section "servlet-container URI handling"
# Asserted against a real server because the container normalises the path before any
# application code runs, and MockMvc does not reproduce Tomcat's rules.
check "Tomcat rejects an empty path segment"     "$(code -X PUT --data-binary x -H 'Content-Type: application/octet-stream' "$EDGE/objects/a//b")" 400
check "Tomcat rejects a percent-encoded slash"   "$(code -X PUT --data-binary x -H 'Content-Type: application/octet-stream' "$EDGE/objects/a%2Fb")" 400
# Tomcat resolves dot segments away, so this stores key 'dots/b' rather than being refused.
check "a dot segment is normalised, not stored"  "$(code -X PUT --data-binary x -H 'Content-Type: application/octet-stream' "$EDGE/objects/dots/a/../b")" 201
check "the normalised key is what landed"        "$(curl -sS "$EDGE/objects?prefix=dots/&limit=10" | grep -c '"key":"dots/b"')" 1

section "multipart upload"
# in.bin (10 MiB + 1 byte) sent as three parts, out of order: 5 MiB, 5 MiB, 1 byte.
jf() { python3 -c "import sys,json;r=json.load(sys.stdin);print(r$1)"; }
dd if="$W/in.bin" of="$W/p1.bin" bs=1048576 count=5 status=none
dd if="$W/in.bin" of="$W/p2.bin" bs=1048576 skip=5 count=5 status=none
dd if="$W/in.bin" of="$W/p3.bin" bs=1048576 skip=10 status=none
mp_before=$(blobs)
part() {  # part <key> <uploadId> <number> <file> -> status; headers in $W/part<number>.h
  curl -sS -X PUT -T "$4" -H 'Content-Type: application/octet-stream' -H 'Expect:' \
       -D "$W/part$3.h" -o "$W/part$3.json" -w '%{http_code}' "$EDGE/objects/$1?uploadId=$2&partNumber=$3"
}
curl -sS -X POST -H 'Content-Type: video/mp4' -o "$W/init.json" -w '%{http_code}' \
     "$EDGE/objects/media/movie.mp4?uploads" > "$W/init.code"
check "POST ?uploads starts an upload"            "$(cat "$W/init.code")" 201
uid=$(jf "['uploadId']" < "$W/init.json")
check "the upload id is 32 hex characters"         "$(printf '%s' "$uid" | grep -cE '^[0-9a-f]{32}$')" 1
check "part 2 uploads first"                      "$(part media/movie.mp4 "$uid" 2 "$W/p2.bin")" 200
check "then part 3"                               "$(part media/movie.mp4 "$uid" 3 "$W/p3.bin")" 200
check "then part 1"                               "$(part media/movie.mp4 "$uid" 1 "$W/p1.bin")" 200
check "a part's ETag is its SHA-256"              "$(hdr "$W/part1.h" etag | tr -d '"')" "sha256:$(digest "$W/p1.bin")"
check "a part PUT without partNumber is refused"  "$(code -X PUT --data-binary x -H 'Content-Type: application/octet-stream' "$EDGE/objects/media/movie.mp4?uploadId=$uid")" 400
check "listing parts shows 1,2,3 in order" \
      "$(curl -sS "$EDGE/objects/media/movie.mp4?uploadId=$uid" | jf "['parts']" | python3 -c 'import sys,ast;print([p["partNumber"] for p in ast.literal_eval(sys.stdin.read())])')" "[1, 2, 3]"
check "the upload is not found under another key" "$(code "$EDGE/objects/media/other.mp4?uploadId=$uid")" 404
parts_json() { printf '{"parts":[{"partNumber":1,"etag":"%s"},{"partNumber":2,"etag":"%s"},{"partNumber":3,"etag":"%s"}]}' "$1" "$2" "$3"; }
check "a stale part ETag fails the completion"    "$(code -X POST -H 'Content-Type: application/json' --data-binary "$(parts_json 00 "$(digest "$W/p2.bin")" "$(digest "$W/p3.bin")")" "$EDGE/objects/media/movie.mp4?uploadId=$uid")" 400
composite=$(for f in p1 p2 p3; do digest "$W/$f.bin" | xxd -r -p; done | shasum -a 256 | awk '{print $1}')
curl -sS -X POST -H 'Content-Type: application/json' -D "$W/done.h" -o "$W/done.json" \
     --data-binary "$(parts_json "$(hdr "$W/part1.h" etag | tr -d '"')" "$(digest "$W/p2.bin")" "$(digest "$W/p3.bin")")" \
     "$EDGE/objects/media/movie.mp4?uploadId=$uid"
check "completion is 201"                         "$(status "$W/done.h")" 201
check "its ETag digests the parts, with a -3"     "$(hdr "$W/done.h" etag | tr -d '"')" "sha256:$composite-3"
curl -sS -D "$W/mp.h" -o "$W/mp.bin" "$EDGE/objects/media/movie.mp4"
check "the object reads back byte-identical"      "$(digest "$W/mp.bin")" "$(digest "$W/in.bin")"
check "with the content type given at the start"  "$(hdr "$W/mp.h" content-type)" video/mp4
check "and the same ETag on GET"                  "$(hdr "$W/mp.h" etag | tr -d '"')" "sha256:$composite-3"
dd if="$W/in.bin" bs=1024 skip=5119 count=2 status=none > "$W/mp-expect.bin"
curl -sS -r 5241856-5243903 -o "$W/mp-range.bin" "$EDGE/objects/media/movie.mp4"
check "a range across the part 1/2 boundary matches" "$(digest "$W/mp-range.bin")" "$(digest "$W/mp-expect.bin")"
check "the completed upload is gone"              "$(code "$EDGE/objects/media/movie.mp4?uploadId=$uid")" 404
curl -sS -X POST -o "$W/init2.json" "$EDGE/objects/media/abandoned.bin?uploads"
uid2=$(jf "['uploadId']" < "$W/init2.json")
dd if=/dev/urandom of="$W/junk.bin" bs=1m count=6 status=none
before_abort=$(blobs)
part media/abandoned.bin "$uid2" 1 "$W/junk.bin" > /dev/null
[ "$have_root" = 1 ] && check "an uploaded part's blobs are on disk" "$(( $(blobs) - before_abort ))" 2
check "DELETE ?uploadId aborts the upload"        "$(code -X DELETE "$EDGE/objects/media/abandoned.bin?uploadId=$uid2")" 204
checkblobs "and reclaims its part's blobs"        "$before_abort"
check "aborting never creates or deletes an object" "$(code "$EDGE/objects/media/abandoned.bin")" 404
check "DELETE the multipart object"               "$(code -X DELETE "$EDGE/objects/media/movie.mp4")" 204
checkblobs "which reclaims exactly what it added" "$mp_before"

section "a corrupt chunk fails the download and is repaired by re-upload"
if [ "$have_root" = 1 ]; then
  # The second 4 MiB chunk of in.bin, flipped by one byte in place: same length, so only a
  # content check on read can see it.
  h=$(dd if="$W/in.bin" bs=4194304 skip=1 count=1 status=none | shasum -a 256 | awk '{print $1}')
  blob="$ROOT/blobs/${h:0:2}/${h:2:2}/$h"
  printf '\x00' | dd of="$blob" bs=1 seek=12345 conv=notrunc status=none
  curl -sS -o "$W/bad.bin" "$EDGE/objects/docs/report.bin" 2>/dev/null; rc=$?
  check "curl reports the download incomplete"   "$([ "$rc" -ne 0 ] && echo yes || echo no)" yes
  check "the corrupt blob left the store"        "$([ -f "$blob" ] && echo present || echo gone)" gone
  check "and was kept in quarantine"             "$(ls "$ROOT/quarantine" | grep -c "^$h\.")" 1
  check "re-uploading the content is 201"        "$(upload repair/again.bin "$W/in.bin")" 201
  curl -sS -o "$W/fixed.bin" "$EDGE/objects/docs/report.bin"
  # docs/report.bin holds in2.bin by now (the overwrite above); it shares the corrupted chunk.
  check "the original object reads intact again" "$(digest "$W/fixed.bin")" "$(digest "$W/in2.bin")"
  check "DELETE repair/again.bin"                "$(code -X DELETE "$EDGE/objects/repair/again.bin")" 204

  section "the integrity scrub finds damage nobody has read yet"
  scrub() { curl -sS -X POST "$CHUNK/internal/maintenance/scrub"; }
  field() { python3 -c "import sys,json;r=json.load(sys.stdin);print(r['$1'])"; }
  check "a healthy store scrubs clean"          "$(scrub | field missingCount)/$(scrub | field corruptCount)" 0/0
  # Corrupt chunk 0 and lose chunk 2 of in.bin, without reading any object. Chunk 0 is shared
  # with in2.bin, which docs/report.bin now holds, so all three objects are affected.
  h0=$(dd if="$W/in.bin" bs=4194304 count=1 status=none | shasum -a 256 | awk '{print $1}')
  h2=$(dd if="$W/in.bin" bs=4194304 skip=2 status=none | shasum -a 256 | awk '{print $1}')
  printf '\x00' | dd of="$ROOT/blobs/${h0:0:2}/${h0:2:2}/$h0" bs=1 seek=777 conv=notrunc status=none
  rm "$ROOT/blobs/${h2:0:2}/${h2:2:2}/$h2"
  scrub > "$W/scrub.json"
  check "it reports the corrupt chunk"          "$(field corrupt < "$W/scrub.json")" "['$h0']"
  check "and the missing one"                   "$(field missing < "$W/scrub.json")" "['$h2']"
  check "and the objects that need re-uploading" "$(field affectedObjects < "$W/scrub.json")" "['copies/again.bin', 'docs/report-chunked.bin', 'docs/report.bin']"
  check "the corrupt blob is quarantined"       "$(ls "$ROOT/quarantine" | grep -c "^$h0\.")" 1
  check "re-uploading the content is 201"       "$(upload repair/again.bin "$W/in.bin")" 201
  check "after which the store scrubs clean"    "$(scrub | field missingCount)/$(scrub | field corruptCount)" 0/0
  check "DELETE repair/again.bin"               "$(code -X DELETE "$EDGE/objects/repair/again.bin")" 204
else
  printf '  skip corruption and scrub checks (no storage root)\n'
fi

section "delete reclaims every blob"
for k in docs/report.bin docs/report-chunked.bin copies/again.bin zeros.bin empty.txt dots/b trailing/ plus+sign.txt; do
  check "DELETE $k" "$(code -X DELETE "$EDGE/objects/$k")" 204
done
checkblobs "every blob is reclaimed once the last reference goes" 0
check "a second DELETE is 404" "$(code -X DELETE "$EDGE/objects/docs/report.bin")" 404
[ "$have_root" = 1 ] && check "no staging files are left behind" "$(find "$ROOT/tmp" -type f 2>/dev/null | wc -l | tr -d ' ')" 0

printf '\n\033[1m%d passed, %d failed\033[0m\n' "$pass" "$fail"
[ "$fail" -eq 0 ] || exit 1
