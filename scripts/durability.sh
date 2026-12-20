#!/usr/bin/env bash
#
# Verifies that metadata survives a chunk-service restart.
#
#   scripts/durability.sh [storage-root] [chunk-service-jar] [data-service-url]
#
# Unlike e2e.sh this script manages chunk-service's lifecycle, because stopping and restarting it
# is the behaviour under test. data-service must already be running: it is stateless, so it is not
# part of what this checks.
set -uo pipefail

ROOT="${1:-/tmp/ds-durability}"
JAR="${2:-chunk-service/target/chunk-service-0.1.0-SNAPSHOT.jar}"
EDGE="${3:-http://localhost:8080}"
PORT=8081
LOG=$(mktemp)
W=$(mktemp -d)
trap 'pkill -f "$(basename "$JAR")" 2>/dev/null; rm -rf "$W" "$LOG"' EXIT

pass=0; fail=0
ok()    { printf '  \033[32mok\033[0m   %s\n' "$1"; pass=$((pass+1)); }
bad()   { printf '  \033[31mFAIL\033[0m %s\n' "$1"; fail=$((fail+1)); }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (expected '$3', got '$2')"; fi; }
section(){ printf '\n\033[1m%s\033[0m\n' "$1"; }

blobs()  { find "$ROOT/blobs" -type f 2>/dev/null | wc -l | tr -d ' '; }
digest() { shasum -a 256 "$1" | awk '{print $1}'; }
etag()   { curl -sS -I "$EDGE/objects/$1" | tr -d '\r' | grep -i '^etag:' | sed 's/^[^:]*: *//'; }
objects(){ curl -sS "$EDGE/objects?limit=200" | python3 -c 'import sys,json;print(len(json.load(sys.stdin)["objects"]))'; }

start_chunk() {
  nohup java -jar "$JAR" --deepstorage.storage.root="$ROOT" --server.port=$PORT "$@" >>"$LOG" 2>&1 &
  for _ in $(seq 1 120); do
    grep -q 'Started ChunkServiceApplication' "$LOG" && return 0
    grep -q 'APPLICATION FAILED TO START' "$LOG" && { tail -20 "$LOG"; return 1; }
    sleep 0.5
  done
  return 1
}
stop_chunk() { pkill -f "$(basename "$JAR")"; sleep 2; }

rm -rf "$ROOT"; mkdir -p "$ROOT"

section "first start (empty store)"
# Fixed chunking so the blob counts below are exact. Only this start sets it: every restart
# after this one leaves it unset and must adopt it from the recorded layout.
start_chunk --deepstorage.storage.chunking=fixed || { echo "chunk-service failed to start"; exit 1; }
check "opens an empty metadata store" \
      "$(grep -c 'Metadata store opened.*(0 objects, 0 tracked chunks' "$LOG")" 1
check "records the store's layout"     "$(grep -c '^chunking=fixed$' "$ROOT/layout.properties")" 1

section "write two objects that share every chunk"
dd if=/dev/urandom of="$W/in.bin" bs=1m count=9 status=none
for key in docs/keep.bin copies/same.bin; do
  curl -sS -o /dev/null -X PUT -T "$W/in.bin" -H 'Content-Type: application/octet-stream' \
       -H 'Expect:' "$EDGE/objects/$key"
done
check "two objects are listed"    "$(objects)" 2
check "9 MiB is 3 chunks"         "$(blobs)" 3
before_etag=$(etag docs/keep.bin)

section "restart chunk-service"
stop_chunk
: > "$LOG"
start_chunk || { echo "chunk-service failed to restart"; exit 1; }
check "the reopened store reports the recovered contents" \
      "$(grep -c 'Metadata store opened.*(2 objects, 3 tracked chunks' "$LOG")" 1
# Unset, the default for a new store would be content-defined; a third upload of the same bytes
# adding no blobs shows the restart kept cutting them where the recorded layout says.
curl -sS -o /dev/null -X PUT -T "$W/in.bin" -H 'Content-Type: application/octet-stream' \
     -H 'Expect:' "$EDGE/objects/tmp/third.bin"
check "it keeps the recorded chunking: a re-upload dedups" "$(blobs)" 3
curl -sS -o /dev/null -X DELETE "$EDGE/objects/tmp/third.bin"

section "state after restart"
check "both objects are still listed"  "$(objects)" 2
check "no blob was orphaned"           "$(blobs)" 3
curl -sS -o "$W/out.bin" "$EDGE/objects/docs/keep.bin"
check "the object reads back byte-identical" "$(digest "$W/out.bin")" "$(digest "$W/in.bin")"
check "the ETag is unchanged"                "$(etag docs/keep.bin)" "$before_etag"

section "reference counts survived, not just the objects"
# The sharp test: if counts had been lost and rebuilt as 1, deleting one sharer would unlink
# blobs the other still needs.
curl -sS -o /dev/null -X DELETE "$EDGE/objects/docs/keep.bin"
check "deleting one of two sharers reclaims nothing" "$(blobs)" 3
curl -sS -o "$W/out2.bin" "$EDGE/objects/copies/same.bin"
check "the remaining object is intact" "$(digest "$W/out2.bin")" "$(digest "$W/in.bin")"
curl -sS -o /dev/null -X DELETE "$EDGE/objects/copies/same.bin"
check "deleting the last sharer reclaims every blob" "$(blobs)" 0

section "a multipart upload survives a restart"
# The point of multipart: a part acknowledged before chunk-service restarts is still there after,
# so the client resumes instead of starting again.
dd if=/dev/urandom of="$W/mp1.bin" bs=1m count=5 status=none
dd if=/dev/urandom of="$W/mp2.bin" bs=1m count=3 status=none
uid=$(curl -sS -X POST "$EDGE/objects/resumed.bin?uploads" | python3 -c 'import sys,json;print(json.load(sys.stdin)["uploadId"])')
mp_part() { curl -sS -X PUT -T "$2" -H 'Content-Type: application/octet-stream' -H 'Expect:' \
              -o /dev/null -w '%{http_code}' "$EDGE/objects/resumed.bin?uploadId=$uid&partNumber=$1"; }
check "part 1 is stored before the restart" "$(mp_part 1 "$W/mp1.bin")" 200
check "its blobs are on disk"               "$(blobs)" 2
stop_chunk
: > "$LOG"
start_chunk || { echo "chunk-service failed to restart"; exit 1; }
check "the reopened store reports the upload in progress" \
      "$(grep -c 'Metadata store opened.*1 uploads in progress' "$LOG")" 1
check "a sweep after the restart keeps the part's blobs" \
      "$(curl -sS -X POST "http://localhost:$PORT/internal/maintenance/sweep" | python3 -c 'import sys,json;print(json.load(sys.stdin)["blobsReclaimed"])')" 0
check "listing parts shows part 1 survived" \
      "$(curl -sS "$EDGE/objects/resumed.bin?uploadId=$uid" | python3 -c 'import sys,json;print([p["partNumber"] for p in json.load(sys.stdin)["parts"]])')" "[1]"
check "part 2 is stored after it"           "$(mp_part 2 "$W/mp2.bin")" 200
done_code=$(curl -sS -X POST -H 'Content-Type: application/json' -o /dev/null -w '%{http_code}' \
  --data-binary "{\"parts\":[{\"partNumber\":1,\"etag\":\"$(digest "$W/mp1.bin")\"},{\"partNumber\":2,\"etag\":\"$(digest "$W/mp2.bin")\"}]}" \
  "$EDGE/objects/resumed.bin?uploadId=$uid")
check "the upload completes"                "$done_code" 201
cat "$W/mp1.bin" "$W/mp2.bin" > "$W/mp.bin"
curl -sS -o "$W/mp.out" "$EDGE/objects/resumed.bin"
check "the object is both parts, byte-identical" "$(digest "$W/mp.out")" "$(digest "$W/mp.bin")"
curl -sS -o /dev/null -X DELETE "$EDGE/objects/resumed.bin"
check "deleting it reclaims every blob"     "$(blobs)" 0

section "a crash mid-upload leaves nothing the sweep cannot reclaim"
# The case the orphan sweep exists for: chunk-service is killed outright while an upload is
# writing blobs, so they land on disk and nothing ever commits or releases them.
dd if=/dev/urandom of="$W/live.bin" bs=1m count=5 status=none
curl -sS -o /dev/null -X PUT -T "$W/live.bin" -H 'Content-Type: application/octet-stream' \
     -H 'Expect:' "$EDGE/objects/live.bin"
baseline=$(blobs)
dd if=/dev/urandom of="$W/big.bin" bs=1m count=512 status=none
curl -sS -o /dev/null -X PUT -T "$W/big.bin" -H 'Content-Type: application/octet-stream' \
     -H 'Expect:' "$EDGE/objects/interrupted.bin" 2>/dev/null &
uploader=$!
for _ in $(seq 1 200); do [ "$(blobs)" -ge $((baseline + 3)) ] && break; sleep 0.05; done
pkill -9 -f "$(basename "$JAR")"; wait "$uploader" 2>/dev/null; sleep 1
stranded=$(( $(blobs) - baseline ))
check "the kill stranded blobs on disk" "$([ "$stranded" -gt 0 ] && echo yes || echo no)" yes
# A zero staging grace so the crash's staging files count as stale; nothing else is writing.
: > "$LOG"
start_chunk --deepstorage.sweep.staging-grace=0s || { echo "chunk-service failed to restart"; exit 1; }
check "the interrupted upload was never committed" \
      "$(curl -sS -o /dev/null -w '%{http_code}' -I "$EDGE/objects/interrupted.bin")" 404
report=$(curl -sS -X POST "http://localhost:$PORT/internal/maintenance/sweep")
check "the sweep completes"                 "$(echo "$report" | python3 -c 'import sys,json;print(json.load(sys.stdin)["status"])')" COMPLETED
check "it reclaims exactly the stranded blobs" "$(echo "$report" | python3 -c 'import sys,json;print(json.load(sys.stdin)["blobsReclaimed"])')" "$stranded"
check "blobs are back to the live baseline" "$(blobs)" "$baseline"
check "no staging files remain"             "$(find "$ROOT/tmp" -type f | wc -l | tr -d ' ')" 0
curl -sS -o "$W/live.out" "$EDGE/objects/live.bin"
check "the live object is untouched"        "$(digest "$W/live.out")" "$(digest "$W/live.bin")"
check "a second sweep finds nothing" \
      "$(curl -sS -X POST "http://localhost:$PORT/internal/maintenance/sweep" | python3 -c 'import sys,json;print(json.load(sys.stdin)["blobsReclaimed"])')" 0

section "a second instance cannot share the storage root"
# RocksDB holds an exclusive directory lock, which is what makes the single-instance
# constraint fail loudly at startup rather than corrupt state silently.
second=$(mktemp)
java -jar "$JAR" --deepstorage.storage.root="$ROOT" --server.port=8099 >"$second" 2>&1
started_exit=$?
# grep -q, not grep -c: the message appears several times as the exception propagates through
# the cause chain and Boot's failure analyzer, so counting it asserts a formatting detail.
check "it exits non-zero"                     "$([ "$started_exit" -ne 0 ] && echo yes || echo no)" yes
check "and says why, naming the real cause"   "$(grep -q 'another chunk-service instance' "$second" && echo yes || echo no)" yes
rm -f "$second"

section "a different layout is refused"
stop_chunk
layout_before=$(digest "$ROOT/layout.properties")
second=$(mktemp)
java -jar "$JAR" --deepstorage.storage.root="$ROOT" --server.port=8099 \
     --deepstorage.storage.chunking=content-defined >"$second" 2>&1
started_exit=$?
check "it exits non-zero"                       "$([ "$started_exit" -ne 0 ] && echo yes || echo no)" yes
check "and names the way to switch on purpose"  "$(grep -q 'allow-layout-change=true' "$second" && echo yes || echo no)" yes
check "the recorded layout is unchanged"        "$(digest "$ROOT/layout.properties")" "$layout_before"
rm -f "$second"

printf '\n\033[1m%d passed, %d failed\033[0m\n' "$pass" "$fail"
[ "$fail" -eq 0 ] || exit 1
