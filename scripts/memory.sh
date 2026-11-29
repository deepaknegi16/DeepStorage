#!/usr/bin/env bash
#
# Measures what memory the two services use while streaming objects far larger than their heaps.
#
#   scripts/memory.sh [storage-root]
#
# Starts both services itself (ports 8080/8081 must be free), with -Xmx256m and Native Memory
# Tracking, pushes a 2 GiB and a 1 GiB object through them, and reports at each stage:
#
#   live heap      heap in use after a full GC: what the process actually retains. This is the
#                  streaming property, and the number the checks assert on.
#   heap used      heap in use at that moment, garbage included
#   jvm committed  everything the JVM has committed (heap, GC structures, metaspace, code, ...)
#   footprint      macOS phys_footprint, which counts compressed pages; Linux: RSS
#   rss            what ps reports. On macOS it excludes compressed pages, so under memory
#                  pressure it can read far below what the process really uses. Do not quote it.
set -uo pipefail

ROOT="${1:-/tmp/ds-memory}"
CHUNK_JAR=chunk-service/target/chunk-service-0.1.0-SNAPSHOT.jar
DATA_JAR=data-service/target/data-service-0.1.0-SNAPSHOT.jar
EDGE=http://localhost:8080
W=$(mktemp -d)
LIVE_HEAP_LIMIT_MIB=64
trap 'pkill -f "$(basename "$CHUNK_JAR")" 2>/dev/null; pkill -f "$(basename "$DATA_JAR")" 2>/dev/null; rm -rf "$W"' EXIT

pass=0; fail=0
ok()    { printf '  \033[32mok\033[0m   %s\n' "$1"; pass=$((pass+1)); }
bad()   { printf '  \033[31mFAIL\033[0m %s\n' "$1"; fail=$((fail+1)); }
section(){ printf '\n\033[1m%s\033[0m\n' "$1"; }

mib()       { awk '{print int($1/1024)}'; }
rss()       { ps -o rss= -p "$1" | mib; }
phys_footprint() {
  # The function is not called "footprint": it would shadow the macOS tool it calls.
  if command -v footprint >/dev/null; then
    command footprint "$1" 2>/dev/null | awk '/phys_footprint:/{v=$2; u=$3; if(u=="KB")v/=1024; if(u=="GB")v*=1024; print int(v); exit}'
  else
    rss "$1"
  fi
}
committed() { jcmd "$1" VM.native_memory summary | awk '/^Total:/{for(i=1;i<=NF;i++) if($i~/committed=/){gsub(/committed=|KB,?/,"",$i); print int($i/1024)}}'; }
heap_used() { jcmd "$1" GC.heap_info | awk '/heap/ && /used/{for(i=1;i<=NF;i++) if($i=="used"){v=$(i+1); gsub(/[K,]/,"",v); print int(v/1024); exit}}'; }
live_heap() { jcmd "$1" GC.run >/dev/null; sleep 1; heap_used "$1"; }

row() {   # name pid
  printf '  %-13s live heap %3s MiB · heap used %3s MiB · jvm committed %3s MiB · footprint %3s MiB · rss %3s MiB\n' \
    "$1" "$3" "$4" "$(committed "$2")" "$(phys_footprint "$2")" "$(rss "$2")"
}

stage() {   # label
  section "$1"
  for svc in chunk data; do
    pid=$([ "$svc" = chunk ] && echo "$CP" || echo "$DP")
    used=$(heap_used "$pid"); live=$(live_heap "$pid")
    row "$svc-service" "$pid" "$live" "$used"
    eval "LIVE_$svc=$live"
  done
}

rm -rf "$ROOT"; mkdir -p "$ROOT"
JOPTS=(-Xmx256m -XX:+ExitOnOutOfMemoryError -XX:NativeMemoryTracking=summary)
nohup java "${JOPTS[@]}" -jar "$CHUNK_JAR" --deepstorage.storage.root="$ROOT" > "$W/chunk.log" 2>&1 &
nohup java "${JOPTS[@]}" -jar "$DATA_JAR" > "$W/data.log" 2>&1 &
for _ in $(seq 1 120); do
  grep -q 'Started' "$W/chunk.log" && grep -q 'Started' "$W/data.log" && break; sleep 0.5
done
CP=$(pgrep -f "$(basename "$CHUNK_JAR")"); DP=$(pgrep -f "$(basename "$DATA_JAR")")
[ -n "$CP" ] && [ -n "$DP" ] || { echo "services failed to start"; tail -5 "$W"/*.log; exit 1; }

dd if=/dev/zero    of="$W/zeros.bin" bs=1m count=2048 status=none
dd if=/dev/urandom of="$W/rand.bin"  bs=1m count=1024 status=none

stage "idle, before any traffic"

curl -sS -o /dev/null -X PUT -T "$W/zeros.bin" -H 'Content-Type: application/octet-stream' "$EDGE/objects/zeros.bin"
curl -sS -o "$W/out.bin" "$EDGE/objects/zeros.bin"
cmp -s "$W/zeros.bin" "$W/out.bin" && ok "2 GiB round trip is byte-identical" || bad "2 GiB round trip differs"
rm -f "$W/out.bin"
curl -sS -o /dev/null -X PUT -T "$W/rand.bin" -H 'Content-Type: application/octet-stream' "$EDGE/objects/rand.bin"
curl -sS -o "$W/out.bin" "$EDGE/objects/rand.bin"
cmp -s "$W/rand.bin" "$W/out.bin" && ok "1 GiB of random data round trip is byte-identical" || bad "1 GiB round trip differs"

stage "after 3 GiB through both services"
for svc in chunk data; do
  live=$(eval echo "\$LIVE_$svc")
  [ "$live" -le "$LIVE_HEAP_LIMIT_MIB" ] \
    && ok "$svc-service retains ${live} MiB of heap, within ${LIVE_HEAP_LIMIT_MIB} MiB, after objects 8-12x its heap" \
    || bad "$svc-service retains ${live} MiB of heap after the transfers (limit ${LIVE_HEAP_LIMIT_MIB} MiB)"
done
if grep -q OutOfMemoryError "$W/chunk.log" "$W/data.log"; then bad "an OutOfMemoryError was logged"; else ok "no OutOfMemoryError"; fi

printf '\n\033[1m%d passed, %d failed\033[0m\n' "$pass" "$fail"
[ "$fail" -eq 0 ] || exit 1
