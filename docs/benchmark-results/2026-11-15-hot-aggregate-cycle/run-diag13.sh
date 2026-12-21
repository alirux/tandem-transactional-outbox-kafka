#!/usr/bin/env bash
# Step 13: one run as run-diag8.sh runs it (cycle timing, pgss-sampler.sh, diag8-sampler.sh, autovacuum and checkpoint
# logging, the PostgreSQL container's log in runs/<label>_pg.log), with the spike's properties given as they are instead
# of one of run-diag8.sh's fixed arms. analyse10.py reads its outputs. TANDEM_TREE, when set, runs another tree's build
# instead of this one's (step 14 runs a scratch variant that way).
# usage: run-diag13.sh <label> "<extra -D options>" <driver flags...>
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"; mkdir -p "$R"
HARNESS=${HARNESS:?directory of the external benchmark harness}
ROOT=$(git -C "$D" rev-parse --show-toplevel)
LABEL=$1; PROPS=$2; shift 2
export BENCH_PG_EXTRA="shared_preload_libraries=pg_stat_statements pg_stat_statements.track=all track_io_timing=on log_autovacuum_min_duration=0 log_checkpoints=on"
export JAVA_TOOL_OPTIONS="-Dtandem.spike.cycleTiming=true -Dtandem.spike.cycleTiming.aggregate=S3-bench-agg-0 -Dtandem.spike.cycleTiming.dir=$R/${LABEL}-cycle $PROPS"
echo "$(date +%T) start $LABEL props:[$PROPS]${TANDEM_TREE:+ tree:[$TANDEM_TREE]} diag8 $*" | tee -a "$R/progress.txt"
"$D/pgss-sampler.sh" "$R/${LABEL}_claim.csv" &
p=$!
"$D/diag8-sampler.sh" "$R/${LABEL}" &
s=$!
(
  for _ in $(seq 1 600); do
    cid=$(docker ps --filter label=org.testcontainers=true --format '{{.ID}} {{.Image}}' | awk '$2 ~ /^postgres:/ {print $1; exit}')
    [ -n "$cid" ] && break; sleep 1
  done
  [ -n "$cid" ] && docker logs -f "$cid" > "$R/${LABEL}_pg.log" 2>&1
) &
l=$!
(cd "$HARNESS" && TANDEM_HOME=${TANDEM_TREE:-$ROOT} ./benchmark/run-arm.sh tandem "$R" "$LABEL" --workers=8 --poll-floor-ms=10 "$@")
rc=$?
wait "$s" 2>/dev/null
kill "$p" "$l" 2>/dev/null; wait "$p" "$l" 2>/dev/null
echo "$(date +%T) end $LABEL rc:$rc" | tee -a "$R/progress.txt"
