#!/usr/bin/env bash
# Step 6 diagnosis, not part of the measured tables: one S3 harsh run of arm C as run-one.sh runs it, with auto_explain
# logging the plan, row counts and buffers (no per-node timing) of every statement slower than 1 s, and the PostgreSQL
# container's log copied to runs/<label>_pg.log. auto_explain instruments every statement, so the run's numbers are
# not comparable with the others.
# usage: run-diag6.sh <label>
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"
HARNESS=${HARNESS:?directory of the external benchmark harness}
ROOT=$(git -C "$D" rev-parse --show-toplevel)
LABEL=$1
PROPS="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true -Dtandem.spike.ackKeepsPollFloor=true -Dtandem.spike.claimStayBackoff=true -Dtandem.spike.claimRun=16"
export BENCH_PG_EXTRA="shared_preload_libraries=pg_stat_statements,auto_explain pg_stat_statements.track=all auto_explain.log_min_duration=1000 auto_explain.log_analyze=on auto_explain.log_timing=off auto_explain.log_buffers=on auto_explain.log_nested_statements=on"
export JAVA_TOOL_OPTIONS="-Dtandem.spike.cycleTiming=true -Dtandem.spike.cycleTiming.aggregate=S3-bench-agg-0 -Dtandem.spike.cycleTiming.dir=$R/${LABEL}-cycle $PROPS"
echo "$(date +%T) start $LABEL props:[$PROPS] diag auto_explain" | tee -a "$R/progress.txt"
"$D/pgss-sampler.sh" "$R/${LABEL}_claim.csv" &
p=$!
(
  for _ in $(seq 1 600); do
    cid=$(docker ps --format '{{.ID}} {{.Image}}' | awk '$2 ~ /^postgres:/ {print $1; exit}')
    [ -n "$cid" ] && break; sleep 1
  done
  [ -n "$cid" ] && docker logs -f "$cid" > "$R/${LABEL}_pg.log" 2>&1
) &
l=$!
(cd "$HARNESS" && TANDEM_HOME=$ROOT ./benchmark/run-arm.sh tandem "$R" "$LABEL" --workers=8 --poll-floor-ms=10 --duration=60 --warmup=20 --rate=400 S3)
rc=$?
kill "$p" "$l" 2>/dev/null; wait "$p" "$l" 2>/dev/null
echo "$(date +%T) end $LABEL rc:$rc" | tee -a "$R/progress.txt"
