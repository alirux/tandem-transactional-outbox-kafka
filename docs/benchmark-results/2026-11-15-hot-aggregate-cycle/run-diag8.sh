#!/usr/bin/env bash
# Step 8 diagnosis, where PostgreSQL's time goes: one run as run-one.sh runs it (cycle timing on, pgss-sampler.sh), plus
# diag8-sampler.sh (every pg_stat_statements entry, table and index statistics, per process CPU, wait events every
# 50 ms), autovacuum runs and checkpoints logged, and the PostgreSQL container's log copied to runs/<label>_pg.log.
# The samplers cost the database some CPU of their own (see the README), so these runs are compared with each other,
# not with the runs of the earlier steps.
# usage: run-diag8.sh <label> C|R|main "<extra PostgreSQL settings, name=value separated by spaces>" <driver flags...>
# GEN_PROPS, when set, adds system properties for the harness's generator (step 9: -Dbench.generator.updateReturning=true).
# TANDEM_TREE, when set, runs another Tandem tree's build (step 10: a checkout of main); default this one.
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"; mkdir -p "$R"
HARNESS=${HARNESS:?directory of the external benchmark harness}
ROOT=$(git -C "$D" rev-parse --show-toplevel)
LABEL=$1; ARM=$2; PGX=$3; shift 3
RP="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true -Dtandem.spike.ackKeepsPollFloor=true -Dtandem.spike.claimStayBackoff=true"
case "$ARM" in
  C) PROPS="$RP -Dtandem.spike.claimRun=16";;
  R) PROPS="$RP";;
  main) PROPS="";;
  *) echo "unknown arm $ARM" >&2; exit 2;;
esac
export BENCH_PG_EXTRA="shared_preload_libraries=pg_stat_statements pg_stat_statements.track=all track_io_timing=on log_autovacuum_min_duration=0 log_checkpoints=on $PGX"
export JAVA_TOOL_OPTIONS="-Dtandem.spike.cycleTiming=true -Dtandem.spike.cycleTiming.aggregate=S3-bench-agg-0 -Dtandem.spike.cycleTiming.dir=$R/${LABEL}-cycle $PROPS ${GEN_PROPS:-}"
echo "$(date +%T) start $LABEL arm:$ARM pg:[$PGX] diag8 ${GEN_PROPS:+gen:[$GEN_PROPS] }${TANDEM_TREE:+home:[$TANDEM_TREE] }$*" | tee -a "$R/progress.txt"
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
