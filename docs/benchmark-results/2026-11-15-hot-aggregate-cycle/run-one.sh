#!/usr/bin/env bash
# One run of the external benchmark harness against this working tree's build, in-process relay, polling, batch 100,
# 256 buckets, poll floor 10 ms, pg_stat_statements preloaded, pgss-sampler.sh reading the claims every 5 s.
# The spike's switches are system properties passed through JAVA_TOOL_OPTIONS; cycle timing is always on (its
# per-row CSV goes to runs/<label>-cycle/), so both arms carry the same instrumentation.
# TANDEM_TREE, when set, runs another tree's build instead of this one's (step 12 runs the commit before it that way).
# usage: run-one.sh <label> "<extra -D options>" <driver flags...>
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"; mkdir -p "$R"
HARNESS=${HARNESS:?directory of the external benchmark harness}
ROOT=$(git -C "$D" rev-parse --show-toplevel)
LABEL=$1; PROPS=$2; shift 2
export BENCH_PG_EXTRA="shared_preload_libraries=pg_stat_statements pg_stat_statements.track=all track_io_timing=on"
export JAVA_TOOL_OPTIONS="-Dtandem.spike.cycleTiming=true -Dtandem.spike.cycleTiming.aggregate=S3-bench-agg-0 -Dtandem.spike.cycleTiming.dir=$R/${LABEL}-cycle $PROPS"
TREE=${TANDEM_TREE:-$ROOT}
echo "$(date +%T) start $LABEL props:[$PROPS]${TANDEM_TREE:+ tree:[$TANDEM_TREE]} $*" | tee -a "$R/progress.txt"
"$D/pgss-sampler.sh" "$R/${LABEL}_claim.csv" &
p=$!
(cd "$HARNESS" && TANDEM_HOME="$TREE" ./benchmark/run-arm.sh tandem "$R" "$LABEL" --workers=8 --poll-floor-ms=10 "$@")
rc=$?
kill "$p" 2>/dev/null; wait "$p" 2>/dev/null
echo "$(date +%T) end $LABEL rc:$rc" | tee -a "$R/progress.txt"
