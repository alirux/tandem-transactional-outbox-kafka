#!/usr/bin/env bash
# Step 9: the benchmark harness's generator locking and bumping the aggregate row in one statement
# (UPDATE bench_aggregate SET version = version + 1 ... RETURNING version, switched on by the system property
# bench.generator.updateReturning=true in JAVA_TOOL_OPTIONS) instead of SELECT ... FOR UPDATE then UPDATE.
# Arm C throughout (the six switches of step 7), on the working tree's build.
#   A  S3 harsh at 400/s, 60 s, run-one.sh, old and new generator in the order old new new old (S3Oa S3Na S3Nb S3Ob)
#   B  one run-diag8.sh run of the same scenario with the new generator (S3Qa)
#   D  S2 at 400/s, 120 s, run-one.sh, old then new (S2Oa S2Na)
# Before each run, macOS's knowledgeconstructiond is stopped if it uses more than 20 percent of a core (plain killall),
# and the host's busiest processes are noted in runs/progress.txt.
# usage: run-step9.sh A|B|D
set -u
D="$(cd "$(dirname "$0")" && pwd)"; P="$D/runs/progress.txt"
C="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true -Dtandem.spike.ackKeepsPollFloor=true -Dtandem.spike.claimStayBackoff=true -Dtandem.spike.claimRun=16"
NEW="-Dbench.generator.updateReturning=true"
S3=(--duration=60 --warmup=20 --rate=400 S3)
S2=(--duration=120 --warmup=20 --rates=400 S2)

quiet() {
  for _ in $(seq 1 24); do
    k=$(ps -Ao pcpu,comm | awk '/knowledgeconstructiond/ {print int($1)}' | sort -rn | head -1)
    [ "${k:-0}" -le 20 ] && break
    echo "$(date +%T) knowledgeconstructiond at ${k} percent before $1: killall" >> "$P"
    killall knowledgeconstructiond 2>/dev/null; sleep 5
  done
  echo "$(date +%T) host check before $1: $(ps -Ao pcpu,comm -r | sed -n 2,4p | awk '{printf "%s %s; ", $1, $2}')" >> "$P"
}

case "${1:-}" in
  A) for x in "S3Oa:" "S3Na:$NEW" "S3Nb:$NEW" "S3Ob:"; do
       l=${x%%:*}; g=${x#*:}; quiet "$l"; "$D/run-one.sh" "$l" "$C $g" "${S3[@]}"
     done;;
  B) quiet S3Qa; GEN_PROPS="$NEW" "$D/run-diag8.sh" S3Qa C "" "${S3[@]}";;
  D) for x in "S2Oa:" "S2Na:$NEW"; do
       l=${x%%:*}; g=${x#*:}; quiet "$l"; "$D/run-one.sh" "$l" "$C $g" "${S2[@]}"
     done;;
  *) echo "usage: run-step9.sh A|B|D" >&2; exit 2;;
esac
echo "STEP9-$1-DONE" >> "$P"
