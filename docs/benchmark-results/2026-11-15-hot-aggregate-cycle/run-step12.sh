#!/usr/bin/env bash
# Step 12: the unified cycle (done and claim, wake on completion, the ack keeping the poll floor and no reclaim after
# a partial claim, all unconditional; the stay backoff removed), every run a run-one.sh run with the harness's
# generator on UPDATE ... RETURNING (-Dbench.generator.updateReturning=true, step 9). Three arms:
#   1   this tree's build with its defaults: a run of one row per aggregate, through the run claim's SQL
#   16  this tree's build with tandem.spike.claimRun=16
#   K   commit 23274b8 (the tree before step 12) with the four cycle switches of arm K plus no reclaim after partial
#       (wakeOnCompletion, doneAndClaim, ackKeepsPollFloor, noReclaimAfterPartial) and no run claim: the same cycle
#       with the earlier single-row claim statement. Its tree is K_TREE, made with
#       git archive 23274b8 | tar -x -C "$K_TREE" && (cd "$K_TREE" && ./gradlew :tandem-benchmark:installDist)
#   A        S3 harsh (400/s, 60 s, 20 s warmup) in the order 1 16 K K 16 1 (S3e1a S3e16a S3eKa S3eKb S3e16b S3e1b)
#   S        S2 at 400/s (120 s, 20 s warmup) in the same order (S2e1a S2e16a S2eKa S2eKb S2e16b S2e1b)
# Before each run, macOS's knowledgeconstructiond is stopped if it uses more than 20 percent of a core (plain killall),
# XprotectService is waited for (up to 60 s) while above 20 percent, and the host's busiest processes are noted in
# runs/progress.txt.
# usage: K_TREE=<dir> run-step12.sh A | S
set -u
D="$(cd "$(dirname "$0")" && pwd)"; P="$D/runs/progress.txt"
: "${K_TREE:?K_TREE must name the exported tree of commit 23274b8}"
NEW="-Dbench.generator.updateReturning=true"
ONE="$NEW"
RUN16="-Dtandem.spike.claimRun=16 $NEW"
K="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.ackKeepsPollFloor=true -Dtandem.spike.noReclaimAfterPartial=true $NEW"
S3=(--duration=60 --warmup=20 --rate=400 S3)
S2=(--duration=120 --warmup=20 --rates=400 S2)

busiest() { ps -Ao pcpu,comm | awk -v p="$1" '$0 ~ p {print int($1)}' | sort -rn | head -1; }

quiet() {
  for _ in $(seq 1 24); do
    k=$(busiest knowledgeconstructiond)
    [ "${k:-0}" -le 20 ] && break
    echo "$(date +%T) knowledgeconstructiond at ${k} percent before $1: killall" >> "$P"
    killall knowledgeconstructiond 2>/dev/null; sleep 5
  done
  for _ in $(seq 1 12); do
    x=$(busiest XprotectService)
    [ "${x:-0}" -le 20 ] && break
    echo "$(date +%T) XprotectService at ${x} percent before $1: waiting" >> "$P"
    sleep 5
  done
  echo "$(date +%T) host check before $1: $(ps -Ao pcpu,comm -r | sed -n 2,6p | awk '{printf "%s %s; ", $1, $2}')" >> "$P"
}

one() { quiet "$1"; "$D/run-one.sh" "$1" "$2" "${@:3}"; }
k() { quiet "$1"; TANDEM_TREE="$K_TREE" "$D/run-one.sh" "$1" "$2" "${@:3}"; }

case "${1:-}" in
  A) one S3e1a "$ONE" "${S3[@]}"; one S3e16a "$RUN16" "${S3[@]}"; k S3eKa "$K" "${S3[@]}"
     k S3eKb "$K" "${S3[@]}"; one S3e16b "$RUN16" "${S3[@]}"; one S3e1b "$ONE" "${S3[@]}";;
  S) one S2e1a "$ONE" "${S2[@]}"; one S2e16a "$RUN16" "${S2[@]}"; k S2eKa "$K" "${S2[@]}"
     k S2eKb "$K" "${S2[@]}"; one S2e16b "$RUN16" "${S2[@]}"; one S2e1b "$ONE" "${S2[@]}";;
  *) echo "usage: K_TREE=<dir> run-step12.sh A | S" >&2; exit 2;;
esac
echo "STEP12-$1-DONE" >> "$P"
