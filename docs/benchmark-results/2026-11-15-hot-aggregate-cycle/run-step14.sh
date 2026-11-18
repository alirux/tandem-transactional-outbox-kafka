#!/usr/bin/env bash
# Step 14: one claim statement for every run length, without the adaptive claim. A variant tree (a scratch copy of this
# working tree with the claim's routing changed so that a run of 1 also runs CLAIM_RUN_SQL, CLAIM_RUN_BY_AGGREGATE_SQL in
# by-aggregate mode; the diff is in step 14 of the README) against this tree's build as it is. Every run has the
# harness's generator on UPDATE ... RETURNING (-Dbench.generator.updateReturning=true, step 9). Arms:
#   V1   the variant, run of 1, tandem.spike.claim=by-id: one statement, no fallback (the candidate)
#   A1   this tree, defaults: CLAIM_SQL at a run of 1 with the adaptive claim (today's default)
#   V16  the variant, tandem.spike.claimRun=16 and by-id (the same SQL as step 13's I16)
# The variant's tree is V_TREE (default: the scratch copy the step ran, which a reboot may clear; recreate it from the
# diff). Phases (labels are <scenario><series><arm><a|b>):
#   S  S2 at 400/s, 120 s, 20 s warmup: V1 A1 A1 V1 (S2mV1a S2mA1a S2mA1b S2mV1b)
#   A  S3 harsh, 400/s for 60 s: V1 A1 A1 V1 (S3mV1a S3mA1a S3mA1b S3mV1b)
#   P  S3 at 200/s for 90 s, the Kafka broker paused 20 s from 20 s into the window (pause13.sh, hold10.sh reading the
#      queue): V1 A1 A1 V1 (S3nV1a S3nA1a S3nA1b S3nV1b)
#   H  S2 at 400/s with a snapshot held 45 s from 30 s into a 120 s window (hold10.sh, run-diag13.sh):
#      V1 A1 A1 V1 V16 (S2nV1a S2nA1a S2nA1b S2nV1b S2nV16a)
#   O  S11, the relay stopped 300 s at 200/s: V1 A1 (S11mV1a S11mA1a)
#   R  S1 ramp with 2 workers: V1 A1 (S1mV1a S1mA1a)
#   X <label> <arm> <phase letter>  one more run
# Before each run, knowledgeconstructiond is stopped above 20 percent of a core (plain killall); XprotectService,
# mediaanalysisd and spotlightknowledged are waited for up to 60 s in all while above 20 percent, then the run starts
# anyway; the host's busiest processes are noted in runs/progress.txt.
# usage: run-step14.sh S | A | P | H | O | R | X <label> <arm> <phase> [...]   (phases run in the order given)
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"; P="$R/progress.txt"; mkdir -p "$R"
V_TREE=${V_TREE:-/private/tmp/claude-503/-Users-alberto--claude-spares-spare-8FgTNj/8b7d3282-062f-4cc9-803e-6cade31651cd/scratchpad/tandem-v}
NEW="-Dbench.generator.updateReturning=true"

props() {
  case "$1" in
    V1) echo "-Dtandem.spike.claim=by-id $NEW";;
    A1) echo "$NEW";;
    V16) echo "-Dtandem.spike.claim=by-id -Dtandem.spike.claimRun=16 $NEW";;
    *) echo "unknown arm $1" >&2; exit 2;;
  esac
}
tree() { case "$1" in A1) echo "";; *) echo "$V_TREE";; esac; }

S2=(--duration=120 --warmup=20 --rates=400 S2)
S3=(--duration=60 --warmup=20 --rate=400 S3)
S1W2=(--workers=2 --duration=120 S1)
S11=(--warmup=20 --rate=200 --cells=relay-stop:300 S11)
S3P=(--duration=90 --warmup=20 --rate=200 S3)

busiest() { ps -Ao pcpu,comm | awk -v p="$1" '$0 ~ p {print int($1)}' | sort -rn | head -1; }

quiet() {
  for _ in $(seq 1 24); do
    k=$(busiest knowledgeconstructiond)
    [ "${k:-0}" -le 20 ] && break
    echo "$(date +%T) knowledgeconstructiond at ${k} percent before $1: killall" >> "$P"
    killall knowledgeconstructiond 2>/dev/null; sleep 5
  done
  for _ in $(seq 1 12); do
    busy=""
    for d in XprotectService mediaanalysisd spotlightknowledged; do
      x=$(busiest "$d"); [ "${x:-0}" -gt 20 ] && busy="$busy $d:${x}"
    done
    [ -z "$busy" ] && break
    echo "$(date +%T) busy before $1:$busy, waiting" >> "$P"
    sleep 5
  done
  echo "$(date +%T) host check before $1: $(ps -Ao pcpu,comm -r | sed -n 2,6p | awk '{printf "%s %s; ", $1, $2}')" >> "$P"
}

# one <label> <arm> <phase letter>
one() {
  local label=$1 arm=$2 ph=$3 t
  t=$(tree "$arm")
  quiet "$label"
  case "$ph" in
    S) TANDEM_TREE=$t "$D/run-one.sh" "$label" "$(props "$arm")" "${S2[@]}";;
    A) TANDEM_TREE=$t "$D/run-one.sh" "$label" "$(props "$arm")" "${S3[@]}";;
    R) TANDEM_TREE=$t "$D/run-one.sh" "$label" "$(props "$arm")" "${S1W2[@]}";;
    O) TANDEM_TREE=$t "$D/run-one.sh" "$label" "$(props "$arm")" "${S11[@]}";;
    P) echo "$(date +%T) pause $label start_s:20 pause_s:20" >> "$P"
       "$D/hold10.sh" "$R" "$label" 30 0 &
       local q=$!
       "$D/pause13.sh" "$R" "$label" 20 20 &
       local k=$!
       TANDEM_TREE=$t "$D/run-one.sh" "$label" "$(props "$arm")" "${S3P[@]}"
       wait "$k" "$q";;
    H) echo "$(date +%T) hold $label start_s:30 hold_s:45" >> "$P"
       "$D/hold10.sh" "$R" "$label" 30 45 &
       local h=$!
       TANDEM_TREE=$t "$D/run-diag13.sh" "$label" "$(props "$arm")" "${S2[@]}"
       wait "$h";;
  esac
}

while [ $# -gt 0 ]; do
  ph=$1; shift
  case "$ph" in
    S) one S2mV1a V1 S; one S2mA1a A1 S; one S2mA1b A1 S; one S2mV1b V1 S;;
    A) one S3mV1a V1 A; one S3mA1a A1 A; one S3mA1b A1 A; one S3mV1b V1 A;;
    P) one S3nV1a V1 P; one S3nA1a A1 P; one S3nA1b A1 P; one S3nV1b V1 P;;
    H) one S2nV1a V1 H; one S2nA1a A1 H; one S2nA1b A1 H; one S2nV1b V1 H; one S2nV16a V16 H;;
    O) one S11mV1a V1 O; one S11mA1a A1 O;;
    R) one S1mV1a V1 R; one S1mA1a A1 R;;
    X) one "$1" "$2" "$3"; shift 3;;
    *) echo "usage: run-step14.sh S | A | P | H | O | R | X <label> <arm> <phase> [...]" >&2; exit 2;;
  esac
  echo "$(date +%T) STEP14-$ph-DONE" >> "$P"
done
echo "$(date +%T) STEP14-ALL-DONE" >> "$P"
