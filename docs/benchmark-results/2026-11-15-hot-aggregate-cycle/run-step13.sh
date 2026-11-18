#!/usr/bin/env bash
# Step 13: the adaptive claim on (the default) against off (tandem.spike.claim=by-id, every claim the id-ordered
# statement), each with the default run of 1 and with tandem.spike.claimRun=16, on this tree's build. Every run has the
# harness's generator on UPDATE ... RETURNING (-Dbench.generator.updateReturning=true, step 9). Arms:
#   A1   defaults: adaptive claim, run of 1
#   I1   tandem.spike.claim=by-id
#   A16  tandem.spike.claimRun=16
#   I16  tandem.spike.claim=by-id and tandem.spike.claimRun=16
# Phases (labels are <scenario><series><arm><a|b>):
#   S  S2 at 400/s, 120 s, 20 s warmup, 8 workers: A1 I1 A16 I16 I1 A1 (S2gA1a S2gI1a S2gA16a S2gI16a S2gI1b S2gA1b)
#   A  S3 harsh, 400/s for 60 s, 20 s warmup: A1 I1 A16 I16 I16 A16 I1 A1 (S3gA1a ... S3gA1b)
#   R  S1 ramp with 2 workers (--workers=2 --duration=120 S1), the configuration whose collapse the adaptive claim was
#      measured against (2026-11-09-adaptive-claim): A1 I1 A16 I16 (S1gA1a ...)
#   O  S11, the relay stopped for 300 s at 200/s (--rate=200 --cells=relay-stop:300 S11): A1 I1 A16 I16 (S11gA1a ...)
#   P  a hot backlog before the relay can claim it: S3 at 200/s for 90 s, the Kafka broker paused 20 s from 20 s into
#      the window (pause13.sh), the queue read every second (hold10.sh with no hold): A1 I1 A16 I16 (S3pA1a ...)
#   H  a snapshot held open 45 s from 30 s into a 120 s window (hold10.sh), every run a run-diag13.sh run (the step 8
#      samplers, which analyse10.py reads): S2 at 400/s with A1 and I1 (S2hA1a S2hI1a), the S3 mix at 300/s with A16 and
#      I16 (S3hA16a S3hI16a)
#   X <label> <arm> <phase letter>  one more run of one arm in one phase's scenario
# Before each run, macOS's knowledgeconstructiond is stopped if it uses more than 20 percent of a core (plain killall),
# XprotectService and mediaanalysisd are waited for (up to 60 s in all) while above 20 percent, spotlightknowledged the
# same way but only once per invocation (it used a full core for hours before the step, so waiting before every run would
# only lengthen the session), and the host's busiest processes are noted in runs/progress.txt.
# usage: run-step13.sh S | A | R | O | P | H | X <label> <arm> <S|A|R|O|P|H> [...]   (phases run in the order given)
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"; P="$R/progress.txt"; mkdir -p "$R"
NEW="-Dbench.generator.updateReturning=true"

props() {
  case "$1" in
    A1) echo "$NEW";;
    I1) echo "-Dtandem.spike.claim=by-id $NEW";;
    A16) echo "-Dtandem.spike.claimRun=16 $NEW";;
    I16) echo "-Dtandem.spike.claim=by-id -Dtandem.spike.claimRun=16 $NEW";;
    *) echo "unknown arm $1" >&2; exit 2;;
  esac
}

S2=(--duration=120 --warmup=20 --rates=400 S2)
S3=(--duration=60 --warmup=20 --rate=400 S3)
S1W2=(--workers=2 --duration=120 S1)
S11=(--warmup=20 --rate=200 --cells=relay-stop:300 S11)
S3P=(--duration=90 --warmup=20 --rate=200 S3)
S3H=(--duration=120 --warmup=20 --rate=300 S3)

busiest() { ps -Ao pcpu,comm | awk -v p="$1" '$0 ~ p {print int($1)}' | sort -rn | head -1; }

SPOTLIGHT_WAITED=""
quiet() {
  for _ in $(seq 1 24); do
    k=$(busiest knowledgeconstructiond)
    [ "${k:-0}" -le 20 ] && break
    echo "$(date +%T) knowledgeconstructiond at ${k} percent before $1: killall" >> "$P"
    killall knowledgeconstructiond 2>/dev/null; sleep 5
  done
  for _ in $(seq 1 12); do
    busy=""
    ds="XprotectService mediaanalysisd"; [ -z "$SPOTLIGHT_WAITED" ] && ds="$ds spotlightknowledged"
    for d in $ds; do
      x=$(busiest "$d"); [ "${x:-0}" -gt 20 ] && busy="$busy $d:${x}"
    done
    [ -z "$busy" ] && break
    echo "$(date +%T) busy before $1:$busy, waiting" >> "$P"
    sleep 5
  done
  SPOTLIGHT_WAITED=1
  echo "$(date +%T) host check before $1: $(ps -Ao pcpu,comm -r | sed -n 2,6p | awk '{printf "%s %s; ", $1, $2}')" >> "$P"
}

# one <label> <arm> <phase letter>
one() {
  local label=$1 arm=$2 ph=$3
  quiet "$label"
  case "$ph" in
    S) "$D/run-one.sh" "$label" "$(props "$arm")" "${S2[@]}";;
    A) "$D/run-one.sh" "$label" "$(props "$arm")" "${S3[@]}";;
    R) "$D/run-one.sh" "$label" "$(props "$arm")" "${S1W2[@]}";;
    O) "$D/run-one.sh" "$label" "$(props "$arm")" "${S11[@]}";;
    P) echo "$(date +%T) pause $label start_s:20 pause_s:20" >> "$P"
       "$D/hold10.sh" "$R" "$label" 30 0 &
       local q=$!
       "$D/pause13.sh" "$R" "$label" 20 20 &
       local k=$!
       "$D/run-one.sh" "$label" "$(props "$arm")" "${S3P[@]}"
       wait "$k" "$q";;
    H) echo "$(date +%T) hold $label start_s:30 hold_s:45" >> "$P"
       "$D/hold10.sh" "$R" "$label" 30 45 &
       local h=$!
       case "$label" in
         S2*) "$D/run-diag13.sh" "$label" "$(props "$arm")" "${S2[@]}";;
         *) "$D/run-diag13.sh" "$label" "$(props "$arm")" "${S3H[@]}";;
       esac
       wait "$h";;
  esac
}

while [ $# -gt 0 ]; do
  ph=$1; shift
  case "$ph" in
    S) one S2gA1a A1 S; one S2gI1a I1 S; one S2gA16a A16 S; one S2gI16a I16 S; one S2gI1b I1 S; one S2gA1b A1 S;;
    A) one S3gA1a A1 A; one S3gI1a I1 A; one S3gA16a A16 A; one S3gI16a I16 A
       one S3gI16b I16 A; one S3gA16b A16 A; one S3gI1b I1 A; one S3gA1b A1 A;;
    R) one S1gA1a A1 R; one S1gI1a I1 R; one S1gA16a A16 R; one S1gI16a I16 R;;
    O) one S11gA1a A1 O; one S11gI1a I1 O; one S11gA16a A16 O; one S11gI16a I16 O;;
    P) one S3pA1a A1 P; one S3pI1a I1 P; one S3pA16a A16 P; one S3pI16a I16 P;;
    H) one S2hA1a A1 H; one S2hI1a I1 H; one S3hA16a A16 H; one S3hI16a I16 H;;
    X) one "$1" "$2" "$3"; shift 3;;
    *) echo "usage: run-step13.sh S | A | R | O | P | H | X <label> <arm> <phase> [...]" >&2; exit 2;;
  esac
  echo "$(date +%T) STEP13-$ph-DONE" >> "$P"
done
echo "$(date +%T) STEP13-ALL-DONE" >> "$P"
