#!/usr/bin/env bash
# Step 15: the run length of the one claim statement. Every arm is this tree's build with the adaptive claim off
# (tandem.spike.claim=by-id, every claim CLAIM_RUN_SQL) and tandem.spike.claimRun=N, and the harness's generator on
# UPDATE ... RETURNING (-Dbench.generator.updateReturning=true, step 9). Arms R4, R8, R10 and R16 (N = 4, 8, 10, 16;
# R16 runs the same SQL as step 13's I16). Phases (labels are <scenario><series><arm><a|b>), the arms in ABBA order:
#   A  S3 harsh, 400/s for 60 s: R4 R8 R10 R16 R16 R10 R8 R4 (S3rR4a ... S3rR4b)
#   P  S3 at 200/s for 90 s, the Kafka broker paused 20 s from 20 s into the window (pause13.sh, hold10.sh reading the
#      queue): R4 R8 R10 R16 R16 R10 R8 R4 (S3sR4a ... S3sR4b)
#   S  S2 at 400/s, 120 s, 20 s warmup: R4 R8 R10 R16 (S2rR4a ... S2rR16a)
#   H  S2 at 400/s with a snapshot held 45 s from 30 s into a 120 s window (hold10.sh, run-diag13.sh):
#      R16 R10 R8 R4 (S2sR16a ... S2sR4a), the reverse of S
# Step 16 adds arms R24 and R32 (N = 24, 32) with R16 as the same session's reference, labels ending in 6:
#   A6  S3 harsh: R16 R24 R32 R32 R24 R16 (S3rR16a6 ... S3rR16b6)
#   P6  the broker pause: R16 R24 R32 R32 R24 R16 (S3sR16a6 ... S3sR16b6)
#   S6  S2: R16 R24 R32 (S2rR16a6 S2rR24a6 S2rR32a6)
#   H6  S2 with the held snapshot: R24 R16 R32 (S2sR24a6 S2sR16a6 S2sR32a6), not monotone in N
#   X <label> <arm> <phase letter>  one more run
# Before each run, knowledgeconstructiond is stopped above 20 percent of a core (plain killall); XprotectService,
# mediaanalysisd, spotlightknowledged, syspolicyd and the processes named in EXTRA_WAIT (an application updater; the
# last two since step 16) are
# waited for up to 60 s in all while above 20 percent, then the run starts
# anyway; the host's busiest processes are noted in runs/progress.txt.
# usage: run-step15.sh A | P | S | H | A6 | P6 | S6 | H6 | X <label> <arm> <phase> [...]   (phases run in the order given)
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"; P="$R/progress.txt"; mkdir -p "$R"
NEW="-Dbench.generator.updateReturning=true"

props() {
  case "$1" in
    R4|R8|R10|R16|R24|R32) echo "-Dtandem.spike.claim=by-id -Dtandem.spike.claimRun=${1#R} $NEW";;
    *) echo "unknown arm $1" >&2; exit 2;;
  esac
}

S2=(--duration=120 --warmup=20 --rates=400 S2)
S3=(--duration=60 --warmup=20 --rate=400 S3)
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
    for d in XprotectService mediaanalysisd spotlightknowledged syspolicyd ${EXTRA_WAIT:-}; do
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
  local label=$1 arm=$2 ph=$3
  quiet "$label"
  case "$ph" in
    S) "$D/run-one.sh" "$label" "$(props "$arm")" "${S2[@]}";;
    A) "$D/run-one.sh" "$label" "$(props "$arm")" "${S3[@]}";;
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
       "$D/run-diag13.sh" "$label" "$(props "$arm")" "${S2[@]}"
       wait "$h";;
  esac
}

abba() { local s=$1 ph=$2; for a in R4 R8 R10 R16; do one "${s}${a}a" "$a" "$ph"; done
                           for a in R16 R10 R8 R4; do one "${s}${a}b" "$a" "$ph"; done; }

while [ $# -gt 0 ]; do
  ph=$1; shift
  case "$ph" in
    A) abba S3r A;;
    P) abba S3s P;;
    S) for a in R4 R8 R10 R16; do one "S2r${a}a" "$a" S; done;;
    H) for a in R16 R10 R8 R4; do one "S2s${a}a" "$a" H; done;;
    A6) for a in R16 R24 R32; do one "S3r${a}a6" "$a" A; done; for a in R32 R24 R16; do one "S3r${a}b6" "$a" A; done;;
    P6) for a in R16 R24 R32; do one "S3s${a}a6" "$a" P; done; for a in R32 R24 R16; do one "S3s${a}b6" "$a" P; done;;
    S6) for a in R16 R24 R32; do one "S2r${a}a6" "$a" S; done;;
    H6) for a in R24 R16 R32; do one "S2s${a}a6" "$a" H; done;;
    X) one "$1" "$2" "$3"; shift 3;;
    *) echo "usage: run-step15.sh A | P | S | H | A6 | P6 | S6 | H6 | X <label> <arm> <phase> [...]" >&2; exit 2;;
  esac
  echo "$(date +%T) STEP15-$ph-DONE" >> "$P"
done
echo "$(date +%T) STEP15-ALL-DONE" >> "$P"
