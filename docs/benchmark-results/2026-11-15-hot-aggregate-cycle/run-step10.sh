#!/usr/bin/env bash
# Step 10: the relay's claim while another session holds a snapshot open. Every run is a run-diag8.sh run (the step 8
# samplers) with the harness's generator on UPDATE ... RETURNING (-Dbench.generator.updateReturning=true), a 120 s
# measured window after a 20 s warmup, and hold10.sh beside it: a REPEATABLE READ transaction holding its snapshot from
# 30 s into the window for <hold> seconds (none in a control run), and the queue read every second.
#   A        arm C, S3 at 300/s: control (S3Ya), held 45 s (S3Yb), held 20 s (S3Yc)
#   M <rate> S3 at <rate>/s: main (a checkout of main, MAIN_TREE) control (S3Ma), main held 45 s (S3Mb), arm C held
#            45 s (S3Yd)
#   P <rate> <label>  one control run of main at S3 <rate>/s, to find the rate main sustains (S3Mp at 100/s)
#   S        arm C, S2 at 400/s held 45 s (S2Ya), then its control (S2Yb)
#   T        arm C, S2 at 400/s held 20 s (S2Yc)
#   E        arm C, S3 at 300/s held 45 s with explain10.sh at 20, 40, 70, 85 and 105 s of the window (S3Ye)
# Before each run, macOS's knowledgeconstructiond is stopped if it uses more than 20 percent of a core (plain killall),
# and the host's busiest processes are noted in runs/progress.txt.
# usage: run-step10.sh A | M <rate> | P <rate> <label> | S | T | E
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R="$D/runs"; P="$R/progress.txt"
export GEN_PROPS="-Dbench.generator.updateReturning=true"
MAIN=${MAIN_TREE:?directory of a checkout of main at 9bfc92d}

quiet() {
  for _ in $(seq 1 24); do
    k=$(ps -Ao pcpu,comm | awk '/knowledgeconstructiond/ {print int($1)}' | sort -rn | head -1)
    [ "${k:-0}" -le 20 ] && break
    echo "$(date +%T) knowledgeconstructiond at ${k} percent before $1: killall" >> "$P"
    killall knowledgeconstructiond 2>/dev/null; sleep 5
  done
  echo "$(date +%T) host check before $1: $(ps -Ao pcpu,comm -r | sed -n 2,4p | awk '{printf "%s %s; ", $1, $2}')" >> "$P"
}

# one <label> <arm C|main> <hold s> <driver flags...>
one() {
  local label=$1 arm=$2 hold=$3; shift 3
  quiet "$label"
  echo "$(date +%T) hold $label start_s:30 hold_s:$hold" >> "$P"
  "$D/hold10.sh" "$R" "$label" 30 "$hold" &
  local h=$!
  if [ "$arm" = main ]; then
    TANDEM_TREE=$MAIN "$D/run-diag8.sh" "$label" main "" "$@"
  else
    "$D/run-diag8.sh" "$label" C "" "$@"
  fi
  wait "$h"
}

S3() { echo --duration=120 --warmup=20 --rate="$1" S3; }

case "${1:-}" in
  A) one S3Ya C 0 $(S3 300); one S3Yb C 45 $(S3 300); one S3Yc C 20 $(S3 300);;
  M) [ -n "${2:-}" ] || { echo "usage: run-step10.sh M <rate>" >&2; exit 2; }
     one S3Ma main 0 $(S3 "$2"); one S3Mb main 45 $(S3 "$2"); one S3Yd C 45 $(S3 "$2");;
  T) one S2Yc C 20 --duration=120 --warmup=20 --rates=400 S2;;
  P) one "$3" main 0 $(S3 "$2");;
  S) one S2Ya C 45 --duration=120 --warmup=20 --rates=400 S2; one S2Yb C 0 --duration=120 --warmup=20 --rates=400 S2;;
  E) (
       L="$R/S3Ye_driver.log"
       for _ in $(seq 1 600); do grep -qE -- '--- S[0-9]+ ---' "$L" 2>/dev/null && break; sleep 0.2; done
       t=0
       for x in 40:before20 60:held10 90:held40 105:after10 125:after30; do
         s=${x%%:*}; sleep $((s - t)); t=$s
         "$D/explain10.sh" "$R" S3Ye "${x#*:}"
       done
     ) &
     e=$!
     one S3Ye C 45 $(S3 300); wait "$e";;
  *) echo "usage: run-step10.sh A | M <rate> | P <rate> <label> | S | T | E" >&2; exit 2;;
esac
echo "STEP10-$1-DONE" >> "$P"
