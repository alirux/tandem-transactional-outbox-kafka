#!/usr/bin/env bash
# Step 11: which of arm C's six switches pay. Three arms on this tree's build, every run a run-one.sh run with the
# harness's generator on UPDATE ... RETURNING (-Dbench.generator.updateReturning=true, step 9):
#   O  every spike switch off (the spike's defaults)
#   R  tandem.spike.claimRun=16 alone
#   C  the six switches of step 7 (wakeOnCompletion, doneAndClaim, noReclaimAfterPartial, ackKeepsPollFloor,
#      claimStayBackoff, claimRun=16)
#   A        S3 harsh (400/s, 60 s, 20 s warmup) in the order O R C C R O (S3La S3Ua S3Ja S3Jb S3Ub S3Lb)
#   S        S2 at 400/s (120 s, 20 s warmup) in the order O R C C R O (S2La S2Ua S2Ja S2Jb S2Ub S2Lb)
#   P <label> <letters> [S2]  R plus the switches named by the letters (w wakeOnCompletion, d doneAndClaim,
#            n noReclaimAfterPartial, a ackKeepsPollFloor, s claimStayBackoff), one run under the given label, S3
#            harsh unless S2 is given. Runs of the step: one per single switch (S3Fw S3Fd S3Fn S3Fa S3Fs), a second for
#            those that differed from R (S3Id S3Ia S3Is), R+d+w (S3Ea S3Eb, S2Ea S2Eb), R+d+w+a (S3Za S3Zb, S2Za S2Zb),
#            R+d on S2 (S2Fd), a third R run of S2 (P S2Uc "" S2), and C without claimStayBackoff, R+d+w+a+n (S3Sa
#            S3Sb, S2Sa S2Sb)
# Before each run, macOS's knowledgeconstructiond is stopped if it uses more than 20 percent of a core (plain killall),
# XprotectService is waited for (up to 60 s) while above 20 percent, and the host's busiest processes are noted in
# runs/progress.txt.
# usage: run-step11.sh A | S | P <label> <letters> [S2]
set -u
D="$(cd "$(dirname "$0")" && pwd)"; P="$D/runs/progress.txt"
NEW="-Dbench.generator.updateReturning=true"
O="$NEW"
R="-Dtandem.spike.claimRun=16 $NEW"
C="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true -Dtandem.spike.ackKeepsPollFloor=true -Dtandem.spike.claimStayBackoff=true -Dtandem.spike.claimRun=16 $NEW"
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
  echo "$(date +%T) host check before $1: $(ps -Ao pcpu,comm -r | sed -n 2,4p | awk '{printf "%s %s; ", $1, $2}')" >> "$P"
}

one() { quiet "$1"; "$D/run-one.sh" "$1" "$2" "${@:3}"; }

case "${1:-}" in
  A) one S3La "$O" "${S3[@]}"; one S3Ua "$R" "${S3[@]}"; one S3Ja "$C" "${S3[@]}"
     one S3Jb "$C" "${S3[@]}"; one S3Ub "$R" "${S3[@]}"; one S3Lb "$O" "${S3[@]}";;
  S) one S2La "$O" "${S2[@]}"; one S2Ua "$R" "${S2[@]}"; one S2Ja "$C" "${S2[@]}"
     one S2Jb "$C" "${S2[@]}"; one S2Ub "$R" "${S2[@]}"; one S2Lb "$O" "${S2[@]}";;
  P) [ -n "${2:-}" ] || { echo "usage: run-step11.sh P <label> <letters> [S2]" >&2; exit 2; }
     extra=""
     for c in $(printf %s "$3" | fold -w1); do
       case "$c" in
         w) x=wakeOnCompletion;; d) x=doneAndClaim;; n) x=noReclaimAfterPartial;; a) x=ackKeepsPollFloor;;
         s) x=claimStayBackoff;; *) echo "unknown switch $c" >&2; exit 2;;
       esac
       extra="$extra-Dtandem.spike.$x=true "
     done
     if [ "${4:-}" = S2 ]; then one "$2" "$extra$R" "${S2[@]}"; else one "$2" "$extra$R" "${S3[@]}"; fi;;
  *) echo "usage: run-step11.sh A | S | P <label> <letters> [S2]" >&2; exit 2;;
esac
echo "STEP11-$1${2:+-$2}-DONE" >> "$P"
