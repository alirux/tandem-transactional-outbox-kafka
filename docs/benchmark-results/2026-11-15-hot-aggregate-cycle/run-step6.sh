#!/usr/bin/env bash
# Step 6: the run claim (C: R and tandem.spike.claimRun=16) against the five switches of step 5 (R), same build, one
# session per phase. "main": S3 harsh in the order R C C R, then S2 at 400/s for 120 s in the order R C C R (labels
# S3Rc S3Ca S3Cb S3Rd, S2Rc S2Ca S2Cb S2Rd), on the first build of the run claim, whose id-ordered head gate was
# CLAIM_SQL's NOT EXISTS. "main2": the same sequence on the build with the backward head gate (labels S3Re S3Ga S3Gb
# S3Rf, S2Re S2Ga S2Gb S2Rf). "main3": the same sequence on the build whose two probes are row comparisons that only
# idx_tandem_outbox_aggregate can serve (labels S3Rg S3Va S3Vb S3Rh, S2Rg S2Va S2Vb S2Rh). "high": S3 at 800/s, C only
# (that third build), twice; run only once "main3" is clean (no duplicate, loss or ordering violation).
# usage: run-step6.sh main|main2|main3|high
D="$(cd "$(dirname "$0")" && pwd)"
R="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true -Dtandem.spike.ackKeepsPollFloor=true -Dtandem.spike.claimStayBackoff=true"
C="$R -Dtandem.spike.claimRun=16"
S3=(--duration=60 --warmup=20 --rate=400 S3)
S2=(--duration=120 --warmup=20 --rates=400 S2)
S3H=(--duration=60 --warmup=20 --rate=800 S3)
case "${1:-}" in
  main)
    "$D/run-one.sh" S3Rc "$R" "${S3[@]}"; "$D/run-one.sh" S3Ca "$C" "${S3[@]}"
    "$D/run-one.sh" S3Cb "$C" "${S3[@]}"; "$D/run-one.sh" S3Rd "$R" "${S3[@]}"
    "$D/run-one.sh" S2Rc "$R" "${S2[@]}"; "$D/run-one.sh" S2Ca "$C" "${S2[@]}"
    "$D/run-one.sh" S2Cb "$C" "${S2[@]}"; "$D/run-one.sh" S2Rd "$R" "${S2[@]}"
    echo STEP6-MAIN-DONE >> "$D/runs/progress.txt";;
  main2)
    "$D/run-one.sh" S3Re "$R" "${S3[@]}"; "$D/run-one.sh" S3Ga "$C" "${S3[@]}"
    "$D/run-one.sh" S3Gb "$C" "${S3[@]}"; "$D/run-one.sh" S3Rf "$R" "${S3[@]}"
    "$D/run-one.sh" S2Re "$R" "${S2[@]}"; "$D/run-one.sh" S2Ga "$C" "${S2[@]}"
    "$D/run-one.sh" S2Gb "$C" "${S2[@]}"; "$D/run-one.sh" S2Rf "$R" "${S2[@]}"
    echo STEP6-MAIN2-DONE >> "$D/runs/progress.txt";;
  main3)
    "$D/run-one.sh" S3Rg "$R" "${S3[@]}"; "$D/run-one.sh" S3Va "$C" "${S3[@]}"
    "$D/run-one.sh" S3Vb "$C" "${S3[@]}"; "$D/run-one.sh" S3Rh "$R" "${S3[@]}"
    "$D/run-one.sh" S2Rg "$R" "${S2[@]}"; "$D/run-one.sh" S2Va "$C" "${S2[@]}"
    "$D/run-one.sh" S2Vb "$C" "${S2[@]}"; "$D/run-one.sh" S2Rh "$R" "${S2[@]}"
    echo STEP6-MAIN3-DONE >> "$D/runs/progress.txt";;
  high)
    "$D/run-one.sh" S3Ha "$C" "${S3H[@]}"; "$D/run-one.sh" S3Hb "$C" "${S3H[@]}"
    echo STEP6-HIGH-DONE >> "$D/runs/progress.txt";;
  *) echo "usage: $0 main|main2|main3|high" >&2; exit 2;;
esac
