#!/usr/bin/env bash
# Step 3: the tightened cycle (B: wake on completion, mark DONE and claim in one transaction, no immediate second
# claim after a partial one) against the spike as it is (A: all three off), same build, order A B B A per scenario
# in one session: S3 harsh, then S2 at 400/s for 120 s with 8 workers. Then one S3 run per single B item.
# usage: run-step3.sh [abba|single|all]   (default all)
D="$(cd "$(dirname "$0")" && pwd)"
W=-Dtandem.spike.wakeOnCompletion=true
C=-Dtandem.spike.doneAndClaim=true
N=-Dtandem.spike.noReclaimAfterPartial=true
B="$W $C $N"
S3=(--duration=60 --warmup=20 --rate=400 S3)
S2=(--duration=120 --warmup=20 --rates=400 S2)
what=${1:-all}
if [ "$what" = abba ] || [ "$what" = all ]; then
  "$D/run-one.sh" S3Aa "" "${S3[@]}"; "$D/run-one.sh" S3Ba "$B" "${S3[@]}"
  "$D/run-one.sh" S3Bb "$B" "${S3[@]}"; "$D/run-one.sh" S3Ab "" "${S3[@]}"
  "$D/run-one.sh" S2Aa "" "${S2[@]}"; "$D/run-one.sh" S2Ba "$B" "${S2[@]}"
  "$D/run-one.sh" S2Bb "$B" "${S2[@]}"; "$D/run-one.sh" S2Ab "" "${S2[@]}"
fi
if [ "$what" = single ] || [ "$what" = all ]; then
  "$D/run-one.sh" S3W "$W" "${S3[@]}"; "$D/run-one.sh" S3D "$C" "${S3[@]}"; "$D/run-one.sh" S3N "$N" "${S3[@]}"
fi
echo ALL-DONE >> "$D/runs/progress.txt"
