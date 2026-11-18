#!/usr/bin/env bash
# Step 4: the tightened cycle with the idle backoff left at the floor by a cycle that wrote acks (K) against the
# tightened cycle (B) and the spike as it is (A), same build, one session. S2 at 400/s for 120 s with 8 workers in
# the order A B K K B A, then S3 harsh in the order B K K B.
D="$(cd "$(dirname "$0")" && pwd)"
B="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true"
K="$B -Dtandem.spike.ackKeepsPollFloor=true"
S3=(--duration=60 --warmup=20 --rate=400 S3)
S2=(--duration=120 --warmup=20 --rates=400 S2)
"$D/run-one.sh" S2Ad "" "${S2[@]}"; "$D/run-one.sh" S2Bd "$B" "${S2[@]}"; "$D/run-one.sh" S2Ka "$K" "${S2[@]}"
"$D/run-one.sh" S2Kb "$K" "${S2[@]}"; "$D/run-one.sh" S2Be "$B" "${S2[@]}"; "$D/run-one.sh" S2Ae "" "${S2[@]}"
"$D/run-one.sh" S3Bc "$B" "${S3[@]}"; "$D/run-one.sh" S3Ka "$K" "${S3[@]}"
"$D/run-one.sh" S3Kb "$K" "${S3[@]}"; "$D/run-one.sh" S3Bd "$B" "${S3[@]}"
echo STEP4-DONE >> "$D/runs/progress.txt"
