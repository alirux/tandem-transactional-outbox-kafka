#!/usr/bin/env bash
# Step 5: the per-aggregate stay that doubles while the id-ordered claim after it stays slow and nearly empty (R) against
# the tightened cycle with the backoff switch (K), same build, one session. S3 harsh in the order K R R K, then S2 at
# 400/s for 120 s with 8 workers in the order K R R K.
D="$(cd "$(dirname "$0")" && pwd)"
K="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true -Dtandem.spike.ackKeepsPollFloor=true"
R="$K -Dtandem.spike.claimStayBackoff=true"
S3=(--duration=60 --warmup=20 --rate=400 S3)
S2=(--duration=120 --warmup=20 --rates=400 S2)
"$D/run-one.sh" S3Kc "$K" "${S3[@]}"; "$D/run-one.sh" S3Ra "$R" "${S3[@]}"
"$D/run-one.sh" S3Rb "$R" "${S3[@]}"; "$D/run-one.sh" S3Kd "$K" "${S3[@]}"
"$D/run-one.sh" S2Kc "$K" "${S2[@]}"; "$D/run-one.sh" S2Ra "$R" "${S2[@]}"
"$D/run-one.sh" S2Rb "$R" "${S2[@]}"; "$D/run-one.sh" S2Kd "$K" "${S2[@]}"
echo STEP5-DONE >> "$D/runs/progress.txt"
