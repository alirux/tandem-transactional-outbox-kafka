#!/usr/bin/env bash
# Step 7: the normal case after the last code changes of the day. S2 at 400/s for 120 s in the order R C C R, R the
# five switches of step 5 and C the same plus tandem.spike.claimRun=16 (labels S2Ri S2Ta S2Tb S2Rj), on the working
# tree's build of the evening (./gradlew :tandem-benchmark:installDist first).
# usage: run-step7.sh
D="$(cd "$(dirname "$0")" && pwd)"
R="-Dtandem.spike.wakeOnCompletion=true -Dtandem.spike.doneAndClaim=true -Dtandem.spike.noReclaimAfterPartial=true -Dtandem.spike.ackKeepsPollFloor=true -Dtandem.spike.claimStayBackoff=true"
C="$R -Dtandem.spike.claimRun=16"
S2=(--duration=120 --warmup=20 --rates=400 S2)
"$D/run-one.sh" S2Ri "$R" "${S2[@]}"; "$D/run-one.sh" S2Ta "$C" "${S2[@]}"
"$D/run-one.sh" S2Tb "$C" "${S2[@]}"; "$D/run-one.sh" S2Rj "$R" "${S2[@]}"
echo STEP7-DONE >> "$D/runs/progress.txt"
