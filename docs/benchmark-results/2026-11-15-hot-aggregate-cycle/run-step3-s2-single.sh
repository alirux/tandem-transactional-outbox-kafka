#!/usr/bin/env bash
# Step 3, attribution in the common case: one S2 run (400/s, 120 s, 8 workers) per single B item, then one more
# A and B pair to bracket them in the same session.
D="$(cd "$(dirname "$0")" && pwd)"
W=-Dtandem.spike.wakeOnCompletion=true
C=-Dtandem.spike.doneAndClaim=true
N=-Dtandem.spike.noReclaimAfterPartial=true
S2=(--duration=120 --warmup=20 --rates=400 S2)
"$D/run-one.sh" S2W "$W" "${S2[@]}"; "$D/run-one.sh" S2D "$C" "${S2[@]}"; "$D/run-one.sh" S2N "$N" "${S2[@]}"
"$D/run-one.sh" S2Ac "" "${S2[@]}"; "$D/run-one.sh" S2Bc "$W $C $N" "${S2[@]}"
echo S2-SINGLE-DONE >> "$D/runs/progress.txt"
