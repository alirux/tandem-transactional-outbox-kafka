#!/usr/bin/env bash
# Step 1: the hot aggregate's cycle on the spike as it is (every tandem.spike B switch off), S3 harsh twice.
D="$(cd "$(dirname "$0")" && pwd)"
S3=(--duration=60 --warmup=20 --rate=400 S3)
"$D/run-one.sh" S3Ca "" "${S3[@]}"
"$D/run-one.sh" S3Cb "" "${S3[@]}"
echo ALL-DONE >> "$D/runs/progress.txt"
