#!/usr/bin/env bash
# Step 13: a hot backlog that exists before the relay can claim it. The harness has no scenario that stops the relay
# while a hot aggregate is written, so the Kafka broker's container is paused (docker pause) for <pause> seconds from
# <start> seconds into the measured window: every send in flight waits, every worker stays at its capacity, nothing is
# marked DONE, and the hot aggregate's rows queue behind its head as they would behind a stopped relay. The pause stays
# under the harness's 30 s delivery timeout, so no send fails and no row is retried. The harness's own consumer reads
# from the same broker, so its latencies include the pause.
#   <label>_pause.log  the host's epoch ms when the pause started and ended
# usage: pause13.sh <runs dir> <label> <start s> <pause s> [warmup s, default 20]
set -u
R=$1; LABEL=$2; START=$3; PAUSE=$4; WARM=${5:-20}
now_ms() { python3 -I -c 'import time; print(int(time.time() * 1000))'; }
LOG="$R/${LABEL}_driver.log"
for _ in $(seq 1 1200); do
  grep -qE -- '--- S[0-9]+ ---' "$LOG" 2>/dev/null && break; sleep 0.2
done
t_scen=$(now_ms)
kid=$(docker ps --filter label=org.testcontainers=true --format '{{.ID}} {{.Image}}' | awk '$2 ~ /kafka/ {print $1; exit}')
[ -z "$kid" ] && { echo "no kafka container" > "$R/${LABEL}_pause.log"; exit 1; }
sleep "$(python3 -I -c "print(max(0, $WARM + $START - ($(now_ms) - $t_scen) / 1000))")"
echo "pause_start_ms $(now_ms) planned_start_s:$START pause_s:$PAUSE container:$kid" > "$R/${LABEL}_pause.log"
docker pause "$kid" >> "$R/${LABEL}_pause.log" 2>&1
sleep "$PAUSE"
docker unpause "$kid" >> "$R/${LABEL}_pause.log" 2>&1
echo "pause_end_ms $(now_ms)" >> "$R/${LABEL}_pause.log"
