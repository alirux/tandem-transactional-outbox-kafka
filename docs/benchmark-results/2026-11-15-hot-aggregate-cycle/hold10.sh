#!/usr/bin/env bash
# Step 10: holds a snapshot open on the run's PostgreSQL for a known span of the measured window, and samples the
# queue every second, in every run of the step (the control runs too, with no hold).
#   <label>_hold.log   the held transaction's own output, and the host's epoch ms when it started and ended
#   <label>_queue.tsv  every second, from one psql connection (\watch 1, each reading its own short transaction):
#                      the hot aggregate's committed writes (bench_aggregate.version), the PENDING and IN_FLIGHT rows
#                      of the hot aggregate and of the others and the age of the oldest unfinished row of each, then
#                      the held session's pid, backend_xmin and snapshot age (ms), and the oldest snapshot of every
#                      other client backend (ms), which shows whether anything else holds one.
# The held transaction is REPEATABLE READ, so its snapshot is taken by its first statement and kept until COMMIT:
#   BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM bench_aggregate; SELECT pg_sleep(<hold>); COMMIT;
# The hold starts <start> seconds after the measured window starts: the driver's "--- S3 ---" line marks the scenario's
# start, and the window starts after the warmup (20 s in every run of the step). The queue sampler runs with sequential
# and bitmap scans off, so it reads PENDING and IN_FLIGHT rows through the partial indexes on status = 0 and status = 1
# (idx_tandem_outbox_pending_id or _dispatch, and _inflight), never through idx_tandem_outbox_aggregate.
# usage: hold10.sh <runs dir> <label> <start s> <hold s, 0 for none> [warmup s, default 20]
set -u
R=$1; LABEL=$2; START=$3; HOLD=$4; WARM=${5:-20}
HOT=S3-bench-agg-0
now_ms() { python3 -I -c 'import time; print(int(time.time() * 1000))'; }
cid=""
for _ in $(seq 1 600); do
  cid=$(docker ps --filter label=org.testcontainers=true --format '{{.ID}} {{.Image}}' | awk '$2 ~ /^postgres:/ {print $1; exit}')
  [ -n "$cid" ] && break; sleep 1
done
[ -z "$cid" ] && exit 1
env=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$cid")
U=$(echo "$env" | sed -n 's/^POSTGRES_USER=//p'); U=${U:-postgres}
DB=$(echo "$env" | sed -n 's/^POSTGRES_DB=//p'); DB=${DB:-$U}
LOG="$R/${LABEL}_driver.log"
for _ in $(seq 1 600); do
  grep -qE -- '--- S[0-9]+ ---' "$LOG" 2>/dev/null && break; sleep 0.2
done
t_scen=$(now_ms)

QSQL="SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint,
  coalesce((SELECT version FROM bench_aggregate WHERE aggregate_id = '$HOT'), 0),
  (SELECT count(*) FROM tandem_outbox WHERE status = 0 AND aggregate_id = '$HOT'),
  (SELECT count(*) FROM tandem_outbox WHERE status = 0 AND aggregate_id <> '$HOT'),
  (SELECT count(*) FROM tandem_outbox WHERE status = 1 AND aggregate_id = '$HOT'),
  (SELECT count(*) FROM tandem_outbox WHERE status = 1 AND aggregate_id <> '$HOT'),
  coalesce((SELECT (extract(epoch FROM clock_timestamp() - min(created_at)) * 1000)::bigint FROM (
     SELECT created_at FROM tandem_outbox WHERE status = 0 AND aggregate_id = '$HOT'
     UNION ALL SELECT created_at FROM tandem_outbox WHERE status = 1 AND aggregate_id = '$HOT') h), 0),
  coalesce((SELECT (extract(epoch FROM clock_timestamp() - min(created_at)) * 1000)::bigint FROM (
     SELECT created_at FROM tandem_outbox WHERE status = 0 AND aggregate_id <> '$HOT'
     UNION ALL SELECT created_at FROM tandem_outbox WHERE status = 1 AND aggregate_id <> '$HOT') o), 0),
  coalesce((SELECT pid FROM pg_stat_activity WHERE application_name = 'step10-hold' LIMIT 1), 0),
  coalesce((SELECT backend_xmin::text FROM pg_stat_activity WHERE application_name = 'step10-hold' LIMIT 1), ''),
  coalesce((SELECT (extract(epoch FROM clock_timestamp() - xact_start) * 1000)::bigint FROM pg_stat_activity
             WHERE application_name = 'step10-hold' AND backend_xmin IS NOT NULL LIMIT 1), 0),
  coalesce((SELECT max(extract(epoch FROM clock_timestamp() - xact_start) * 1000)::bigint FROM pg_stat_activity
             WHERE backend_type = 'client backend' AND backend_xmin IS NOT NULL AND pid <> pg_backend_pid()
               AND application_name <> 'step10-hold'), 0)"
echo -e "t_ms\thot_committed\thot_pending\tother_pending\thot_in_flight\tother_in_flight\thot_oldest_ms\tother_oldest_ms\thold_pid\thold_xmin\thold_age_ms\tother_oldest_snapshot_ms" \
  > "$R/${LABEL}_queue.tsv"
printf 'SET enable_seqscan = off;\nSET enable_bitmapscan = off;\n%s\n\\watch 1\n' "$QSQL" \
  | docker exec -i "$cid" psql -X -q -A -t -F $'\t' -U "$U" -d "$DB" >> "$R/${LABEL}_queue.tsv" 2>/dev/null &
q=$!

if [ "$HOLD" -gt 0 ]; then
  wait_s=$(python3 -I -c "print(max(0, $WARM + $START - ($(now_ms) - $t_scen) / 1000))")
  sleep "$wait_s"
  echo "hold_start_ms $(now_ms) planned_start_s:$START hold_s:$HOLD" > "$R/${LABEL}_hold.log"
  printf 'BEGIN ISOLATION LEVEL REPEATABLE READ;\nSELECT count(*) FROM bench_aggregate;\nSELECT pg_sleep(%s);\nCOMMIT;\n' "$HOLD" \
    | docker exec -i -e PGAPPNAME=step10-hold "$cid" psql -X -U "$U" -d "$DB" >> "$R/${LABEL}_hold.log" 2>&1
  echo "hold_end_ms $(now_ms)" >> "$R/${LABEL}_hold.log"
fi
while docker inspect "$cid" >/dev/null 2>&1; do sleep 2; done
kill "$q" 2>/dev/null; wait "$q" 2>/dev/null
