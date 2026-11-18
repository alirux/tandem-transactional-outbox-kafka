#!/usr/bin/env bash
# Step 8, offline: the generator's write transaction (writer*.sql) run by pgbench inside a PostgreSQL 17 container
# with the Tandem schema and bench_aggregate (1024 rows), no relay. Prints the rate achieved, the latency, the CPU of
# the server's processes (pgbench excluded; backends that ended are counted through the postmaster's children
# time) per transaction, and the mean number of backends in each wait state,
# sampled every 100 ms in the middle of the run.
# Setup: docker run -d --name tandem-step8 -e POSTGRES_PASSWORD=x postgres:17 postgres -c fsync=on
#   -c synchronous_commit=on -c full_page_writes=on -c wal_level=replica -c max_connections=200, apply
#   schema/postgres/tandem-baseline.sql, create and fill bench_aggregate (see the README), copy writer*.sql to /tmp.
# usage: pgbench-writer.sh <script> <rate/s, 0 for as fast as the clients go> <clients> <think us> <seconds>
set -u
S=$1; RATE=$2; C=$3; TH=$4; T=$5
X=(docker exec tandem-step8)
for q in "TRUNCATE tandem_outbox, lean_outbox" "VACUUM ANALYZE bench_aggregate" "CHECKPOINT"; do "${X[@]}" psql -X -q -U postgres -c "$q" >/dev/null; done
ticks() { "${X[@]}" sh -c 'for p in /proc/[0-9]*; do read -r l < $p/stat 2>/dev/null || continue; case "$l" in *"(postgres)"*) echo "$l";; esac; done' \
  | awk '{ sub(/^.*\) /, ""); s += $12 + $13 + $14 + $15 } END { print s }'; }
a=$(ticks)
"${X[@]}" pgbench -U postgres -n -M prepared -f /tmp/$S -D think=$TH $([ "$RATE" -gt 0 ] && echo "-R $RATE") -c $C -j 4 -T $T postgres > /tmp/pgb.out 2>&1 &
pb=$!
sleep $((T / 2))
for i in $(seq 1 30); do
  "${X[@]}" psql -X -A -t -U postgres -c "SELECT coalesce(wait_event_type || ':' || wait_event, 'CPU') || ' ' || left(query, 12)
    FROM pg_stat_activity WHERE backend_type = 'client backend' AND state = 'active' AND pid <> pg_backend_pid()"
  sleep 0.1
done | sort | uniq -c | sort -rn | awk '{ $1 = sprintf("%.1f", $1 / 30); print }' > /tmp/waits.out
wait $pb
b=$(ticks)
tps=$(grep -m1 "^tps" /tmp/pgb.out | awk '{print $3}')
lat=$(grep -m1 "latency average" /tmp/pgb.out | awk '{print $4}')
lag=$(grep -m1 "rate limit schedule lag" /tmp/pgb.out | sed 's/.*avg //; s/ (max.*//')
echo "script:$S rate:$RATE clients:$C think_us:$TH tps:$tps latency_ms:$lat schedule_lag_ms:$lag pg_cpu_pct:$(( (b - a) / T )) pg_cpu_ms_per_tx:$(echo "scale=2; ($b - $a) * 10 / ($tps * $T)" | bc)"
echo "  backends active, by wait (mean of 30 samples):" $(head -6 /tmp/waits.out | tr '\n' ';')
