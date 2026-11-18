#!/usr/bin/env bash
# Samples the relay's claim statements from pg_stat_statements every 5 s for one run: cumulative calls, rows, exec ms,
# shared buffers of both claims together, then calls and exec ms of the per-aggregate claim alone, plus pending and
# in-flight row counts, then the slowest single execution so far of the per-aggregate claim and of main's claim. The server must preload pg_stat_statements (BENCH_PG_EXTRA).
# Stops when the PostgreSQL container goes away. usage: pgss-sampler.sh <out csv>
set -u
OUT=$1
cid=""
for _ in $(seq 1 600); do
  cid=$(docker ps --filter label=org.testcontainers=true --format '{{.ID}} {{.Image}}' | awk '$2 ~ /^postgres:/ {print $1; exit}')
  [ -n "$cid" ] && break; sleep 1
done
[ -z "$cid" ] && exit 1
env=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$cid")
U=$(echo "$env" | sed -n 's/^POSTGRES_USER=//p'); U=${U:-postgres}
DB=$(echo "$env" | sed -n 's/^POSTGRES_DB=//p'); DB=${DB:-$U}
until docker exec "$cid" psql -X -q -U "$U" -d "$DB" -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null 2>&1; do
  docker inspect "$cid" >/dev/null 2>&1 || exit 1; sleep 1
done
echo "t,calls,rows,exec_ms,buffers,pending,in_flight,agg_calls,agg_exec_ms,agg_max_ms,id_max_ms" > "$OUT"
while docker inspect "$cid" >/dev/null 2>&1; do
  docker exec "$cid" psql -X -A -t -F, -U "$U" -d "$DB" -c "
    SELECT extract(epoch FROM clock_timestamp())::bigint,
           coalesce(sum(calls),0), coalesce(sum(rows),0), round(coalesce(sum(total_exec_time),0)::numeric,1),
           coalesce(sum(shared_blks_hit + shared_blks_read),0),
           (SELECT count(*) FROM tandem_outbox WHERE status = 0), (SELECT count(*) FROM tandem_outbox WHERE status = 1),
           coalesce(sum(calls) FILTER (WHERE query LIKE 'WITH RECURSIVE%'),0),
           round(coalesce(sum(total_exec_time) FILTER (WHERE query LIKE 'WITH RECURSIVE%'),0)::numeric,1),
           round(coalesce(max(max_exec_time) FILTER (WHERE query LIKE 'WITH RECURSIVE%'),0)::numeric,1),
           round(coalesce(max(max_exec_time) FILTER (WHERE query LIKE 'WITH claimed AS%'),0)::numeric,1)
      FROM pg_stat_statements WHERE query LIKE 'WITH claimed AS%' OR query LIKE 'WITH RECURSIVE%'" >> "$OUT" 2>/dev/null
  sleep 5
done
