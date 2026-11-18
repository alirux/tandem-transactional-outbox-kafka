#!/usr/bin/env bash
# EXPLAIN (ANALYZE, BUFFERS) of the four claims, as JdbcOutboxStore holds them (extract.py), for one worker's slice of
# 32 buckets out of 256, capacity 100, run length 16. Each claim runs 5 times in a rolled-back transaction; prints the
# execution time, the rows claimed and the top-level buffers, and keeps each plan in plan-<tag>-<claim>-<n>.txt.
# Setup: docker run -d --name tandem-c1-explain -e POSTGRES_PASSWORD=x postgres:17, apply
# schema/postgres/tandem-baseline.sql, then load.sql and one of hot.sql, normal.sql, normal2.sql.
# usage: run.sh <tag>
B="'{$(seq 0 8 248 | paste -sd, -)}'::int[]"
for q in CLAIM_SQL CLAIM_BY_AGGREGATE_SQL CLAIM_RUN_SQL CLAIM_RUN_BY_AGGREGATE_SQL; do
  case $q in
    CLAIM_SQL|CLAIM_BY_AGGREGATE_SQL) sql=$(python3 -I extract.py $q "$B" 100 "'w0'" 60000);;
    *) sql=$(python3 -I extract.py $q "$B" 100 15 100 "'w0'" 60000);;
  esac
  for i in 1 2 3 4 5; do
    out=$(printf 'BEGIN;\nEXPLAIN (ANALYZE, BUFFERS) %s;\nROLLBACK;\n' "$sql" | docker exec -i tandem-c1-explain psql -X -q -U postgres)
    echo "$out" > "plan-$1-$q-$i.txt"
    t=$(echo "$out" | grep "Execution Time" | awk '{print $3}')
    rows=$(echo "$out" | grep -m1 "Update on tandem_outbox" | sed 's/.*actual time=[^ ]* rows=\([0-9]*\).*/\1/')
    buf=$(echo "$out" | grep -m1 "Buffers:" | sed 's/^ *//')
    echo "$1 $q run$i ms:$t rows:$rows $buf"
  done
done
