#!/usr/bin/env bash
# Step 10: EXPLAIN (ANALYZE, BUFFERS) of three claims on the live database of a run, for the hot worker's buckets (the
# 32 of 256 with bucket % 8 equal to the hot aggregate's), capacity 100, run length 16, each in a transaction that is
# rolled back, so no row stays claimed (the rows it locks are skipped by the relay for the few ms it runs):
#   CLAIM_RUN_SQL               the run claim, id-ordered (arm C)
#   CLAIM_SQL                   main's claim, its NOT EXISTS head gate (identical text in main and in this tree)
#   CLAIM_RUN_BY_AGGREGATE_SQL  the run claim with the heads found per aggregate (arm C's adaptive fallback)
# The SQL is taken from JdbcOutboxStore by step6-explain/extract.py. Plans go to runs/<label>-explain/<tag>-<claim>.txt.
# usage: explain10.sh <runs dir> <label> <tag>
set -u
D="$(cd "$(dirname "$0")" && pwd)"; R=$1; LABEL=$2; TAG=$3
O="$R/${LABEL}-explain"; mkdir -p "$O"
cid=$(docker ps --filter label=org.testcontainers=true --format '{{.ID}} {{.Image}}' | awk '$2 ~ /^postgres:/ {print $1; exit}')
[ -z "$cid" ] && exit 1
env=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$cid")
U=$(echo "$env" | sed -n 's/^POSTGRES_USER=//p'); U=${U:-postgres}
DB=$(echo "$env" | sed -n 's/^POSTGRES_DB=//p'); DB=${DB:-$U}
hb=$(docker exec "$cid" psql -X -A -t -U "$U" -d "$DB" -c "SELECT bucket FROM tandem_outbox WHERE aggregate_id = 'S3-bench-agg-0' LIMIT 1")
hb=${hb:-0}
B="'{$(seq $((hb % 8)) 8 255 | paste -sd, -)}'::int[]"
for q in CLAIM_RUN_SQL CLAIM_SQL CLAIM_RUN_BY_AGGREGATE_SQL; do
  case $q in
    CLAIM_SQL) sql=$(python3 -I "$D/step6-explain/extract.py" $q "$B" 100 "'explain'" 60000);;
    *) sql=$(python3 -I "$D/step6-explain/extract.py" $q "$B" 100 15 100 "'explain'" 60000);;
  esac
  { echo "epoch_ms $(python3 -I -c 'import time; print(int(time.time() * 1000))') hot_bucket:$hb"
    printf 'BEGIN;\nEXPLAIN (ANALYZE, BUFFERS) %s;\nROLLBACK;\n' "$sql" | docker exec -i "$cid" psql -X -q -U "$U" -d "$DB"
  } > "$O/$TAG-$q.txt" 2>&1
done
