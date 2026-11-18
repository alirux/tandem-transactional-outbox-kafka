#!/usr/bin/env bash
# Step 8 diagnosis: samples where PostgreSQL's time goes during one run, for as long as the PostgreSQL container lives.
#   <out>_pgss.tsv      every 5 s: every pg_stat_statements entry (calls, exec ms, rows, shared buffers hit / read /
#                       dirtied / written, WAL records / full page images / bytes, the query text on one line)
#   <out>_tabstat.tsv   every 5 s: tandem_outbox and bench_aggregate (tuples inserted / updated / HOT updated / deleted,
#                       live and dead tuples, vacuum and autovacuum counts, sizes) and each of their indexes (scans,
#                       entries read and fetched, size, buffers hit and read)
#   <out>_activity.tsv  every 5 s: pid and backend type of every server process, to name the processes of _proc.tsv
#   <out>_waits.tsv     every 50 ms: every server process that is not idle, with state, wait event and the first 60
#                       characters of its statement (psql's \watch on one connection)
#   <out>_proc.raw      every 2 s: /proc/<pid>/stat of every process in the container (a line "T <epoch ms>" before
#                       each reading); utime and stime, 100 ticks per second, are named by _activity.tsv and _waits.tsv
# Every reading is its own short transaction, so no sampler holds a snapshot that would keep vacuum from removing rows.
# usage: diag8-sampler.sh <out prefix>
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
PSQL=(docker exec -i "$cid" psql -X -A -t -F $'\t' -U "$U" -d "$DB")

WAITS_SQL="SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint, pid, backend_type, coalesce(state, ''),
       coalesce(wait_event_type, ''), coalesce(wait_event, ''), left(regexp_replace(coalesce(query, ''), '\s+', ' ', 'g'), 60)
  FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND (state IS NULL OR state <> 'idle')"
printf '%s\n\\watch 0.05\n' "$WAITS_SQL" | "${PSQL[@]}" -q > "${OUT}_waits.tsv" 2>/dev/null &
w=$!

docker exec "$cid" sh -c 'while true; do echo "T $(date +%s%3N)"; cat /proc/[0-9]*/stat 2>/dev/null; sleep 2; done' \
  > "${OUT}_proc.raw" 2>/dev/null &
p=$!

echo -e "t\tqueryid\tcalls\texec_ms\trows\tblks_hit\tblks_read\tblks_dirtied\tblks_written\twal_records\twal_fpi\twal_bytes\tquery" > "${OUT}_pgss.tsv"
echo -e "t\tkind\trelation\tname\tscans_or_ins\ttup_read_or_upd\ttup_fetch_or_hot\tdel\tlive\tdead\tvacuums\tautovacuums\tbytes\tblks_hit\tblks_read" > "${OUT}_tabstat.tsv"
echo -e "t\tpid\tbackend_type\tapplication_name\tclient_port" > "${OUT}_activity.tsv"
while docker inspect "$cid" >/dev/null 2>&1; do
  "${PSQL[@]}" -c "
    SELECT extract(epoch FROM clock_timestamp())::bigint, queryid, calls, round(total_exec_time::numeric, 3), rows,
           shared_blks_hit, shared_blks_read, shared_blks_dirtied, shared_blks_written, wal_records, wal_fpi, wal_bytes,
           left(regexp_replace(query, '\s+', ' ', 'g'), 400)
      FROM pg_stat_statements" >> "${OUT}_pgss.tsv" 2>/dev/null
  "${PSQL[@]}" -c "
    SELECT extract(epoch FROM clock_timestamp())::bigint, 'table', t.relname, t.relname, n_tup_ins, n_tup_upd, n_tup_hot_upd,
           n_tup_del, n_live_tup, n_dead_tup, vacuum_count, autovacuum_count, pg_relation_size(t.relid),
           coalesce(io.heap_blks_hit, 0), coalesce(io.heap_blks_read, 0)
      FROM pg_stat_user_tables t JOIN pg_statio_user_tables io USING (relid)
     WHERE t.relname IN ('tandem_outbox', 'bench_aggregate')
    UNION ALL
    SELECT extract(epoch FROM clock_timestamp())::bigint, 'index', i.relname, i.indexrelname, idx_scan, idx_tup_read,
           idx_tup_fetch, 0, 0, 0, 0, 0, pg_relation_size(i.indexrelid), io.idx_blks_hit, io.idx_blks_read
      FROM pg_stat_user_indexes i JOIN pg_statio_user_indexes io USING (indexrelid)
     WHERE i.relname IN ('tandem_outbox', 'bench_aggregate')" >> "${OUT}_tabstat.tsv" 2>/dev/null
  "${PSQL[@]}" -c "
    SELECT extract(epoch FROM clock_timestamp())::bigint, pid, backend_type, application_name, coalesce(client_port, -1)
      FROM pg_stat_activity" >> "${OUT}_activity.tsv" 2>/dev/null
  sleep 5
done
kill "$w" "$p" 2>/dev/null; wait "$w" "$p" 2>/dev/null
