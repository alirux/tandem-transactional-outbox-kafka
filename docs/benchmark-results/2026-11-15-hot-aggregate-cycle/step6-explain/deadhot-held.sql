DELETE FROM tandem_outbox WHERE status <> 2;
ALTER TABLE tandem_outbox SET (autovacuum_enabled = false);
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload, status)
SELECT CASE WHEN g % 500 = 0 THEN 'cold-' || g ELSE 'S3-bench-agg-0' END, 'Order',
       CASE WHEN g % 500 = 0 THEN (g / 500 * 8) % 256 ELSE 0 END, 1000000 + g, '{"k":"v"}', 0
  FROM generate_series(1, 20000) g;
ANALYZE tandem_outbox;

-- Then, in a second session, hold a snapshot open (BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1 FROM tandem_outbox
-- LIMIT 1; and leave it), and in a third run:
-- UPDATE tandem_outbox SET status = 2 WHERE aggregate_id = 'S3-bench-agg-0' AND seq <= 1009000;
-- The 9000 hot rows marked DONE stay visible to the held snapshot, so their index entries cannot be marked dead.
