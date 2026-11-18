-- Statistics taken while the table held a few hundred rows of other aggregates, as at a benchmark's start.
TRUNCATE tandem_outbox RESTART IDENTITY;
ALTER TABLE tandem_outbox SET (autovacuum_enabled = false);
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload, status)
SELECT 'agg-' || (g % 300), 'Order', (g % 300) % 256, g, '{"k":"v"}', 2 FROM generate_series(1, 600) g;
VACUUM ANALYZE tandem_outbox;
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload, status)
SELECT CASE WHEN g % 500 = 0 THEN 'cold-' || g ELSE 'S3-bench-agg-0' END, 'Order',
       CASE WHEN g % 500 = 0 THEN (g / 500 * 8) % 256 ELSE 0 END, 1000000 + g, '{"k":"v"}', 0
  FROM generate_series(1, 20000) g;
UPDATE tandem_outbox SET status = 2 WHERE aggregate_id = 'S3-bench-agg-0' AND seq <= 1009000;
