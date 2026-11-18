DELETE FROM tandem_outbox WHERE status <> 2;
-- the hot chain: 15000 PENDING rows of one aggregate in bucket 0, with 30 cold PENDING rows interleaved, in the worker's buckets
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload, status)
SELECT CASE WHEN g % 500 = 0 THEN 'cold-' || g ELSE 'S3-bench-agg-0' END, 'Order',
       CASE WHEN g % 500 = 0 THEN (g / 500 * 8) % 256 ELSE 0 END, 1000000 + g, '{"k":"v"}', 0
  FROM generate_series(1, 15000) g;
VACUUM ANALYZE tandem_outbox;
