DELETE FROM tandem_outbox WHERE status <> 2;
-- a normal queue: 400 PENDING rows over 300 aggregates across all 256 buckets, 100 IN_FLIGHT heads
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload, status)
SELECT 'n-' || (g % 300), 'Order', (g % 300) % 256, 2000000 + g, '{"k":"v"}', CASE WHEN g <= 100 THEN 1 ELSE 0 END
  FROM generate_series(1, 400) g;
VACUUM ANALYZE tandem_outbox;
