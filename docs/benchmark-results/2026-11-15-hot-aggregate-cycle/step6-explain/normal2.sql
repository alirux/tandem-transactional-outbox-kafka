DELETE FROM tandem_outbox WHERE status <> 2;
-- a normal queue with short chains: 400 PENDING rows over 150 aggregates (2 or 3 rows each), bucket a function of the aggregate
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload, status)
SELECT 'n-' || (g % 150), 'Order', ((g % 150) * 7) % 256, 2000000 + g, '{"k":"v"}', 0
  FROM generate_series(1, 400) g;
VACUUM ANALYZE tandem_outbox;
