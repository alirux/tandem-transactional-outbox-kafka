TRUNCATE tandem_outbox RESTART IDENTITY;
-- delivered history
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload, status)
SELECT 'agg-' || (g % 5000), 'Order', (g % 5000) % 256, g, '{"k":"v"}', 2 FROM generate_series(1, 200000) g;
