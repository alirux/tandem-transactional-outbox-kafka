-- As writer.sql, with the INSERT into lean_outbox: Tandem's columns, the primary key its only index (a lower bound for
-- any outbox row of this size). 80 percent of writes on one aggregate (S3), the bench_aggregate row locked and bumped;
-- :think (microseconds) stands for the client's time between two statements (0.7 ms per statement in the harness).
\set r random(1, 100)
\if :r <= 80
\set agg 0
\else
\set agg random(1, 1023)
\endif
BEGIN;
SELECT version + 1 AS v FROM bench_aggregate WHERE aggregate_id = 'S3-bench-agg-' || :agg FOR UPDATE \gset
\sleep :think us
UPDATE bench_aggregate SET version = :v WHERE aggregate_id = 'S3-bench-agg-' || :agg;
\sleep :think us
INSERT INTO lean_outbox (aggregate_id, aggregate_type, type, bucket, seq, payload, headers, correlation_id) VALUES ('S3-bench-agg-' || :agg, 'BenchAggregate', 'bench.event', :agg % 256, :v, CAST('{"data": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}' AS jsonb), CAST('{"bench-t0-nanos": "123456789012345"}' AS jsonb), NULL);
\sleep :think us
COMMIT;
