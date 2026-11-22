-- One aggregate whose consumer applied events 1 to 5: the end to end test reads, skips and resets it.
INSERT INTO tandem_inbox_mark (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at)
VALUES ('billing', '/orders', 'orders', 'order-7', 5, ARRAY[5, 4, 3]::bigint[], 0, 105, now() - interval '1 hour');
