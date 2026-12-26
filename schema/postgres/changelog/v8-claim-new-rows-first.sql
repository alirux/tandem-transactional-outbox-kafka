--liquibase formatted sql

-- Schema version v8: an index on the rows the claim takes first, those not put off.
--
-- Everything here has shipped and is IMMUTABLE: an operator's DATABASECHANGELOG already records the
-- checksums, so a later schema change appends a new v<n> file instead of editing this one.

--changeset tandem:v8-create-index-fresh stripComments:false
-- While part of a broker does not answer, the relay puts the rows of the stopped partitions off, without
-- counting an attempt, and they pile up: they are the oldest PENDING rows, and the claim takes the oldest
-- first. This index holds the PENDING rows without them, in `id` order, so the claim reaches the events
-- of the healthy partitions without crossing the others. A row that waits for its retry has an attempt,
-- and stays in this index.
--
-- `idx_tandem_outbox_pending_id` (v5) covers the same rows and more, and it stays: the relay claims by it
-- whenever no row is put off, and a 1.0 relay always does.
CREATE INDEX idx_tandem_outbox_fresh
    ON tandem_outbox (id)
    WHERE status = 0 AND (next_attempt_at IS NULL OR attempts > 0);
