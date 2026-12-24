--liquibase formatted sql

-- Schema version v7: an index on the rows waiting for their next attempt, which the claim uses to pass
-- over the aggregates that cannot move.
--
-- Everything here has shipped and is IMMUTABLE: an operator's DATABASECHANGELOG already records the
-- checksums, so a later schema change appends a new v<n> file instead of editing this one.

--changeset tandem:v7-create-index-backoff stripComments:false
-- The claim skips every row behind a head that waits for its next attempt, so it needs the list of those
-- heads, once per claim. Without this index that list costs a scan of every PENDING row, which is large
-- exactly when many aggregates wait: a broker or some of its partitions stopped answering.
--
-- Only a row that was given a `next_attempt_at` has an entry, so a row delivered at its first attempt
-- never touches this index. The key is the due time and not the aggregate, because the claim asks for the
-- rows not due yet: those already due, which are claimable, stay out of the range it reads.
CREATE INDEX idx_tandem_outbox_backoff
    ON tandem_outbox (next_attempt_at)
    WHERE status = 0 AND next_attempt_at IS NOT NULL;
