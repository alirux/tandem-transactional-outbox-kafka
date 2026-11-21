--liquibase formatted sql

-- Schema version v2: the record of the operations on the marks (increment 3).
--
-- IMMUTABLE once released, as every changeset: a later schema change appends a new v<n> file.

--changeset tandem-inbox:v2-create-tandem-inbox-operation stripComments:false
-- ---------------------------------------------------------------------------
-- An append only audit of every operation on the marks: skip, reset, delete. Written in the
-- transaction of the operation.
-- ---------------------------------------------------------------------------
CREATE TABLE tandem_inbox_operation (
    id             BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind           VARCHAR(16)  NOT NULL,   -- SKIP, RESET, DELETE
    consumer       VARCHAR(255) NOT NULL,   -- the consumer name
    source         VARCHAR(255),            -- the producer (ce_source); NULL for DELETE
    stream         VARCHAR(255),            -- NULL when the selector names no stream
    aggregate_id   VARCHAR(255),            -- NULL for a bulk operation
    event_id       BIGINT,                  -- SKIP: the skipped id; RESET: the first id to apply again
    mark_before    BIGINT,                  -- one aggregate only; NULL when it had no mark
    mark_after     BIGINT,                  -- SKIP, RESET: the mark after
    marks_changed  BIGINT       NOT NULL,   -- how many marks the operation changed
    operator       VARCHAR(255) NOT NULL,   -- who performed it
    reason         TEXT         NOT NULL,   -- why
    performed_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

--changeset tandem-inbox:v2-raise-schema-version stripComments:false
UPDATE tandem_inbox_meta SET value = '2', updated_at = now() WHERE key = 'schema_version';
