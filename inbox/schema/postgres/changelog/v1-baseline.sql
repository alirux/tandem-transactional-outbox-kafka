--liquibase formatted sql

-- Schema version v1: the baseline every Tandem Inbox deployment starts from.
--
-- Everything here is IMMUTABLE once released: a database's DATABASECHANGELOG already records the
-- checksums, so a later schema change appends a new v<n> file instead of editing this one.
--
-- Only text INSIDE a changeset reaches the generated flat baseline, so every rationale below sits
-- within the changeset it describes rather than between changesets.

--changeset tandem-inbox:v1-create-tandem-inbox-mark stripComments:false
-- ---------------------------------------------------------------------------
-- The high-water mark: one row per (consumer, source, stream, aggregate_id) ever seen.
-- ---------------------------------------------------------------------------
CREATE TABLE tandem_inbox_mark (
    consumer        VARCHAR(255) NOT NULL,   -- the consumer name
    source          VARCHAR(255) NOT NULL,   -- the producer (ce_source)
    stream          VARCHAR(255) NOT NULL,   -- logical name: the topic on Kafka, the queue on RabbitMQ; the origin topic for a retry or dead letter record
    aggregate_id    VARCHAR(255) NOT NULL,   -- the aggregate, as long as Tandem's own column
    mark            BIGINT       NOT NULL,   -- the highest event id applied, or skipped by an operator
    recent_ids      BIGINT[]     NOT NULL,   -- the last N ids applied or skipped, newest first, to diagnose an unserialized producer
    last_partition  INTEGER,                 -- partition of the last record applied; NULL on RabbitMQ, after a reset, or for a retry or dead letter record
    last_offset     BIGINT,                  -- offset of that record; NULL in the same cases
    updated_at      TIMESTAMPTZ  NOT NULL,   -- when the row last changed
    PRIMARY KEY (consumer, source, stream, aggregate_id)
);

--changeset tandem-inbox:v1-create-tandem-inbox-meta stripComments:false
-- Key and value pairs, starting with the schema version the library checks at startup.
CREATE TABLE tandem_inbox_meta (
    key         TEXT        PRIMARY KEY,
    value       TEXT        NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

--changeset tandem-inbox:v1-seed-schema-version stripComments:false
INSERT INTO tandem_inbox_meta (key, value) VALUES ('schema_version', '1');
