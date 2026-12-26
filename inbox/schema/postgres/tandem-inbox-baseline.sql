-- Tandem Inbox: baseline schema (PostgreSQL)
--
-- GENERATED FILE, do not edit. Regenerate with `./gradlew generateBaselineSql`.
-- The source of truth is changelog/db.changelog-master.xml; CI fails if this file drifts from it.
--
-- This is the ready-to-apply baseline DDL for an application that does not run Liquibase
-- (LLD-jdbc section 7): apply it to an empty database and you have the complete current schema.
-- Liquibase users point `liquibase update` at the changelog instead and get the same schema plus
-- change tracking. Either way the library does NOT run migrations itself.
--
-- The schema is a long-lived contract, so it MUST evolve ADDITIVELY only: new optional or nullable
-- columns, new indexes or tables; never a removal, rename, type change, or newly required column.
--
-- Targets PostgreSQL 14+.

-- Changeset v1-baseline.sql::v1-create-tandem-inbox-mark::tandem-inbox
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

-- Changeset v1-baseline.sql::v1-create-tandem-inbox-meta::tandem-inbox
-- Key and value pairs, starting with the schema version the library checks at startup.
CREATE TABLE tandem_inbox_meta (
    key         TEXT        PRIMARY KEY,
    value       TEXT        NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Changeset v1-baseline.sql::v1-seed-schema-version::tandem-inbox
INSERT INTO tandem_inbox_meta (key, value) VALUES ('schema_version', '1');

-- Changeset v2-operation.sql::v2-create-tandem-inbox-operation::tandem-inbox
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

-- Changeset v2-operation.sql::v2-raise-schema-version::tandem-inbox
UPDATE tandem_inbox_meta SET value = '2', updated_at = now() WHERE key = 'schema_version';

-- Changeset v3-skipped-ids.sql::v3-add-skipped-ids::tandem-inbox
-- ---------------------------------------------------------------------------
-- What the columns of an aggregate hold from this version on:
--   mark         the highest event id applied, never a skipped one; 0, or a value below the skipped
--                ids, when the aggregate has only skipped events
--   recent_ids   the last N ids applied or skipped, newest first
--   skipped_ids  the ids skipped above the mark, ascending; NULL when there is none. An id the mark
--                has passed since may stay until the next skip, and is not read as skipped
-- ---------------------------------------------------------------------------
ALTER TABLE tandem_inbox_mark ADD COLUMN skipped_ids BIGINT[];

-- Changeset v3-skipped-ids.sql::v3-raise-schema-version::tandem-inbox
UPDATE tandem_inbox_meta SET value = '3', updated_at = now() WHERE key = 'schema_version';

