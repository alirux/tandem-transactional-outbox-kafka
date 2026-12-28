-- Tandem Inbox: baseline schema (MySQL)
--
-- GENERATED FILE, do not edit. Regenerate with `./gradlew generateBaselineSql`.
-- The source of truth is changelog/db.changelog-master.xml; CI fails if this file drifts from it.
--
-- This is the ready-to-apply baseline DDL for an application that does not run Liquibase
-- (LLD-mysql section 6): apply it to an empty database and you have the complete current schema.
-- Liquibase users point `liquibase update` at the changelog instead and get the same schema plus
-- change tracking. Either way the library does NOT run migrations itself.
--
-- The schema is a long-lived contract, so it MUST evolve ADDITIVELY only: new optional or nullable
-- columns, new indexes or tables; never a removal, rename, type change, or newly required column.
--
-- Targets MySQL 8.4. Not supported yet: no released version of the library runs on it.

--  Changeset v3-baseline.sql::v3-create-tandem-inbox-mark::tandem-inbox
-- ---------------------------------------------------------------------------
-- The high-water mark: one row per (consumer, source, stream, aggregate_id) ever seen.
--
-- Two aggregates that differ by case, accent or trailing space are two aggregates, so text compares by
-- byte (utf8mb4_0900_bin). source and stream are latin1 because four utf8mb4 columns exceed the longest
-- key of InnoDB; latin1 is windows-1252 in MySQL. Every time is UTC, whatever the session's time zone.
-- ---------------------------------------------------------------------------
CREATE TABLE tandem_inbox_mark (
    consumer        VARCHAR(255) NOT NULL,   -- the consumer name
    source          VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL,   -- the producer (ce_source)
    stream          VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL,   -- logical name: the topic on Kafka, the queue on RabbitMQ; the origin topic for a retry or dead letter record
    aggregate_id    VARCHAR(255) NOT NULL,   -- the aggregate, as long as Tandem's own column
    mark            BIGINT       NOT NULL,   -- the highest event id applied, never a skipped one; 0, or a value below the skipped ids, when the aggregate has only skipped events
    recent_ids      JSON         NOT NULL,   -- array of the last N ids applied or skipped, newest first, to diagnose an unserialized producer
    skipped_ids     JSON,                    -- array of the ids skipped above the mark, ascending; NULL when there is none. An id the mark has passed since may stay until the next skip, and is not read as skipped
    last_partition  INT,                     -- partition of the last record applied; NULL on RabbitMQ, after a reset, or for a retry or dead letter record
    last_offset     BIGINT,                  -- offset of that record; NULL in the same cases
    updated_at      DATETIME(6)  NOT NULL,   -- when the row last changed, UTC
    write_token     BINARY(16)   NOT NULL,   -- the call that last advanced the mark or created the row, random
    PRIMARY KEY (consumer, source, stream, aggregate_id)
) ENGINE = InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

--  Changeset v3-baseline.sql::v3-create-tandem-inbox-operation::tandem-inbox
-- ---------------------------------------------------------------------------
-- An append only audit of every operation on the marks: skip, reset, delete. Written in the
-- transaction of the operation.
-- ---------------------------------------------------------------------------
CREATE TABLE tandem_inbox_operation (
    id             BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    kind           VARCHAR(16)  NOT NULL,   -- SKIP, RESET, DELETE
    consumer       VARCHAR(255) NOT NULL,   -- the consumer name
    source         VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin,   -- the producer (ce_source); NULL for DELETE
    stream         VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin,   -- NULL when the selector names no stream
    aggregate_id   VARCHAR(255),            -- NULL for a bulk operation
    event_id       BIGINT,                  -- SKIP: the skipped id; RESET: the first id to apply again
    mark_before    BIGINT,                  -- one aggregate only; NULL when it had no mark
    mark_after     BIGINT,                  -- SKIP, RESET: the mark after
    marks_changed  BIGINT       NOT NULL,   -- how many marks the operation changed
    operator       VARCHAR(255) NOT NULL,   -- who performed it
    reason         TEXT         NOT NULL,   -- why
    performed_at   DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6))   -- UTC
) ENGINE = InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

--  Changeset v3-baseline.sql::v3-create-tandem-inbox-meta::tandem-inbox
-- Key and value pairs, starting with the schema version the library checks at startup.
CREATE TABLE tandem_inbox_meta (
    `key`       VARCHAR(255) NOT NULL PRIMARY KEY,
    value       TEXT         NOT NULL,
    updated_at  DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6))
) ENGINE = InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

--  Changeset v3-baseline.sql::v3-seed-schema-version::tandem-inbox
INSERT INTO tandem_inbox_meta (`key`, value) VALUES ('schema_version', '3');

