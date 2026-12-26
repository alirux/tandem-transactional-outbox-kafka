--liquibase formatted sql

-- Schema version v3: a skip refuses one id and leaves the mark where it is.
--
-- IMMUTABLE once released, as every changeset: a later schema change appends a new v<n> file.

--changeset tandem-inbox:v3-add-skipped-ids stripComments:false
-- ---------------------------------------------------------------------------
-- What the columns of an aggregate hold from this version on:
--   mark         the highest event id applied, never a skipped one; 0, or a value below the skipped
--                ids, when the aggregate has only skipped events
--   recent_ids   the last N ids applied or skipped, newest first
--   skipped_ids  the ids skipped above the mark, ascending; NULL when there is none. An id the mark
--                has passed since may stay until the next skip, and is not read as skipped
-- ---------------------------------------------------------------------------
ALTER TABLE tandem_inbox_mark ADD COLUMN skipped_ids BIGINT[];

--changeset tandem-inbox:v3-raise-schema-version stripComments:false
UPDATE tandem_inbox_meta SET value = '3', updated_at = now() WHERE key = 'schema_version';
