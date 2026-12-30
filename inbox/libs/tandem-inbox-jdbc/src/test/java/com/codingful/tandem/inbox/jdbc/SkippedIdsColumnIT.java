package com.codingful.tandem.inbox.jdbc;

/** {@link AbstractSkippedIdsColumnIT} on PostgreSQL. */
class SkippedIdsColumnIT extends AbstractSkippedIdsColumnIT {

    SkippedIdsColumnIT() {
        super(new PostgresDatabase());
    }
}
