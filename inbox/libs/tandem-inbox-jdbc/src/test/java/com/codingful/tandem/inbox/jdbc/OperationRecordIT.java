package com.codingful.tandem.inbox.jdbc;

/** {@link AbstractOperationRecordIT} on PostgreSQL. */
class OperationRecordIT extends AbstractOperationRecordIT {

    OperationRecordIT() {
        super(new PostgresDatabase());
    }
}
