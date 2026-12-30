package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;

/** {@link AbstractOperationRecordIT} on MySQL. */
class MySqlOperationRecordIT extends AbstractOperationRecordIT {

    MySqlOperationRecordIT() {
        super(new MySqlDatabase(Connection.TRANSACTION_READ_COMMITTED));
    }
}
