package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;

/** {@link AbstractSkippedIdsColumnIT} on MySQL. */
class MySqlSkippedIdsColumnIT extends AbstractSkippedIdsColumnIT {

    MySqlSkippedIdsColumnIT() {
        super(new MySqlDatabase(Connection.TRANSACTION_READ_COMMITTED));
    }
}
