package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import org.junit.jupiter.api.Tag;

/** {@link AbstractSkippedIdsColumnIT} on MySQL. */
@Tag("mysql")
class MySqlSkippedIdsColumnIT extends AbstractSkippedIdsColumnIT {

    MySqlSkippedIdsColumnIT() {
        super(new MySqlDatabase(Connection.TRANSACTION_READ_COMMITTED));
    }
}
