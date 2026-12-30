package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import org.junit.jupiter.api.Tag;

/** {@link AbstractOperationRecordIT} on MySQL. */
@Tag("mysql")
class MySqlOperationRecordIT extends AbstractOperationRecordIT {

    MySqlOperationRecordIT() {
        super(new MySqlDatabase(Connection.TRANSACTION_READ_COMMITTED));
    }
}
