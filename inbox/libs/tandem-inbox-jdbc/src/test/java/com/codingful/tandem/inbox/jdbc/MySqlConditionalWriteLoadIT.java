package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.ValueSource;

/** {@link AbstractConditionalWriteLoadIT} on MySQL, at the isolation level recommended and at the default one. */
@ParameterizedClass
@ValueSource(ints = {Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_REPEATABLE_READ})
@Tag("mysql")
class MySqlConditionalWriteLoadIT extends AbstractConditionalWriteLoadIT {

    MySqlConditionalWriteLoadIT(int isolation) {
        super(new MySqlDatabase(isolation));
    }
}
