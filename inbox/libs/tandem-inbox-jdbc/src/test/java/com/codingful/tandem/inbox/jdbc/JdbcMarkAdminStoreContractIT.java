package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.test.MarkAdminStoreContract;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import org.junit.jupiter.api.Test;

/** The operations contract of {@code tandem-inbox-test}, run on {@link JdbcMarkAdminStore} (LLD-jdbc §10.5). */
class JdbcMarkAdminStoreContractIT extends AbstractPostgresIT {

    @Test
    void theStoreHonoursTheContract() {
        JdbcTransactions tx = new JdbcTransactions(TandemInboxTestContainer.dataSource());
        MarkAdminStoreContract.of(new JdbcMarkAdminStore(tx), new JdbcMarkStore(tx), new JdbcContractTransactions(tx))
                .verify();
    }
}
