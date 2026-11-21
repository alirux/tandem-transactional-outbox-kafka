package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.test.MarkStoreContract;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import org.junit.jupiter.api.Test;

/** The store contract of {@code tandem-inbox-test}, run on {@link JdbcMarkStore} and {@link JdbcTransactions}. */
class JdbcMarkStoreContractIT extends AbstractPostgresIT {

    @Test
    void theStoreHonoursTheContract() {
        JdbcTransactions tx = new JdbcTransactions(TandemInboxTestContainer.dataSource());
        MarkStoreContract.of(new JdbcMarkStore(tx), new JdbcContractTransactions(tx)).verify();
    }
}
