package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;

/** {@link AbstractSpringTransactionsIT} on PostgreSQL. */
@Tag("integration")
class SpringTransactionsIT extends AbstractSpringTransactionsIT {

    @BeforeAll
    static void database() {
        infrastructure(TandemInboxTestContainer.dataSource(),
                "CREATE TABLE IF NOT EXISTS spring_effect (id BIGSERIAL PRIMARY KEY, aggregate_id VARCHAR)");
    }
}
