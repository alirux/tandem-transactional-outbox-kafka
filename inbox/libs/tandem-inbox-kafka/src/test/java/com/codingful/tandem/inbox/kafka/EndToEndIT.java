package com.codingful.tandem.inbox.kafka;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;

/** {@link AbstractEndToEndIT} with the marks on PostgreSQL. */
@Tag("integration")
class EndToEndIT extends AbstractEndToEndIT {

    @BeforeAll
    static void databases() throws Exception {
        TandemInboxTestContainer.postgres();
        infrastructure(TandemInboxTestContainer.dataSource(),
                "CREATE TABLE IF NOT EXISTS effect (seq BIGSERIAL PRIMARY KEY, aggregate_id VARCHAR, id BIGINT)");
    }
}
