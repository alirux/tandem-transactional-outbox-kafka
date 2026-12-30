package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;

/** {@link AbstractSpringKafkaEndToEndIT} with the marks on PostgreSQL. */
@Tag("integration")
class SpringKafkaEndToEndIT extends AbstractSpringKafkaEndToEndIT {

    @BeforeAll
    static void databases() throws Exception {
        TandemInboxTestContainer.postgres();
        infrastructure(TandemInboxTestContainer.dataSource(), "CREATE TABLE IF NOT EXISTS sk_effect (seq BIGSERIAL PRIMARY KEY,"
                + " tier VARCHAR, aggregate_id VARCHAR, ce_id BIGINT)");
    }
}
