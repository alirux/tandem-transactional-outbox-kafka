package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import com.mysql.cj.jdbc.MysqlDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;

/** {@link AbstractSpringKafkaEndToEndIT} with the marks on MySQL, at its default isolation (LLD-mysql §8). */
@Tag("integration")
@Tag("mysql")
class MySqlSpringKafkaEndToEndIT extends AbstractSpringKafkaEndToEndIT {

    @BeforeAll
    static void databases() throws Exception {
        var mysql = TandemInboxTestContainer.mysql();
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl(mysql.getJdbcUrl());
        dataSource.setUser(mysql.getUsername());
        dataSource.setPassword(mysql.getPassword());
        infrastructure(dataSource, "CREATE TABLE IF NOT EXISTS sk_effect (seq BIGINT AUTO_INCREMENT PRIMARY KEY,"
                + " tier VARCHAR(32), aggregate_id VARCHAR(255), ce_id BIGINT)");
    }
}
