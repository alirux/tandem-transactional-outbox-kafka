package com.codingful.tandem.inbox.kafka;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import com.mysql.cj.jdbc.MysqlDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;

/** {@link AbstractEndToEndIT} with the marks on MySQL, at its default isolation (LLD-mysql §8). */
@Tag("integration")
@Tag("mysql")
class MySqlEndToEndIT extends AbstractEndToEndIT {

    @BeforeAll
    static void databases() throws Exception {
        var mysql = TandemInboxTestContainer.mysql();
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl(mysql.getJdbcUrl());
        dataSource.setUser(mysql.getUsername());
        dataSource.setPassword(mysql.getPassword());
        infrastructure(dataSource, "CREATE TABLE IF NOT EXISTS effect (seq BIGINT AUTO_INCREMENT PRIMARY KEY,"
                + " aggregate_id VARCHAR(255), id BIGINT)");
    }
}
