package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** {@link AbstractSpringTransactionsIT} on MySQL (LLD-mysql §8). */
@Tag("integration")
@Tag("mysql")
class MySqlSpringTransactionsIT extends AbstractSpringTransactionsIT {

    @BeforeAll
    static void database() {
        var mysql = TandemInboxTestContainer.mysql();
        infrastructure(new DriverManagerDataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword()),
                "CREATE TABLE IF NOT EXISTS spring_effect (id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                        + " aggregate_id VARCHAR(255))");
    }
}
