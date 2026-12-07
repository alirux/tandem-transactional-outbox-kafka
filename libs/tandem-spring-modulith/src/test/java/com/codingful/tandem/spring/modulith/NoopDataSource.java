package com.codingful.tandem.spring.modulith;

import java.sql.Connection;
import org.springframework.jdbc.datasource.AbstractDataSource;

/**
 * A {@code DataSource} that must only be present, so the write side's autoconfiguration applies while an
 * {@code InMemoryOutbox} stands in for the JDBC repository. Opening a connection is a test bug.
 */
final class NoopDataSource extends AbstractDataSource {

    @Override
    public Connection getConnection() {
        throw new UnsupportedOperationException("NoopDataSource must not be connected to in a wiring test");
    }

    @Override
    public Connection getConnection(String username, String password) {
        return getConnection();
    }
}
