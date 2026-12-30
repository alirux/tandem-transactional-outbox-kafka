package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;

/**
 * The MySQL of {@link MySqlTestDatabase}, for the suites that run on every database.
 *
 * @param isolation the isolation level of the transactions, one of the constants of {@link Connection}
 */
record MySqlDatabase(int isolation) implements InboxDatabase {

    @Override
    public DataSource dataSource() {
        return MySqlTestDatabase.dataSource();
    }

    @Override
    public MarkEngine engine() {
        return new MySqlEngine();
    }

    @Override
    public void emptyTheTables() throws SQLException {
        MySqlTestDatabase.emptyTheTables();
    }

    @Override
    public void createTheEffectTable() throws SQLException {
        MySqlTestDatabase.execute("DROP TABLE IF EXISTS effect", "CREATE TABLE effect"
                + " (seq BIGINT AUTO_INCREMENT PRIMARY KEY, aggregate_id VARCHAR(255) NOT NULL, id BIGINT NOT NULL)");
    }

    @Override
    public Connection begin() throws SQLException {
        return MySqlTestDatabase.begin(isolation);
    }

    @Override
    public long connectionId(Connection connection) throws SQLException {
        return MySqlTestDatabase.connectionId(connection);
    }

    @Override
    public void awaitBlockedOnALock(long connectionId) throws SQLException, InterruptedException {
        MySqlTestDatabase.awaitBlockedOnALock(connectionId);
    }

    @Override
    public boolean isLockNotAvailable(SQLException failure) {
        return failure.getErrorCode() == 3572;
    }

    @Override
    public boolean isDeadlock(SQLException failure) {
        return failure.getErrorCode() == 1213;
    }

    @Override
    public Long markBeforeOfASkipThatWaited() {
        return 4L;
    }
}
