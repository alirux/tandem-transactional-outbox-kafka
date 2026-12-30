package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;

/** The PostgreSQL of {@link AbstractPostgresIT}, for the suites that run on every database. */
final class PostgresDatabase implements InboxDatabase {

    @Override
    public DataSource dataSource() {
        return TandemInboxTestContainer.dataSource();
    }

    @Override
    public MarkEngine engine() {
        return new PostgresEngine(JdbcMarkStore.Form.PLAIN);
    }

    @Override
    public void emptyTheTables() {
        AbstractPostgresIT.execute("TRUNCATE tandem_inbox_mark, tandem_inbox_operation");
    }

    @Override
    public void createTheEffectTable() {
        AbstractPostgresIT.execute("DROP TABLE IF EXISTS effect", "CREATE TABLE effect"
                + " (seq BIGSERIAL PRIMARY KEY, aggregate_id VARCHAR(255) NOT NULL, id BIGINT NOT NULL)");
    }

    @Override
    public Connection begin() throws SQLException {
        return AbstractPostgresIT.begin();
    }

    @Override
    public long connectionId(Connection connection) throws SQLException {
        return AbstractPostgresIT.backendPid(connection);
    }

    @Override
    public void awaitBlockedOnALock(long connectionId) throws SQLException, InterruptedException {
        AbstractPostgresIT.awaitBlockedOnALock((int) connectionId);
    }

    @Override
    public boolean isLockNotAvailable(SQLException failure) {
        return "55P03".equals(failure.getSQLState());
    }

    @Override
    public boolean isDeadlock(SQLException failure) {
        return "40P01".equals(failure.getSQLState());
    }

    @Override
    public Long markBeforeOfASkipThatWaited() {
        return null;
    }
}
