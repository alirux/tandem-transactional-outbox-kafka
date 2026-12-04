package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * The wakeup between a failed subscription and its next attempt, which can last up to the reconnect
 * backoff's cap. Pinned here to a backoff long enough that the test always lands inside it.
 */
class PgNotifyWakeupBackoffIT extends AbstractPostgresIT {

    private static final String SESSION_NAME = "tandem-wakeup-broken-session";
    private static final BackoffStrategy LONG_BACKOFF = attempts -> Duration.ofSeconds(60);

    @Test
    void GIVEN_a_subscription_that_failed_on_a_live_session_WHEN_the_listener_waits_to_retry_THEN_it_holds_no_session_and_stops_at_once()
            throws Exception {
        BrokenSessions sessions = new BrokenSessions();
        PgNotifyWakeup wakeup = new PgNotifyWakeup(sessions, LONG_BACKOFF);
        wakeup.start(new WakeupSource.Listener() {
            @Override
            public void wake(int bucket) {
            }

            @Override
            public void wakeAll() {
            }
        });
        assertThat(sessions.handedOut.await(10, TimeUnit.SECONDS)).isTrue();

        // On a pool, a session held through the backoff is a connection nobody else can borrow.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (openBrokenSessions() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertThat(openBrokenSessions()).isZero();

        long startedAt = System.nanoTime();
        wakeup.stop();
        assertThat(Duration.ofNanos(System.nanoTime() - startedAt)).isLessThan(Duration.ofSeconds(1));
    }

    @Test
    void GIVEN_a_stop_arriving_while_a_failed_subscription_still_holds_its_session_WHEN_the_listener_gives_it_back_THEN_it_stops_without_waiting_out_the_backoff()
            throws Exception {
        // The failure is reported while the session is still held, so a stop at that moment finds one and
        // does not wake the thread: the thread itself must see the stop before it starts the backoff.
        CountDownLatch failureReported = new CountDownLatch(1);
        CountDownLatch stopRequested = new CountDownLatch(1);
        Handler holdTheReport = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel() == java.util.logging.Level.WARNING && failureReported.getCount() > 0) {
                    failureReported.countDown();
                    try {
                        stopRequested.await(5, TimeUnit.SECONDS);
                        Thread.sleep(200);   // ample for stop() to have taken its decision
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        java.util.logging.Logger wakeupLogger = java.util.logging.Logger.getLogger(PgNotifyWakeup.class.getName());
        wakeupLogger.addHandler(holdTheReport);
        try {
            PgNotifyWakeup wakeup = new PgNotifyWakeup(new BrokenSessions(), LONG_BACKOFF);
            wakeup.start(new WakeupSource.Listener() {
                @Override
                public void wake(int bucket) {
                }

                @Override
                public void wakeAll() {
                }
            });
            assertThat(failureReported.await(10, TimeUnit.SECONDS)).isTrue();

            long startedAt = System.nanoTime();
            stopRequested.countDown();
            wakeup.stop();
            assertThat(Duration.ofNanos(System.nanoTime() - startedAt)).isLessThan(Duration.ofSeconds(2));
        } finally {
            wakeupLogger.removeHandler(holdTheReport);
        }
    }

    private static int openBrokenSessions() throws SQLException {
        try (Connection connection = DATA_SOURCE.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "SELECT count(*) FROM pg_stat_activity WHERE application_name = '" + SESSION_NAME + "'")) {
            result.next();
            return result.getInt(1);
        }
    }

    /**
     * Hands out live sessions on which {@code LISTEN} fails: each one is inside a transaction an
     * earlier statement aborted, so the database refuses every statement until a rollback.
     */
    private static final class BrokenSessions implements DataSource {

        private final CountDownLatch handedOut = new CountDownLatch(1);

        @Override
        public Connection getConnection() throws SQLException {
            Connection connection = DATA_SOURCE.getConnection();
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET application_name = '" + SESSION_NAME + "'");
                connection.setAutoCommit(false);
                statement.execute("SELECT 1 / 0");
            } catch (SQLException expected) {
                // the transaction is now aborted, which is the point
            }
            handedOut.countDown();
            return connection;
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return getConnection();
        }

        @Override
        public PrintWriter getLogWriter() {
            return null;
        }

        @Override
        public void setLogWriter(PrintWriter out) {
        }

        @Override
        public void setLoginTimeout(int seconds) {
        }

        @Override
        public int getLoginTimeout() {
            return 0;
        }

        @Override
        public Logger getParentLogger() {
            return Logger.getLogger("tandem-test-broken-sessions");
        }

        @Override
        public <T> T unwrap(Class<T> type) throws SQLException {
            throw new SQLException("not a wrapper");
        }

        @Override
        public boolean isWrapperFor(Class<?> type) {
            return false;
        }
    }
}
