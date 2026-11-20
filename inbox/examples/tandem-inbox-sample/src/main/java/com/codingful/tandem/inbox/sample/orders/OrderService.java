package com.codingful.tandem.inbox.sample.orders;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.jdbc.BucketCountGuard;
import com.codingful.tandem.jdbc.JdbcOutboxRepository;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;

/**
 * <b>[PRODUCER]</b> The orders service: it keeps its orders in its own database and tells the world about
 * them with Tandem.
 *
 * <p>Each method is one transaction that does two writes: the order row, and the event in Tandem's
 * outbox table. They commit together or not at all, so there is never an order without its event, nor
 * an event without its order. A relay (see {@link OrdersRelay}) publishes the events to Kafka later.
 *
 * <p>Two things here are what Tandem Inbox asks of a producer (guide chapter "Tandem and Tandem Inbox
 * Together"):
 *
 * <ul>
 *   <li><b>Serialized writers</b>: every event is written with {@code lockedWrite()}, so two
 *       transactions writing to the same order wait for each other and the outbox ids of an order
 *       follow the order of the commits.</li>
 *   <li><b>Ids that never go back</b>: the ids are Tandem's outbox ids, a sequence of the database. The
 *       example never restores the database from a backup, which is the one thing that would break it.</li>
 * </ul>
 *
 * <p>The only Tandem classes on this path are {@link OutboxMessage}, {@link JdbcOutboxRepository} and
 * {@link BucketCountGuard}.
 */
public final class OrderService {

    /** The number of outbox buckets: fixed for the life of the outbox, and equal on the relay. */
    static final int BUCKETS = 16;

    private final DataSource dataSource;

    /**
     * @param dataSource the orders database
     */
    public OrderService(DataSource dataSource) {
        this.dataSource = dataSource;
        // Once at startup, on a plain DataSource: records the bucket count, and fails if it differs later.
        BucketCountGuard.check(dataSource, BUCKETS);
    }

    /**
     * Creates the service's own table. A real service applies its migrations with its own tool.
     *
     * @param dataSource the orders database
     * @throws SQLException when the statement fails
     */
    public static void createTables(DataSource dataSource) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS orders ("
                    + "id VARCHAR(64) PRIMARY KEY, customer VARCHAR(64) NOT NULL,"
                    + " amount BIGINT NOT NULL, status VARCHAR(16) NOT NULL)");
        }
    }

    /**
     * Places an order: the order row and the {@code OrderPlaced} event, in one transaction.
     *
     * @param orderId  the order, which is the aggregate of its events
     * @param customer the customer who pays it
     * @param amount   what the customer pays
     * @return the outbox id of the event, which the relay publishes as its {@code ce_id}
     * @throws SQLException when the transaction fails
     */
    public long place(String orderId, String customer, long amount) throws SQLException {
        return inTransaction(orderId, (connection, outbox) -> {
            try (PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO orders (id, customer, amount, status) VALUES (?, ?, ?, 'PLACED')")) {
                insert.setString(1, orderId);
                insert.setString(2, customer);
                insert.setLong(3, amount);
                insert.executeUpdate();
            }
            outbox.insert(event(orderId, "OrderPlaced", customer, amount));
        });
    }

    /**
     * Pays an order: the status change and the {@code OrderPaid} event, in one transaction.
     *
     * @param orderId the order to pay
     * @return the outbox id of the event, which the relay publishes as its {@code ce_id}
     * @throws SQLException when the transaction fails, or the order does not exist
     */
    public long pay(String orderId) throws SQLException {
        return inTransaction(orderId, (connection, outbox) -> {
            String customer;
            long amount;
            try (PreparedStatement select = connection.prepareStatement(
                    "SELECT customer, amount FROM orders WHERE id = ? FOR UPDATE")) {
                select.setString(1, orderId);
                try (ResultSet row = select.executeQuery()) {
                    if (!row.next()) {
                        throw new SQLException("no such order: " + orderId);
                    }
                    customer = row.getString(1);
                    amount = row.getLong(2);
                }
            }
            try (PreparedStatement update = connection.prepareStatement(
                    "UPDATE orders SET status = 'PAID' WHERE id = ?")) {
                update.setString(1, orderId);
                update.executeUpdate();
            }
            outbox.insert(event(orderId, "OrderPaid", customer, amount));
        });
    }

    private static OutboxMessage event(String orderId, String type, String customer, long amount) {
        // Hand rolled JSON keeps the example free of a library; a real service uses its serializer.
        String json = "{\"orderId\":\"" + orderId + "\",\"customer\":\"" + customer + "\",\"amount\":" + amount + "}";
        return OutboxMessage.builder()
                .aggregateId(orderId)
                .aggregateType("Order")
                .type(type)
                .unsequenced()    // the order of the events is the order of the outbox ids
                .lockedWrite()    // serialized writers: what the mark of Tandem Inbox relies on
                .payload(json.getBytes(StandardCharsets.UTF_8))
                .contentType("application/json")
                .build();
    }

    /** Work done in one transaction: the order's own writes and the outbox insert. */
    @FunctionalInterface
    private interface Work {
        void run(Connection connection, OutboxRepository outbox) throws SQLException;
    }

    private long inTransaction(String orderId, Work work) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                // The repository inserts on the connection its DataSource hands out, so it joins this
                // transaction only if that connection is the one we hold. A framework does this with a
                // transaction aware DataSource; here the connection is pinned by hand.
                work.run(connection, new JdbcOutboxRepository(pinnedTo(connection), BUCKETS));
                long ceId = lastOutboxId(connection, orderId);
                connection.commit();
                return ceId;
            } catch (SQLException | RuntimeException e) {
                connection.rollback();
                throw e;
            }
        }
    }

    /**
     * [DEMO-ONLY] The id of the event just written for {@code orderId}, read in the same transaction, so
     * that the narration can print the {@code ce_id} the consumer will see. Tandem's insert returns
     * nothing and a real service has no need of the id.
     */
    private static long lastOutboxId(Connection connection, String orderId) throws SQLException {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT max(id) FROM tandem_outbox WHERE aggregate_id = ?")) {
            select.setString(1, orderId);
            try (ResultSet row = select.executeQuery()) {
                row.next();
                return row.getLong(1);
            }
        }
    }

    /** A {@link DataSource} that always returns {@code connection} and ignores {@code close()}. */
    private static DataSource pinnedTo(Connection connection) {
        Connection notClosed = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class},
                (proxy, method, args) -> "close".equals(method.getName()) ? null : invoke(connection, method, args));
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(), new Class<?>[] {DataSource.class},
                (proxy, method, args) -> "getConnection".equals(method.getName()) ? notClosed : null);
    }

    private static Object invoke(Connection connection, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(connection, args);
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
