package com.codingful.tandem.inbox.spring;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.jdbc.datasource.AbstractDataSource;

/**
 * A {@code DataSource} whose connections do nothing but remember the transaction calls made on them
 * ({@code commit}, {@code rollback}, {@code close}), in {@link #log()}. With {@code reachable} false it
 * fails to connect, like a database that is down.
 */
final class StubDataSource extends AbstractDataSource {

    private final List<String> log = new CopyOnWriteArrayList<>();
    private final boolean reachable;

    StubDataSource() {
        this(true);
    }

    StubDataSource(boolean reachable) {
        this.reachable = reachable;
    }

    List<String> log() {
        return log;
    }

    @Override
    public Connection getConnection() throws SQLException {
        if (!reachable) {
            throw new SQLException("the database is down");
        }
        boolean[] autoCommit = {true};
        InvocationHandler handler = (proxy, method, args) -> switch (method.getName()) {
            case "getAutoCommit" -> autoCommit[0];
            case "setAutoCommit" -> {
                autoCommit[0] = (Boolean) args[0];
                yield null;
            }
            case "commit", "rollback", "close" -> {
                log.add(method.getName());
                yield null;
            }
            case "isClosed", "isReadOnly" -> false;
            case "toString" -> "StubConnection";
            case "hashCode" -> System.identityHashCode(proxy);
            case "equals" -> proxy == args[0];
            default -> method.getReturnType() == int.class ? (Object) 0 : null;
        };
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class}, handler);
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return getConnection();
    }
}
