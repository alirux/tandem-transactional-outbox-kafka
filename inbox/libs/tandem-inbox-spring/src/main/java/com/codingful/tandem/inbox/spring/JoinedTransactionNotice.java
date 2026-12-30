package com.codingful.tandem.inbox.spring;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.NoTransactionException;
import org.springframework.transaction.interceptor.TransactionAspectSupport;

/**
 * Says at {@code DEBUG}, once per method, that a listener joined a transaction already open at
 * {@code REPEATABLE READ} on MySQL, where a read made before the inbox fixes what the handler sees
 * (LLD-mysql §7). Whether there was such a read cannot be known, so this is a hint and not a warning.
 */
final class JoinedTransactionNotice {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.spring");

    private final ObjectProvider<SpringTransactions> transactions;
    private final Set<Method> told = ConcurrentHashMap.newKeySet();

    JoinedTransactionNotice(ObjectProvider<SpringTransactions> transactions) {
        this.transactions = transactions;
    }

    /** Never fails the event, and asks the database nothing unless {@code DEBUG} is on. */
    void check(Method method) {
        if (!LOG.isDebugEnabled() || told.contains(method) || !joined()) {
            return;
        }
        SpringTransactions current = transactions.getIfUnique();
        if (current == null) {
            return;
        }
        try {
            if (current.withConnection(JoinedTransactionNotice::readsAnOldSnapshot) && told.add(method)) {
                LOG.debug("the listener joined a transaction already open at REPEATABLE READ: on MySQL, a read made"
                        + " before the inbox hides from the handler what others committed since: method={}.{}",
                        method.getDeclaringClass().getName(), method.getName());
            }
        } catch (SQLException | RuntimeException e) {
            LOG.debug("the isolation of the joined transaction could not be read: method={}.{}",
                    method.getDeclaringClass().getName(), method.getName(), e);
        }
    }

    private static boolean joined() {
        try {
            return !TransactionAspectSupport.currentTransactionStatus().isNewTransaction();
        } catch (NoTransactionException e) {
            return false;
        }
    }

    private static boolean readsAnOldSnapshot(Connection connection) throws SQLException {
        return "MySQL".equals(connection.getMetaData().getDatabaseProductName())
                && connection.getTransactionIsolation() == Connection.TRANSACTION_REPEATABLE_READ;
    }
}
