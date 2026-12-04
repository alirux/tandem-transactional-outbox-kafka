package com.codingful.tandem.spring.producer;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.exception.OutboxInsertException;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.core.port.TandemAggregate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Applies the {@link TransactionalOutbox} annotation tier (LLD-spring-producer §4): after the annotated
 * method runs, it extracts the pending messages from the returned {@code TandemAggregate}(s) and inserts
 * them within the same transaction.
 *
 * <p>The advice must run <em>inside</em> the transaction the composed {@code @Transactional} opened. If a
 * misordering ever placed it outside, {@link #insertPendingMessages} would see no active transaction and
 * fail fast rather than insert non-atomically — the loud backstop the design relies on; the atomicity
 * itself is pinned by a rollback integration test.
 */
@Aspect
class TransactionalOutboxAspect {

    private final OutboxRepository outboxRepository;
    private final TransactionBindingGuard bindingGuard;

    TransactionalOutboxAspect(OutboxRepository outboxRepository, TransactionBindingGuard bindingGuard) {
        this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository");
        this.bindingGuard = Objects.requireNonNull(bindingGuard, "bindingGuard");
    }

    @Around("@annotation(transactionalOutbox)")
    Object insertPendingMessages(ProceedingJoinPoint joinPoint, TransactionalOutbox transactionalOutbox)
            throws Throwable {
        Object result = joinPoint.proceed();
        insertPending(extract(result), transactionalOutbox.aggregateType());
        return result;
    }

    /**
     * Guard the extracted messages, then insert them within the active transaction — failing fast when
     * there is none, so a misordering can never insert non-atomically. Separated from the advice so it is
     * testable without AOP.
     */
    void insertPending(List<OutboxMessage> messages, String declaredAggregateType) {
        guardAggregateType(messages, declaredAggregateType);
        if (messages.isEmpty()) {
            return;
        }
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new OutboxInsertException("@TransactionalOutbox produced outbox messages outside an active"
                    + " transaction — the insert would not be atomic");
        }
        List<OutboxMessage> fresh = notYetWritten(messages);
        if (fresh.isEmpty()) {
            return;
        }
        bindingGuard.requireAtomic();
        outboxRepository.insertAll(fresh);
        written().addAll(fresh);
    }

    /**
     * The messages this transaction has not written yet, each instance once. An aggregate keeps its events
     * pending until it is discarded, so one returned by two annotated methods in the same transaction (one
     * calling the other) still holds the first method's events when the second returns, and one result can
     * name the same aggregate twice: written again, each would become a second event with an id of its own,
     * which no consumer could recognise as a duplicate. Compared by identity, never by content: two changes
     * that happen to produce equal messages are two events.
     */
    private List<OutboxMessage> notYetWritten(List<OutboxMessage> messages) {
        WrittenMessages written = written();
        Set<OutboxMessage> selected = identitySet();
        List<OutboxMessage> fresh = new ArrayList<>(messages.size());
        for (OutboxMessage message : messages) {
            if (!written.contains(message) && selected.add(message)) {
                fresh.add(message);
            }
        }
        return fresh;
    }

    /**
     * The messages already written in the current transaction. Held by a synchronization registered with
     * it, not by a bound resource: Spring sets synchronizations aside with the transaction they belong to
     * when it suspends one (an inner {@code REQUIRES_NEW}, say), and drops them when it completes, so an
     * inner transaction keeps a record of its own and a message it wrote before rolling back is written
     * again by the outer one. A savepoint is not suspended that way ({@code NESTED}), so the record follows
     * its rollbacks instead, see {@link WrittenMessages}. Empty, and kept nowhere, when the transaction
     * runs no synchronization.
     */
    private WrittenMessages written() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            return new WrittenMessages(this);
        }
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            if (synchronization instanceof WrittenMessages written && written.owner == this) {
                return written;
            }
        }
        WrittenMessages written = new WrittenMessages(this);
        TransactionSynchronizationManager.registerSynchronization(written);
        return written;
    }

    private static Set<OutboxMessage> identitySet() {
        return Collections.newSetFromMap(new IdentityHashMap<>());
    }

    /**
     * One transaction's record of the messages this aspect wrote in it. A rollback to a savepoint takes
     * away the rows written after it, so the record forgets those messages too, and a later method
     * returning the same aggregate writes them again. A savepoint it was never told about was set before
     * the record existed, so everything it holds was written after it. Spring reports savepoints to a
     * synchronization from 6.2 on; on 6.1 these methods are never called (LLD-spring-producer §4).
     */
    private static final class WrittenMessages implements TransactionSynchronization {

        private final TransactionalOutboxAspect owner;
        private final Set<OutboxMessage> messages = identitySet();
        private final List<OutboxMessage> inWriteOrder = new ArrayList<>();
        private final Map<Object, Integer> writtenBeforeSavepoint = new IdentityHashMap<>();

        private WrittenMessages(TransactionalOutboxAspect owner) {
            this.owner = owner;
        }

        boolean contains(OutboxMessage message) {
            return messages.contains(message);
        }

        void addAll(List<OutboxMessage> written) {
            messages.addAll(written);
            inWriteOrder.addAll(written);
        }

        // Declared without @Override: the methods exist on TransactionSynchronization from Spring 6.2 only.
        public void savepoint(Object savepoint) {
            writtenBeforeSavepoint.put(savepoint, inWriteOrder.size());
        }

        public void savepointRollback(Object savepoint) {
            Integer kept = writtenBeforeSavepoint.getOrDefault(savepoint, 0);
            List<OutboxMessage> undone = inWriteOrder.subList(kept, inWriteOrder.size());
            undone.forEach(messages::remove);
            undone.clear();
        }
    }

    /**
     * Collect the pending messages a method's return value exposes: a single {@code TandemAggregate}, or
     * each {@code TandemAggregate} in an {@link Iterable} (non-aggregate elements are ignored). Any other
     * return value — including {@code void}/{@code null} — yields nothing, which is allowed.
     */
    static List<OutboxMessage> extract(Object returnValue) {
        if (returnValue instanceof TandemAggregate aggregate) {
            return List.copyOf(aggregate.pendingOutboxMessages());
        }
        if (returnValue instanceof Iterable<?> iterable) {
            List<OutboxMessage> all = new ArrayList<>();
            for (Object element : iterable) {
                if (element instanceof TandemAggregate aggregate) {
                    all.addAll(aggregate.pendingOutboxMessages());
                }
            }
            return all;
        }
        return List.of();
    }

    /** When a {@code aggregateType} is declared on the annotation, assert every message carries it. */
    static void guardAggregateType(List<OutboxMessage> messages, String declaredAggregateType) {
        if (declaredAggregateType == null || declaredAggregateType.isEmpty()) {
            return;
        }
        for (OutboxMessage message : messages) {
            if (!declaredAggregateType.equals(message.aggregateType())) {
                throw new OutboxInsertException("Extracted outbox message does not match the @TransactionalOutbox"
                        + " declaration declaredAggregateType:" + declaredAggregateType
                        + ", messageAggregateType:" + message.aggregateType());
            }
        }
    }
}
