package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A {@link MarkStore} in memory, for unit tests of a handler or of the core without a database
 * (LLD-test §1). It works in the transactions of an {@link InMemoryTransactions}: writes go through and
 * are undone on rollback. Serial by construction, so it proves nothing about races.
 */
public final class InMemoryMarkStore implements MarkStore {

    /** A mark with its consumer name, for assertions. */
    public record Key(String consumer, MarkKey key) {
    }

    private final InMemoryTransactions transactions;
    private final Map<Key, Mark> marks = new ConcurrentHashMap<>();
    private final AtomicReference<RuntimeException> failNext = new AtomicReference<>();

    /**
     * @param transactions the transactions this store works in
     * @throws NullPointerException when {@code transactions} is {@code null}
     */
    public InMemoryMarkStore(InMemoryTransactions transactions) {
        this.transactions = Objects.requireNonNull(transactions, "transactions");
    }

    @Override
    public Advance advance(String consumer, InboxEvent event, int window) {
        InMemoryTransactions.Tx tx = transactions.active();
        failIfAsked();
        if (window < 1) {
            throw new IllegalArgumentException("window must be at least 1: " + window);
        }
        Key key = new Key(consumer, event.key());
        Mark current = marks.get(key);
        if (current != null && current.mark() >= event.id()) {
            return Advance.notAdvanced(current);
        }
        List<Long> recent = new ArrayList<>();
        recent.add(event.id());
        if (current != null) {
            recent.addAll(current.recentIds());
        }
        Mark next = new Mark(event.id(), recent.subList(0, Math.min(window, recent.size())), event.position(), Instant.now());
        put(tx, key, next);
        return Advance.ADVANCED;
    }

    @Override
    public Optional<Mark> find(String consumer, MarkKey key) {
        transactions.active();
        failIfAsked();
        return Optional.ofNullable(marks.get(new Key(consumer, key)));
    }

    private void put(InMemoryTransactions.Tx tx, Key key, Mark next) {
        Mark previous = marks.put(key, next);
        tx.undo.add(() -> {
            if (previous == null) {
                marks.remove(key);
            } else {
                marks.put(key, previous);
            }
        });
    }

    private void failIfAsked() {
        RuntimeException failure = failNext.getAndSet(null);
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Makes the next {@code advance} or {@code find} throw a {@link MarkStoreException} with this cause.
     *
     * @param cause the store's own failure
     */
    public void failNext(Exception cause) {
        failNext.set(new MarkStoreException("store failure injected by the test", cause));
    }

    /**
     * The recorded skip of an operator (HLD-recovery §2), outside any transaction: raises the mark to
     * {@code id} when below it, puts {@code id} first among the recent ids, leaves the position.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @param id       the skipped event id
     * @param window   how many recent ids to keep
     */
    public void skip(String consumer, MarkKey key, long id, int window) {
        marks.compute(new Key(consumer, key), (k, current) -> {
            List<Long> recent = new ArrayList<>();
            recent.add(id);
            if (current == null) {
                return new Mark(id, recent, null, Instant.now());
            }
            recent.addAll(current.recentIds());
            return new Mark(Math.max(current.mark(), id), recent.subList(0, Math.min(window, recent.size())),
                    current.position(), Instant.now());
        });
    }

    /**
     * The reset of an operator (HLD-recovery §2), outside any transaction: lowers the mark to
     * {@code mark}, drops the recent ids above it, clears the position. Never raises it.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @param mark     the new mark
     */
    public void reset(String consumer, MarkKey key, long mark) {
        marks.computeIfPresent(new Key(consumer, key), (k, current) -> {
            long lowered = Math.min(current.mark(), mark);
            List<Long> recent = current.recentIds().stream().filter(id -> id <= lowered).toList();
            return new Mark(lowered, recent.isEmpty() ? List.of(lowered) : recent, null, Instant.now());
        });
    }

    /** @return a snapshot of every mark */
    public Map<Key, Mark> marks() {
        return Map.copyOf(marks);
    }
}
