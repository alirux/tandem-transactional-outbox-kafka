package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.OperationKind;
import com.codingful.tandem.inbox.core.port.MarkAdminStore;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A {@link MarkStore} and {@link MarkAdminStore} in memory, for unit tests of a handler or of the core
 * without a database (LLD-test §1, §9). It works in the transactions of an {@link InMemoryTransactions}:
 * writes go through and are undone on rollback. Serial by construction, so it proves nothing about races.
 */
public final class InMemoryMarkStore implements MarkStore, MarkAdminStore {

    /**
     * A mark with its consumer name, for assertions.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     */
    public record Key(String consumer, MarkKey key) {
    }

    /**
     * The record of an operation (HLD-data-model §3), for assertions.
     *
     * @param kind         {@code SKIP}, {@code RESET} or {@code DELETE}
     * @param consumer     the consumer name
     * @param selector     the marks selected; {@code null} for a delete
     * @param eventId      the skipped id, or the first id to apply again; {@code null} for a delete
     * @param markBefore   the mark before, one aggregate only; {@code null} otherwise or when it had none
     * @param markAfter    the mark after, for a skip or a reset
     * @param marksChanged how many marks changed
     * @param audit        who and why
     */
    public record Operation(String kind, String consumer, MarkSelector selector, Long eventId, Long markBefore,
            Long markAfter, long marksChanged, Audit audit) {
    }

    private final InMemoryTransactions transactions;
    private final Map<Key, Mark> marks = new ConcurrentHashMap<>();
    private final AtomicReference<RuntimeException> failNext = new AtomicReference<>();
    private final List<Operation> operations = new java.util.concurrent.CopyOnWriteArrayList<>();
    /** The marks whose latest write is a skip, as the JDBC store finds them in its trail. */
    private final java.util.Set<Key> skippedLast = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final List<com.codingful.tandem.inbox.core.Operation> trail = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final AtomicLong nextOperationId = new AtomicLong(1);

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
        if (current != null && (current.mark() >= event.id() || current.skippedIds().contains(event.id()))) {
            return Advance.notAdvanced(current);
        }
        List<Long> recent = new ArrayList<>();
        recent.add(event.id());
        if (current != null) {
            recent.addAll(current.recentIds());
        }
        Mark next = new Mark(event.id(), recent.subList(0, Math.min(window, recent.size())),
                current == null ? List.of() : current.skippedIds(), event.position(), Instant.now());
        put(tx, key, next);
        return Advance.ADVANCED;
    }

    @Override
    public Optional<Mark> find(String consumer, MarkKey key) {
        transactions.active();
        failIfAsked();
        return Optional.ofNullable(marks.get(new Key(consumer, key)));
    }

    @Override
    public Mark skip(String consumer, MarkKey key, long id, int window, Audit audit) {
        InMemoryTransactions.Tx tx = transactions.active();
        failIfAsked();
        Key k = new Key(consumer, key);
        Mark before = marks.get(k);
        Mark after = skipped(before, id, window);
        put(tx, k, after);
        skippedLast.add(k);
        tx.undo.add(() -> skippedLast.remove(k));
        record(tx, new Operation("SKIP", consumer, MarkSelector.aggregate(consumer, key), id,
                before == null ? null : before.mark(), after.mark(), 1, audit));
        return after;
    }

    @Override
    public long reset(MarkSelector selector, long mark, Audit audit) {
        InMemoryTransactions.Tx tx = transactions.active();
        failIfAsked();
        Mark before = selector.isAggregate() ? marks.get(new Key(selector.consumer(), selector.key())) : null;
        long changed = 0;
        for (Map.Entry<Key, Mark> entry : selected(selector, mark)) {
            put(tx, entry.getKey(), reset(entry.getValue(), mark));
            changed++;
        }
        Long markBefore = before == null ? null : before.mark();
        Long markAfter = !selector.isAggregate() ? Long.valueOf(mark)
                : before == null ? null : Long.valueOf(Math.min(before.mark(), mark));
        record(tx, new Operation("RESET", selector.consumer(), selector, mark + 1, markBefore, markAfter, changed,
                audit));
        return changed;
    }

    @Override
    public long countAbove(MarkSelector selector, long mark) {
        transactions.active();
        failIfAsked();
        return selected(selector, mark).size();
    }

    @Override
    public long delete(String consumer, Audit audit) {
        InMemoryTransactions.Tx tx = transactions.active();
        failIfAsked();
        long removed = 0;
        for (Key key : List.copyOf(marks.keySet())) {
            if (key.consumer().equals(consumer)) {
                Mark previous = marks.remove(key);
                tx.undo.add(() -> marks.put(key, previous));
                removed++;
            }
        }
        record(tx, new Operation("DELETE", consumer, null, null, null, null, removed, audit));
        return removed;
    }

    @Override
    public long count(String consumer) {
        transactions.active();
        failIfAsked();
        return marks.keySet().stream().filter(key -> key.consumer().equals(consumer)).count();
    }

    private List<Map.Entry<Key, Mark>> selected(MarkSelector selector, long mark) {
        return marks.entrySet().stream()
                .filter(e -> e.getKey().consumer().equals(selector.consumer())
                        && e.getKey().key().source().equals(selector.source())
                        && (selector.stream() == null || e.getKey().key().stream().equals(selector.stream()))
                        && (selector.aggregateId() == null
                                || e.getKey().key().aggregateId().equals(selector.aggregateId()))
                        && (e.getValue().mark() > mark
                                || e.getValue().skippedIds().stream().anyMatch(id -> id > mark)))
                .map(e -> Map.entry(e.getKey(), e.getValue()))
                .toList();
    }

    @Override
    public List<com.codingful.tandem.inbox.core.Operation> operations(String consumer, long beforeId, int limit) {
        transactions.active();
        failIfAsked();
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1: " + limit);
        }
        return trail.stream()
                .filter(o -> o.consumer().equals(consumer) && o.id() < beforeId)
                .sorted((a, b) -> Long.compare(b.id(), a.id()))
                .limit(limit)
                .toList();
    }

    @Override
    public Optional<Instant> lastWrite(MarkSelector selector) {
        transactions.active();
        failIfAsked();
        return marks.entrySet().stream()
                .filter(e -> e.getKey().consumer().equals(selector.consumer())
                        && e.getKey().key().source().equals(selector.source())
                        && (selector.stream() == null || e.getKey().key().stream().equals(selector.stream()))
                        && (selector.aggregateId() == null
                                || e.getKey().key().aggregateId().equals(selector.aggregateId())))
                .map(e -> e.getValue().updatedAt())
                .max(Instant::compareTo);
    }

    @Override
    public Optional<Instant> lastWrite(String consumer) {
        transactions.active();
        failIfAsked();
        return marks.entrySet().stream()
                .filter(e -> e.getKey().consumer().equals(consumer))
                .map(e -> e.getValue().updatedAt())
                .max(Instant::compareTo);
    }

    @Override
    public MarkSummary summary(String consumer) {
        transactions.active();
        failIfAsked();
        Instant readAt = Instant.now();
        Instant recentFrom = readAt.minus(MarkSummary.RECENT);
        Map<List<Object>, List<Mark>> groups = new java.util.HashMap<>();
        java.util.Set<Mark> bySkip = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        marks.forEach((key, mark) -> {
            if (key.consumer().equals(consumer)) {
                Integer partition = mark.position() == null ? null : mark.position().partition();
                groups.computeIfAbsent(java.util.Arrays.asList(key.key().source(), key.key().stream(), partition),
                        k -> new ArrayList<>()).add(mark);
                if (skippedLast.contains(key)) {
                    bySkip.add(mark);
                }
            }
        });
        List<MarkSummary.Group> rows = new ArrayList<>();
        groups.forEach((k, group) -> rows.add(new MarkSummary.Group((String) k.get(0), (String) k.get(1),
                (Integer) k.get(2), group.size(), group.stream().filter(m -> m.updatedAt().isAfter(recentFrom)).count(),
                group.stream().map(Mark::updatedAt).max(Instant::compareTo).orElseThrow(),
                k.get(2) == null ? null
                        : group.stream().mapToLong(m -> m.position().offset()).max().orElseThrow(),
                group.stream().filter(m -> !bySkip.contains(m)).map(Mark::updatedAt).max(Instant::compareTo)
                        .orElse(null))));
        return MarkSummary.of(consumer, readAt, rows);
    }

    private void record(InMemoryTransactions.Tx tx, Operation operation) {
        operations.add(operation);
        MarkSelector selector = operation.selector();
        com.codingful.tandem.inbox.core.Operation row = new com.codingful.tandem.inbox.core.Operation(
                nextOperationId.getAndIncrement(), OperationKind.valueOf(operation.kind()), operation.consumer(),
                selector == null ? null : selector.source(), selector == null ? null : selector.stream(),
                selector == null ? null : selector.aggregateId(), operation.eventId(), operation.markBefore(),
                operation.markAfter(), operation.marksChanged(), operation.audit().operator(),
                operation.audit().reason(), Instant.now());
        trail.add(row);
        tx.undo.add(() -> {
            operations.remove(operation);
            trail.remove(row);
        });
    }

    private static Mark skipped(Mark current, long id, int window) {
        if (current == null) {
            // The starting value, "nothing applied" (LLD-core §12.2); Mark drops a skipped id not above it.
            long start = id > 0 ? 0 : id == Long.MIN_VALUE ? id : id - 1;
            return new Mark(start, List.of(id), List.of(id), null, Instant.now());
        }
        List<Long> recent = new ArrayList<>(current.recentIds());
        if (!recent.contains(id)) {
            recent.add(0, id);
        }
        TreeSet<Long> skipped = new TreeSet<>(current.skippedIds());
        skipped.add(id);
        return new Mark(current.mark(), recent.subList(0, Math.min(window, recent.size())), List.copyOf(skipped),
                current.position(), Instant.now());
    }

    private static Mark reset(Mark current, long mark) {
        return new Mark(Math.min(current.mark(), mark),
                current.recentIds().stream().filter(id -> id <= mark).toList(),
                current.skippedIds().stream().filter(id -> id <= mark).toList(),
                current.mark() > mark ? null : current.position(), Instant.now());
    }

    private void put(InMemoryTransactions.Tx tx, Key key, Mark next) {
        boolean wasSkipped = skippedLast.remove(key);
        if (wasSkipped) {
            tx.undo.add(() -> skippedLast.add(key));
        }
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
     * Makes the next call of the store throw a {@link MarkStoreException} with this cause.
     *
     * @param cause the store's own failure
     */
    public void failNext(Exception cause) {
        failNext.set(new MarkStoreException("store failure injected by the test", cause));
    }

    /**
     * The skip of an operator (HLD-recovery §2), outside any transaction and unrecorded: puts
     * {@code id} first among the recent ids and, when above the mark, among the skipped ids; leaves the mark
     * and the position.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @param id       the skipped event id
     * @param window   how many recent ids to keep
     */
    public void skip(String consumer, MarkKey key, long id, int window) {
        marks.compute(new Key(consumer, key), (k, current) -> skipped(current, id, window));
    }

    /**
     * The reset of an operator (HLD-recovery §2), outside any transaction and unrecorded: lowers the mark
     * to {@code mark} when above it, clearing the position, and drops the recent and the skipped ids above
     * {@code mark}. Never raises it.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @param mark     the new mark
     */
    public void reset(String consumer, MarkKey key, long mark) {
        marks.computeIfPresent(new Key(consumer, key), (k, current) -> reset(current, mark));
    }

    /** @return the records of the operations committed or in progress, oldest first */
    public List<Operation> operations() {
        return List.copyOf(operations);
    }

    /** @return a snapshot of every mark */
    public Map<Key, Mark> marks() {
        return Map.copyOf(marks);
    }
}
