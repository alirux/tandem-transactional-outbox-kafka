package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.MarkAdminStore;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * The contract every {@link MarkAdminStore} passes (HLD-testing §2, LLD-test §9): the skip, the reset,
 * the delete and their dry runs, and no trace of a rolled back operation. The marks are seeded and read
 * back through the {@link MarkStore} of the same database. Framework neutral: {@link #verify()} throws
 * one {@link AssertionError} listing every violation. The record of each operation is store specific and
 * is left to the adapter's own tests.
 *
 * <p>Each run uses consumer names of its own, so it needs no empty store.
 */
public final class MarkAdminStoreContract {

    private static final int WINDOW = 3;
    private static final Audit AUDIT = new Audit("contract", "MarkAdminStoreContract");

    private final MarkAdminStore admin;
    private final MarkStore marks;
    private final ContractTransactions tx;
    private final String run = UUID.randomUUID().toString();
    private final List<String> violations = new ArrayList<>();

    private MarkAdminStoreContract(MarkAdminStore admin, MarkStore marks, ContractTransactions tx) {
        this.admin = Objects.requireNonNull(admin, "admin");
        this.marks = Objects.requireNonNull(marks, "marks");
        this.tx = Objects.requireNonNull(tx, "transactions");
    }

    /**
     * @param admin        the store under test
     * @param marks        the mark store of the same database
     * @param transactions how to run work in a new transaction of that database
     * @return the contract, to {@link #verify()}
     */
    public static MarkAdminStoreContract of(MarkAdminStore admin, MarkStore marks, ContractTransactions transactions) {
        return new MarkAdminStoreContract(admin, marks, transactions);
    }

    /**
     * Runs every check.
     *
     * @throws AssertionError listing every violation, when there is any
     */
    public void verify() {
        check("1 skip above the mark raises it", this::skipAboveRaises);
        check("2 skip below the mark enters the window", this::skipBelowEntersTheWindow);
        check("3 skip with no mark inserts one", this::skipWithNoMarkInserts);
        check("4 skipped id is a duplicate", this::skippedIdIsADuplicate);
        check("5 reset of one aggregate", this::resetOneAggregate);
        check("6 bulk reset and its dry run", this::bulkReset);
        check("7 delete and its dry run", this::delete);
        check("8 rolled back operation leaves no trace", this::rollbackLeavesNoTrace);
        if (!violations.isEmpty()) {
            throw new AssertionError("MarkAdminStore contract violated:\n  " + String.join("\n  ", violations));
        }
    }

    private void check(String name, Runnable body) {
        try {
            body.run();
        } catch (Violation v) {
            violations.add(name + ": " + v.getMessage());
        } catch (RuntimeException e) {
            violations.add(name + ": threw " + e);
        }
    }

    private static final class Violation extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Violation(String message) {
            super(message, null, false, false);
        }
    }

    private static void expect(boolean condition, String message) {
        if (!condition) {
            throw new Violation(message);
        }
    }

    private String consumer(String check) {
        return "contract-" + check + "-" + run;
    }

    private static MarkKey key(String aggregate) {
        return new MarkKey("source", "stream", aggregate);
    }

    /** Seeds ids 1..last on one aggregate, the last at partition 0, offset {@code 100 + id}. */
    private void seed(String consumer, MarkKey key, long last) {
        for (long id = 1; id <= last; id++) {
            InboxEvent event = InboxEvent.of(key.source(), id, key.aggregateId(), key.stream(), new Position(0, 100 + id));
            tx.commit(() -> marks.advance(consumer, event, WINDOW));
        }
    }

    private Optional<Mark> find(String consumer, MarkKey key) {
        return tx.commit(() -> marks.find(consumer, key));
    }

    private Mark require(String consumer, MarkKey key) {
        return find(consumer, key).orElseThrow(() -> new Violation("no mark for " + key));
    }

    private void skipAboveRaises() {
        String c = consumer("skip-above");
        seed(c, key("a"), 5);
        Mark after = tx.commit(() -> admin.skip(c, key("a"), 9, WINDOW, AUDIT));
        Mark m = require(c, key("a"));
        expect(m.mark() == 9, "mark " + m.mark() + ", expected 9");
        expect(m.recentIds().equals(List.of(9L, 5L, 4L)), "recentIds " + m.recentIds() + ", expected [9, 5, 4]");
        expect(new Position(0, 105).equals(m.position()), "position " + m.position() + ", expected (0, 105)");
        expect(after.mark() == 9 && after.recentIds().equals(m.recentIds()), "skip returned " + after);
    }

    private void skipBelowEntersTheWindow() {
        String c = consumer("skip-below");
        seed(c, key("a"), 5);
        tx.commit(() -> admin.skip(c, key("a"), 2, WINDOW, AUDIT));
        Mark m = require(c, key("a"));
        expect(m.mark() == 5, "mark " + m.mark() + ", expected 5");
        expect(m.recentIds().equals(List.of(2L, 5L, 4L)), "recentIds " + m.recentIds() + ", expected [2, 5, 4]");
        tx.commit(() -> admin.skip(c, key("a"), 5, WINDOW, AUDIT));
        Mark again = require(c, key("a"));
        expect(again.mark() == 5 && again.recentIds().equals(List.of(2L, 5L, 4L)),
                "a skip of an id in the window changed it: " + again.recentIds());
    }

    private void skipWithNoMarkInserts() {
        String c = consumer("skip-none");
        tx.commit(() -> admin.skip(c, key("a"), 7, WINDOW, AUDIT));
        Mark m = require(c, key("a"));
        expect(m.mark() == 7 && m.recentIds().equals(List.of(7L)) && m.position() == null,
                "mark " + m + ", expected 7, [7], no position");
    }

    private void skippedIdIsADuplicate() {
        String c = consumer("skip-dup");
        seed(c, key("a"), 3);
        tx.commit(() -> admin.skip(c, key("a"), 4, WINDOW, AUDIT));
        InboxEvent retried = InboxEvent.of("source", 4, "a", "stream", new Position(0, 104));
        expect(!tx.commit(() -> marks.advance(c, retried, WINDOW)).advanced(), "the skipped id advanced the mark");
    }

    private void resetOneAggregate() {
        String c = consumer("reset-one");
        seed(c, key("a"), 5);
        long lowered = tx.commit(() -> admin.reset(MarkSelector.aggregate(c, key("a")), 3, AUDIT));
        Mark m = require(c, key("a"));
        expect(lowered == 1, "lowered " + lowered + ", expected 1");
        expect(m.mark() == 3, "mark " + m.mark() + ", expected 3");
        expect(m.recentIds().equals(List.of(3L)), "recentIds " + m.recentIds() + ", expected [3]");
        expect(m.position() == null, "the position was not cleared");
        tx.commit(() -> admin.reset(MarkSelector.aggregate(c, key("a")), 1, AUDIT));
        expect(require(c, key("a")).recentIds().isEmpty(), "a reset below every recent id kept some");
        long none = tx.commit(() -> admin.reset(MarkSelector.aggregate(c, key("a")), 4, AUDIT));
        expect(none == 0, "a reset above the mark counted " + none);
        expect(require(c, key("a")).mark() == 1, "a reset raised the mark");
    }

    private void bulkReset() {
        String c = consumer("reset-bulk");
        seed(c, new MarkKey("s", "t1", "a"), 5);
        seed(c, new MarkKey("s", "t1", "b"), 2);
        seed(c, new MarkKey("s", "t2", "a"), 5);
        seed(c, new MarkKey("other", "t1", "a"), 5);
        MarkSelector stream = MarkSelector.stream(c, "s", "t1");
        long dry = tx.commit(() -> admin.countAbove(stream, 2));
        expect(dry == 1, "countAbove by stream " + dry + ", expected 1");
        expect(require(c, new MarkKey("s", "t1", "a")).mark() == 5, "countAbove wrote");
        long lowered = tx.commit(() -> admin.reset(stream, 2, AUDIT));
        expect(lowered == 1, "reset by stream lowered " + lowered + ", expected 1");
        expect(require(c, new MarkKey("s", "t1", "a")).mark() == 2, "the selected mark was not lowered");
        expect(require(c, new MarkKey("s", "t2", "a")).mark() == 5, "a mark of another stream was lowered");
        MarkSelector source = MarkSelector.source(c, "s");
        expect(tx.commit(() -> admin.countAbove(source, 1)) == 3, "countAbove by source, expected 3");
        long bySource = tx.commit(() -> admin.reset(source, 1, AUDIT));
        expect(bySource == 3, "reset by source lowered " + bySource + ", expected 3");
        expect(require(c, new MarkKey("other", "t1", "a")).mark() == 5, "a mark of another source was lowered");
    }

    private void delete() {
        String c = consumer("delete");
        seed(c, key("a"), 1);
        seed(c, key("b"), 1);
        seed(c + "-other", key("a"), 1);
        expect(tx.commit(() -> admin.count(c)) == 2, "count, expected 2");
        long removed = tx.commit(() -> admin.delete(c, AUDIT));
        expect(removed == 2, "removed " + removed + ", expected 2");
        expect(find(c, key("a")).isEmpty() && find(c, key("b")).isEmpty(), "a mark survived the delete");
        expect(find(c + "-other", key("a")).isPresent(), "the delete removed another consumer's mark");
    }

    private void rollbackLeavesNoTrace() {
        String c = consumer("rollback");
        seed(c, key("a"), 5);
        Mark before = require(c, key("a"));
        tx.rollback(() -> admin.skip(c, key("a"), 9, WINDOW, AUDIT));
        tx.rollback(() -> admin.reset(MarkSelector.source(c, "source"), 1, AUDIT));
        tx.rollback(() -> admin.delete(c, AUDIT));
        tx.rollback(() -> admin.skip(c, key("new"), 1, WINDOW, AUDIT));
        expect(before.equals(require(c, key("a"))), "a rolled back operation changed the mark");
        expect(find(c, key("new")).isEmpty(), "a rolled back skip left a mark");
    }
}
