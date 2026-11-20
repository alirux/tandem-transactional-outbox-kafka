package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * The contract every {@link MarkStore} passes (HLD-testing §2, LLD-test §3): the conditional write,
 * what it reports, and no trace of a rolled back transaction. Framework neutral: {@link #verify()}
 * throws one {@link AssertionError} listing every violation. The row lock is not checked: only the
 * adapter's own concurrency tests can drive it.
 *
 * <p>Each run uses a consumer name of its own, so it needs no empty store.
 */
public final class MarkStoreContract {

    private static final int WINDOW = 3;

    private final MarkStore store;
    private final ContractTransactions tx;
    private final String consumer = "contract-" + UUID.randomUUID();
    private final List<String> violations = new ArrayList<>();

    private MarkStoreContract(MarkStore store, ContractTransactions tx) {
        this.store = Objects.requireNonNull(store, "store");
        this.tx = Objects.requireNonNull(tx, "transactions");
    }

    /**
     * @param store        the store under test
     * @param transactions how to run work in a new transaction of that store
     * @return the contract, to {@link #verify()}
     */
    public static MarkStoreContract of(MarkStore store, ContractTransactions transactions) {
        return new MarkStoreContract(store, transactions);
    }

    /**
     * Runs every check.
     *
     * @throws AssertionError listing every violation, when there is any
     */
    public void verify() {
        check("1 first event advances", this::firstEventAdvances);
        check("2 higher id advances and keeps the window", this::higherIdAdvances);
        check("3 equal or lower id reports the row", this::duplicateReportsTheRow);
        check("4 smaller window trims at the next advance", this::smallerWindowTrimsLater);
        check("5 rolled back advance leaves no trace", this::rollbackLeavesNoTrace);
        check("6 each key part separates the marks", this::keysAreSeparate);
        check("7 unknown key is empty", this::unknownKeyIsEmpty);
        check("8 bounds round trip", this::boundsRoundTrip);
        if (!violations.isEmpty()) {
            throw new AssertionError("MarkStore contract violated:\n  " + String.join("\n  ", violations));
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

    private static InboxEvent event(String aggregate, long id, Position position) {
        return InboxEvent.of("source", id, aggregate, "stream", position);
    }

    private Advance advance(InboxEvent event, int window) {
        return tx.commit(() -> store.advance(consumer, event, window));
    }

    private Optional<Mark> find(MarkKey key) {
        return tx.commit(() -> store.find(consumer, key));
    }

    private Mark require(MarkKey key) {
        return find(key).orElseThrow(() -> new Violation("no mark for " + key));
    }

    private void firstEventAdvances() {
        InboxEvent e = event("a1", 5, new Position(2, 40));
        expect(advance(e, WINDOW).advanced(), "the first event did not advance");
        Mark m = require(e.key());
        expect(m.mark() == 5, "mark " + m.mark() + ", expected 5");
        expect(m.recentIds().equals(List.of(5L)), "recentIds " + m.recentIds() + ", expected [5]");
        expect(new Position(2, 40).equals(m.position()), "position " + m.position() + ", expected (2, 40)");
    }

    private void higherIdAdvances() {
        for (long id = 1; id <= 5; id++) {
            expect(advance(event("a2", id, new Position(0, id)), WINDOW).advanced(), "id " + id + " did not advance");
        }
        Mark m = require(event("a2", 0, null).key());
        expect(m.mark() == 5, "mark " + m.mark() + ", expected 5");
        expect(m.recentIds().equals(List.of(5L, 4L, 3L)), "recentIds " + m.recentIds() + ", expected [5, 4, 3]");
        expect(advance(event("a2", 6, null), WINDOW).advanced(), "id 6 without position did not advance");
        expect(require(event("a2", 0, null).key()).position() == null, "the position did not follow to null");
    }

    private void duplicateReportsTheRow() {
        advance(event("a3", 7, new Position(1, 70)), WINDOW);
        Mark before = require(event("a3", 0, null).key());
        for (long id : new long[] {7, 3}) {
            Advance a = advance(event("a3", id, new Position(1, 99)), WINDOW);
            expect(!a.advanced(), "id " + id + " advanced over mark 7");
            expect(before.equals(a.found()), "id " + id + " reported " + a.found() + ", expected " + before);
        }
        expect(before.equals(require(event("a3", 0, null).key())), "a duplicate changed the row");
    }

    private void smallerWindowTrimsLater() {
        for (long id = 1; id <= 3; id++) {
            advance(event("a4", id, null), WINDOW);
        }
        advance(event("a4", 2, null), 1);
        expect(require(event("a4", 0, null).key()).recentIds().size() == 3, "a duplicate trimmed the window");
        advance(event("a4", 4, null), 1);
        expect(require(event("a4", 0, null).key()).recentIds().equals(List.of(4L)), "the window was not trimmed to 1");
    }

    private void rollbackLeavesNoTrace() {
        InboxEvent first = event("a5", 1, null);
        tx.rollback(() -> store.advance(consumer, first, WINDOW));
        expect(find(first.key()).isEmpty(), "a rolled back insert left a mark");
        advance(first, WINDOW);
        Mark before = require(first.key());
        tx.rollback(() -> store.advance(consumer, event("a5", 2, null), WINDOW));
        expect(before.equals(require(first.key())), "a rolled back update changed the mark");
    }

    private void keysAreSeparate() {
        advance(InboxEvent.of("s", 10, "agg", "t", null), WINDOW);
        String[][] others = {{"s2", "agg", "t"}, {"s", "agg2", "t"}, {"s", "agg", "t2"}};
        for (String[] o : others) {
            expect(advance(InboxEvent.of(o[0], 1, o[1], o[2], null), WINDOW).advanced(),
                    "the mark of (s, agg, t) shadowed " + String.join(", ", o));
        }
        boolean other = tx.commit(() -> store.advance("other-" + consumer, InboxEvent.of("s", 1, "agg", "t", null), WINDOW))
                .advanced();
        expect(other, "the mark of one consumer shadowed another consumer's");
    }

    private void unknownKeyIsEmpty() {
        expect(find(new MarkKey("never", "seen", "anywhere")).isEmpty(), "found a mark never written");
    }

    private void boundsRoundTrip() {
        String longName = "x".repeat(254) + "é";
        InboxEvent low = InboxEvent.of(longName, Long.MIN_VALUE, longName, longName, null);
        expect(advance(low, WINDOW).advanced(), "Long.MIN_VALUE did not advance");
        InboxEvent high = InboxEvent.of(longName, Long.MAX_VALUE, longName, longName, null);
        expect(advance(high, WINDOW).advanced(), "Long.MAX_VALUE did not advance");
        Mark m = require(high.key());
        expect(m.mark() == Long.MAX_VALUE, "mark " + m.mark() + ", expected Long.MAX_VALUE");
        expect(m.recentIds().equals(List.of(Long.MAX_VALUE, Long.MIN_VALUE)), "recentIds " + m.recentIds());
    }
}
