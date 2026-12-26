package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.OperationKind;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.MarkAdminStore;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * The contract every {@link MarkAdminStore} passes (HLD-testing §2, LLD-test §9): the skip, the reset,
 * the delete and their dry runs, no trace of a rolled back operation, the audit trail read back and the
 * latest write to a selection of marks, the summary of a consumer name (LLD-admin §1). The marks are seeded and read
 * back through the {@link MarkStore} of the same database. Framework neutral: {@link #verify()} throws
 * one {@link AssertionError} listing every violation. How each operation is recorded is store specific and
 * left to the adapter's own tests; reading the records back is part of the contract.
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
        check("1 skip above the mark leaves it", this::skipAboveLeavesTheMark);
        check("2 skip below the mark enters the window", this::skipBelowEntersTheWindow);
        check("3 skip with no mark inserts one", this::skipWithNoMarkInserts);
        check("4 only the skipped id is refused", this::onlyTheSkippedIdIsRefused);
        check("5 reset of one aggregate", this::resetOneAggregate);
        check("6 bulk reset and its dry run", this::bulkReset);
        check("7 delete and its dry run", this::delete);
        check("8 rolled back operation leaves no trace", this::rollbackLeavesNoTrace);
        check("9 operations read back newest first", this::operationsReadBack);
        check("10 last write over each selector", this::lastWrite);
        check("11 reset from a skipped id undoes the skip", this::resetUndoesASkip);
        check("12 skipped ids the mark has passed are not listed", this::passedSkippedIdsAreNotListed);
        check("13 summary per source, stream and partition", this::summary);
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

    private static Instant later(Instant a, Instant b) {
        return a.isAfter(b) ? a : b;
    }

    private Optional<Mark> find(String consumer, MarkKey key) {
        return tx.commit(() -> marks.find(consumer, key));
    }

    private Mark require(String consumer, MarkKey key) {
        return find(consumer, key).orElseThrow(() -> new Violation("no mark for " + key));
    }

    private Mark skip(String consumer, MarkKey key, long id) {
        return tx.commit(() -> admin.skip(consumer, key, id, WINDOW, AUDIT));
    }

    /** Whether an event of {@code key} advances, at an offset no other event of the contract has. */
    private boolean advances(String consumer, MarkKey key, long id) {
        InboxEvent event = InboxEvent.of(key.source(), id, key.aggregateId(), key.stream(), new Position(0, 1000));
        return tx.commit(() -> marks.advance(consumer, event, WINDOW)).advanced();
    }

    /** The whole row but {@code updatedAt}. */
    private static void expectMark(Mark m, long mark, List<Long> recent, List<Long> skipped, Position position) {
        expect(m.mark() == mark && m.recentIds().equals(recent) && m.skippedIds().equals(skipped)
                        && Objects.equals(m.position(), position),
                m + ", expected mark " + mark + ", recentIds " + recent + ", skippedIds " + skipped + ", position "
                        + position);
    }

    private void skipAboveLeavesTheMark() {
        String c = consumer("skip-above");
        seed(c, key("a"), 5);
        Position last = new Position(0, 105);
        Mark after = skip(c, key("a"), 9);
        expectMark(after, 5, List.of(9L, 5L, 4L), List.of(9L), last);
        expect(after.equals(require(c, key("a"))), "skip returned " + after + ", not the row it left");
        skip(c, key("a"), 7);
        expectMark(require(c, key("a")), 5, List.of(7L, 9L, 5L), List.of(7L, 9L), last);
    }

    private void skipBelowEntersTheWindow() {
        String c = consumer("skip-below");
        seed(c, key("a"), 5);
        Position last = new Position(0, 105);
        skip(c, key("a"), 2);
        expectMark(require(c, key("a")), 5, List.of(2L, 5L, 4L), List.of(), last);
        skip(c, key("a"), 5);
        expectMark(require(c, key("a")), 5, List.of(2L, 5L, 4L), List.of(), last);
        skip(c, key("a"), 8);
        skip(c, key("a"), 8);
        expectMark(require(c, key("a")), 5, List.of(8L, 2L, 5L), List.of(8L), last);
    }

    private void skipWithNoMarkInserts() {
        String c = consumer("skip-none");
        long[][] idAndStart = {{7, 0}, {1, 0}, {0, -1}, {-5, -6}};
        for (long[] row : idAndStart) {
            long id = row[0];
            MarkKey key = key("id" + id);
            skip(c, key, id);
            expectMark(require(c, key), row[1], List.of(id), List.of(id), null);
            expect(!advances(c, key, id), "the skipped id " + id + " advanced");
            expect(advances(c, key, id + 1), "the id after the skipped " + id + " did not advance");
        }
        MarkKey lowest = key("lowest");
        skip(c, lowest, Long.MIN_VALUE);
        expectMark(require(c, lowest), Long.MIN_VALUE, List.of(Long.MIN_VALUE), List.of(), null);
        expect(!advances(c, lowest, Long.MIN_VALUE), "the skipped Long.MIN_VALUE advanced");
        expect(advances(c, lowest, Long.MIN_VALUE + 1), "the id after Long.MIN_VALUE did not advance");
    }

    private void onlyTheSkippedIdIsRefused() {
        String c = consumer("skip-dup");
        seed(c, key("a"), 3);
        skip(c, key("a"), 100);
        expect(!advances(c, key("a"), 100), "the skipped id advanced");
        for (long id = 4; id <= 4 + WINDOW; id++) {
            expect(advances(c, key("a"), id), "id " + id + ", between the mark and the skipped id, did not advance");
        }
        expect(!require(c, key("a")).recentIds().contains(100L), "the skipped id is still in the window");
        expect(!advances(c, key("a"), 100), "the skipped id advanced once out of the window, after advances");
        for (long id = 101; id <= 101 + WINDOW; id++) {
            skip(c, key("a"), id);
        }
        expect(!advances(c, key("a"), 100), "the skipped id advanced once out of the window, after skips");
        expect(advances(c, key("a"), 200), "an id above the skipped ones did not advance");
    }

    private void resetOneAggregate() {
        String c = consumer("reset-one");
        seed(c, key("a"), 5);
        MarkSelector a = MarkSelector.aggregate(c, key("a"));
        long changed = tx.commit(() -> admin.reset(a, 3, AUDIT));
        expect(changed == 1, "changed " + changed + ", expected 1");
        expectMark(require(c, key("a")), 3, List.of(3L), List.of(), null);
        tx.commit(() -> admin.reset(a, 1, AUDIT));
        expect(require(c, key("a")).recentIds().isEmpty(), "a reset below every recent id kept some");
        for (long above : new long[] {1, 4}) {
            Mark before = require(c, key("a"));
            long none = tx.commit(() -> admin.reset(a, above, AUDIT));
            expect(none == 0, "a reset to " + above + ", not below the mark, counted " + none);
            expect(before.equals(require(c, key("a"))), "a reset to " + above + " changed " + before);
        }
    }

    private void resetUndoesASkip() {
        String c = consumer("reset-skip");
        seed(c, key("a"), 5);
        skip(c, key("a"), 7);
        skip(c, key("a"), 9);
        MarkSelector a = MarkSelector.aggregate(c, key("a"));
        expect(tx.commit(() -> admin.countAbove(a, 8)) == 1, "countAbove from a skipped id, expected 1");
        long changed = tx.commit(() -> admin.reset(a, 8, AUDIT));
        expect(changed == 1, "a reset from a skipped id changed " + changed + ", expected 1");
        expectMark(require(c, key("a")), 5, List.of(7L, 5L), List.of(7L), new Position(0, 105));
        expect(!advances(c, key("a"), 7), "the id skipped below the reset advanced");
        expect(advances(c, key("a"), 9), "the id did not advance once its skip was undone");
    }

    private void passedSkippedIdsAreNotListed() {
        String c = consumer("skip-passed");
        seed(c, key("a"), 5);
        skip(c, key("a"), 6);
        skip(c, key("a"), 9);
        expect(advances(c, key("a"), 7), "id 7 did not advance");
        expect(require(c, key("a")).skippedIds().equals(List.of(9L)),
                "find lists " + require(c, key("a")).skippedIds() + ", expected [9]");
        InboxEvent duplicate = InboxEvent.of("source", 7, "a", "stream", null);
        Mark found = tx.commit(() -> marks.advance(c, duplicate, WINDOW)).found();
        expect(found != null && found.skippedIds().equals(List.of(9L)), "a duplicate reported " + found);
        Mark after = skip(c, key("a"), 8);
        expect(after.skippedIds().equals(List.of(8L, 9L)), "a later skip lists " + after.skippedIds());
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
        long changed = tx.commit(() -> admin.reset(stream, 2, AUDIT));
        expect(changed == 1, "reset by stream changed " + changed + ", expected 1");
        expect(require(c, new MarkKey("s", "t1", "a")).mark() == 2, "the selected mark was not lowered");
        expect(require(c, new MarkKey("s", "t2", "a")).mark() == 5, "a mark of another stream was lowered");
        MarkSelector source = MarkSelector.source(c, "s");
        expect(tx.commit(() -> admin.countAbove(source, 1)) == 3, "countAbove by source, expected 3");
        long bySource = tx.commit(() -> admin.reset(source, 1, AUDIT));
        expect(bySource == 3, "reset by source changed " + bySource + ", expected 3");
        expect(require(c, new MarkKey("other", "t1", "a")).mark() == 5, "a mark of another source was lowered");

        // A mark below the point of the reset is selected for its skipped id alone.
        MarkKey skipped = new MarkKey("s", "t1", "b");
        skip(c, skipped, 9);
        skip(c, new MarkKey("s", "t2", "a"), 9);
        expect(tx.commit(() -> admin.countAbove(stream, 3)) == 1, "countAbove by stream of a skipped id, expected 1");
        expect(require(c, skipped).skippedIds().equals(List.of(9L)), "countAbove undid a skip");
        expect(tx.commit(() -> admin.reset(stream, 3, AUDIT)) == 1, "reset by stream of a skipped id, expected 1");
        expect(require(c, skipped).skippedIds().isEmpty(), "the skip above the reset survived");
        expect(require(c, new MarkKey("s", "t2", "a")).skippedIds().equals(List.of(9L)),
                "a skip of another stream was undone");
        expect(tx.commit(() -> admin.reset(source, 3, AUDIT)) == 1, "reset by source of a skipped id, expected 1");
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
        expect(tx.commit(() -> admin.operations(c, Long.MAX_VALUE, 10)).isEmpty(),
                "a rolled back operation left a record");
    }

    private void operationsReadBack() {
        String c = consumer("operations");
        seed(c, key("a"), 5);
        tx.commit(() -> admin.skip(c, key("a"), 9, WINDOW, AUDIT));
        tx.commit(() -> admin.reset(MarkSelector.stream(c, "source", "stream"), 3, AUDIT));
        tx.commit(() -> admin.delete(c, AUDIT));
        tx.commit(() -> admin.skip(c + "-other", key("a"), 1, WINDOW, AUDIT));
        List<Operation> all = tx.commit(() -> admin.operations(c, Long.MAX_VALUE, 10));
        expect(all.size() == 3, "read " + all.size() + " operations, expected 3");
        expect(all.stream().map(Operation::kind).toList()
                        .equals(List.of(OperationKind.DELETE, OperationKind.RESET, OperationKind.SKIP)),
                "kinds " + all.stream().map(Operation::kind).toList() + ", expected newest first");
        expect(all.get(0).id() > all.get(1).id() && all.get(1).id() > all.get(2).id(), "ids not decreasing");
        Operation skip = all.get(2);
        expect("source".equals(skip.source()) && "stream".equals(skip.stream()) && "a".equals(skip.aggregateId())
                        && Long.valueOf(9).equals(skip.eventId()) && Long.valueOf(5).equals(skip.markBefore())
                        && Long.valueOf(5).equals(skip.markAfter()) && skip.marksChanged() == 1,
                "skip read back as " + skip);
        expect(AUDIT.operator().equals(skip.operator()) && AUDIT.reason().equals(skip.reason()),
                "audit read back as " + skip.operator() + ", " + skip.reason());
        Operation reset = all.get(1);
        expect("stream".equals(reset.stream()) && reset.aggregateId() == null
                        && Long.valueOf(4).equals(reset.eventId()) && reset.marksChanged() == 1,
                "reset read back as " + reset);
        Operation delete = all.get(0);
        expect(delete.source() == null && delete.eventId() == null && delete.marksChanged() == 1,
                "delete read back as " + delete);
        List<Operation> page = tx.commit(() -> admin.operations(c, all.get(0).id(), 1));
        expect(page.size() == 1 && page.get(0).id() == all.get(1).id(), "the page below the newest is " + page);
        expect(tx.commit(() -> admin.operations(c, all.get(2).id(), 10)).isEmpty(), "a page below the oldest");
    }

    private void lastWrite() {
        String c = consumer("last-write");
        expect(tx.commit(() -> admin.lastWrite(c)).isEmpty(), "a consumer with no mark has a last write");
        expect(tx.commit(() -> admin.lastWrite(MarkSelector.source(c, "s"))).isEmpty(),
                "a source with no mark has a last write");
        seed(c, new MarkKey("s", "t1", "a"), 1);
        seed(c, new MarkKey("s", "t2", "b"), 1);
        Instant t1 = require(c, new MarkKey("s", "t1", "a")).updatedAt();
        Instant t2 = require(c, new MarkKey("s", "t2", "b")).updatedAt();
        Instant latest = t1.isAfter(t2) ? t1 : t2;
        expect(tx.commit(() -> admin.lastWrite(c)).equals(Optional.of(latest)), "lastWrite(consumer)");
        expect(tx.commit(() -> admin.lastWrite(MarkSelector.source(c, "s"))).equals(Optional.of(latest)),
                "lastWrite(source)");
        expect(tx.commit(() -> admin.lastWrite(MarkSelector.stream(c, "s", "t1"))).equals(Optional.of(t1)),
                "lastWrite(stream)");
        expect(tx.commit(() -> admin.lastWrite(MarkSelector.aggregate(c, new MarkKey("s", "t2", "b"))))
                .equals(Optional.of(t2)), "lastWrite(aggregate)");
        expect(tx.commit(() -> admin.lastWrite(MarkSelector.source(c, "other"))).isEmpty(),
                "lastWrite of another source");
    }

    private void summary() {
        String c = consumer("summary");
        MarkSummary empty = tx.commit(() -> admin.summary(c));
        expect(empty.marks() == 0 && empty.streams().isEmpty() && empty.lastWrite() == null,
                "a consumer with no mark summarised as " + empty);
        expect(empty.readAt() != null, "no readAt");
        seed(c, new MarkKey("s", "t1", "a"), 3);
        seed(c, new MarkKey("s", "t1", "b"), 1);
        seed(c, new MarkKey("s", "t2", "c"), 2);
        MarkKey noPosition = new MarkKey("s", "t2", "d");
        tx.commit(() -> admin.skip(c, noPosition, 5, WINDOW, AUDIT));
        Instant latest = require(c, noPosition).updatedAt();
        MarkSummary summary = tx.commit(() -> admin.summary(c));
        expect(summary.consumer().equals(c), "consumer " + summary.consumer());
        expect(summary.marks() == 4, "marks " + summary.marks());
        expect(summary.writtenRecently() == 4, "writtenRecently " + summary.writtenRecently());
        expect(latest.equals(summary.lastWrite()), "lastWrite " + summary.lastWrite() + ", expected " + latest);
        expect(summary.streams().size() == 2, "streams " + summary.streams());
        MarkSummary.StreamMarks t1 = summary.streams().get(0);
        MarkSummary.StreamMarks t2 = summary.streams().get(1);
        Instant t1Last = later(require(c, new MarkKey("s", "t1", "a")).updatedAt(),
                require(c, new MarkKey("s", "t1", "b")).updatedAt());
        Instant t2Last = require(c, new MarkKey("s", "t2", "c")).updatedAt();
        expect(t1.stream().equals("t1") && t1.marks() == 2
                && t1.partitions().equals(List.of(new MarkSummary.PartitionOffset(0, 103, t1Last))), "t1 " + t1);
        // The mark without a position (d, written by the skip) counts in the stream, not in the partition.
        expect(t2.stream().equals("t2") && t2.marks() == 2
                && t2.partitions().equals(List.of(new MarkSummary.PartitionOffset(0, 102, t2Last))), "t2 " + t2);
        expect(tx.commit(() -> admin.summary(consumer("summary-other"))).marks() == 0,
                "another consumer name's marks counted");

        // A skip of a mark that keeps a position does not make its partition look recent: the partition's
        // latest write stays the consumer's (a's, written before b), while the stream's moves to the skip.
        MarkKey b = new MarkKey("s", "t1", "b");
        Instant aLast = require(c, new MarkKey("s", "t1", "a")).updatedAt();
        tx.commit(() -> admin.skip(c, b, 9, WINDOW, AUDIT));
        Instant skippedAt = require(c, b).updatedAt();
        MarkSummary.StreamMarks t1After = tx.commit(() -> admin.summary(c)).streams().get(0);
        expect(t1After.lastWrite().equals(skippedAt), "t1 lastWrite after the skip " + t1After);
        expect(t1After.partitions().size() == 1 && t1After.partitions().get(0).lastWrite().equals(aLast),
                "t1's partition after a skip of b: " + t1After.partitions() + ", expected the last write of a " + aLast);
    }
}
