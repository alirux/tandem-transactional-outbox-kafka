package com.codingful.tandem.inbox.core.port;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * The operations on the marks (HLD-recovery §2, LLD-core §12.2): read a mark, skip a poison event,
 * reset marks to reprocess, delete the marks of a consumer name. They act on the marks only, never on
 * the business state, and each write is recorded with its {@link Audit}.
 *
 * <p>Every method runs in the transaction current on the calling thread, as {@link Inbox#apply} does,
 * and fails with {@link IllegalStateException} when there is none. Reprocessing runs with the consumer
 * stopped: stop it, reset the marks, move the broker's offsets back, start it again. The audit trail of the
 * operations and the time of the latest write to the marks are read with {@link #operations} and
 * {@link #lastWrite(MarkSelector)}, the state of a consumer name's marks with {@link #summary}.
 *
 * <p><b>Provided:</b> Tandem Inbox implements this interface ({@code MarkAdmin}); applications call it
 * and do not implement it. A minor version may add abstract methods (HLD-api-stability §2).
 */
public interface InboxAdmin {

    /**
     * Reads one mark: its value, its last ids, its skipped ids and the position of its last applied record.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @return the mark, empty when the aggregate has none
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Mark> mark(String consumer, MarkKey key);

    /**
     * Skips one event: refuses {@code id} from now on, by putting it among the last ids and, when it is
     * above the mark, among the skipped ids, so that the retried record is an ordinary duplicate. Leaves the
     * mark and the position: the events below and above {@code id} are applied as before. With no mark,
     * creates one at 0, or just below {@code id} when it is 0 or negative. Recorded. A {@link #reset} from
     * {@code id} undoes it.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @param id       the id of the event to skip
     * @param audit    who skips it and why
     * @return the mark after the skip
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails; the transaction is
     *         then rollback only
     */
    Mark skip(String consumer, MarkKey key, long id, Audit audit);

    /**
     * Lowers every selected mark above {@code fromId - 1} to it, so that the events from {@code fromId}
     * on are applied again, and clears the position of each mark it lowers. Removes the ids from
     * {@code fromId} on from the last ids and the skipped ids of every selected mark, which undoes their
     * skip. Never raises a mark. Recorded, also when it changes nothing.
     *
     * @param selector the marks
     * @param fromId   the first event id to apply again; above {@link Long#MIN_VALUE}
     * @param audit    who resets them and why
     * @return how many marks were changed
     * @throws IllegalArgumentException when {@code fromId} is {@link Long#MIN_VALUE}
     * @throws IllegalStateException    when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails; the transaction is
     *         then rollback only
     */
    long reset(MarkSelector selector, long fromId, Audit audit);

    /**
     * The dry run of {@link #reset}: writes nothing.
     *
     * @param selector the marks
     * @param fromId   the first event id to apply again; above {@link Long#MIN_VALUE}
     * @return how many marks {@code reset} would change
     * @throws IllegalArgumentException when {@code fromId} is {@link Long#MIN_VALUE}
     * @throws IllegalStateException    when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    long resetDryRun(MarkSelector selector, long fromId);

    /**
     * Removes every mark of a consumer name, after a rebuild under a new name. Recorded.
     *
     * @param consumer the consumer name
     * @param audit    who deletes them and why
     * @return how many marks were removed
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails; the transaction is
     *         then rollback only
     */
    long deleteMarks(String consumer, Audit audit);

    /**
     * The dry run of {@link #deleteMarks}: writes nothing.
     *
     * @param consumer the consumer name
     * @return how many marks {@code deleteMarks} would remove
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    long deleteMarksDryRun(String consumer);

    /**
     * Reads the audit trail of a consumer name: its operations with an id below {@code beforeId}, newest
     * first (LLD-admin §1.2).
     *
     * @param consumer the consumer name
     * @param beforeId the operations returned have a lower id; {@link Long#MAX_VALUE} for the newest
     * @param limit    the largest number of operations returned, 1 to {@value #MAX_OPERATIONS}
     * @return the operations, newest first; empty when there are no more
     * @throws IllegalArgumentException when {@code limit} is out of range
     * @throws IllegalStateException    when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    List<Operation> operations(String consumer, long beforeId, int limit);

    /**
     * The latest write to the selected marks, by the consumer or by an operation: on a consumer meant to be
     * stopped, a recent time says that it is not.
     *
     * @param selector the marks
     * @return the latest {@code updatedAt} among them, empty when none is selected
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Instant> lastWrite(MarkSelector selector);

    /**
     * The latest write to every mark of a consumer name; see {@link #lastWrite(MarkSelector)}.
     *
     * @param consumer the consumer name
     * @return the latest {@code updatedAt} among its marks, empty when it has none
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Instant> lastWrite(String consumer);

    /**
     * Summarises the marks of a consumer name in one read: their count, how many were written in the last
     * minute, the latest write, per source and stream, and the highest offset kept on each partition. Its
     * cost grows with the consumer name's marks (LLD-admin §1.5).
     *
     * @param consumer the consumer name
     * @return the summary; zero counts and no stream when it has no mark
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    MarkSummary summary(String consumer);

    /** The largest page of {@link #operations}. */
    int MAX_OPERATIONS = 1000;
}
