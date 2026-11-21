package com.codingful.tandem.inbox.core.port;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import java.util.Optional;

/**
 * The operations on the marks (HLD-recovery §2, LLD-core §12.2): read a mark, skip a poison event,
 * reset marks to reprocess, delete the marks of a consumer name. They act on the marks only, never on
 * the business state, and each write is recorded with its {@link Audit}.
 *
 * <p>Every method runs in the transaction current on the calling thread, as {@link Inbox#apply} does,
 * and fails with {@link IllegalStateException} when there is none. Reprocessing runs with the consumer
 * stopped: stop it, reset the marks, move the broker's offsets back, start it again.
 *
 * <p><b>Provided:</b> Tandem Inbox implements this interface ({@code MarkAdmin}); applications call it
 * and do not implement it. A minor version may add abstract methods (HLD-api-stability §2).
 */
public interface InboxAdmin {

    /**
     * Reads one mark: its value, its last ids and the position of its last applied record.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @return the mark, empty when the aggregate has none
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Mark> mark(String consumer, MarkKey key);

    /**
     * Skips one event: raises the mark to {@code id} when it is below it and puts {@code id} among the
     * last ids, so that the retried record is an ordinary duplicate. Leaves the position. With no mark,
     * creates one at {@code id}. Recorded.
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
     * on are applied again; removes the ids above it from each mark's last ids and clears its position.
     * Never raises a mark. Recorded, also when it changes nothing.
     *
     * @param selector the marks
     * @param fromId   the first event id to apply again; above {@link Long#MIN_VALUE}
     * @param audit    who resets them and why
     * @return how many marks were lowered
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
     * @return how many marks {@code reset} would lower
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
}
