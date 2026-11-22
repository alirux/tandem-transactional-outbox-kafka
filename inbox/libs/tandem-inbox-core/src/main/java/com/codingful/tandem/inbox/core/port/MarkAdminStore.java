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
 * The store side of the operations on the marks (HLD §5.1, LLD-core §12.3). Works in the caller's
 * transaction, as {@link MarkStore} does: never commits, never rolls back, never opens a transaction of
 * its own. Each write records its operation in the same transaction.
 *
 * <p>An adapter proves its behaviour with {@code MarkAdminStoreContract} of {@code tandem-inbox-test}.
 *
 * <p><b>SPI:</b> the application or a third party implements this interface and Tandem Inbox calls it.
 * A method added in a minor version is always {@code default}, so an existing implementation keeps
 * working (HLD-api-stability §2).
 */
public interface MarkAdminStore {

    /**
     * Reads one mark, without locking it.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @return the mark, empty when the aggregate has none
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Mark> find(String consumer, MarkKey key);

    /**
     * Raises the mark to {@code id} when below it and puts {@code id} first among the newest
     * {@code window} ids unless it is already there; leaves the position. With no mark, inserts one at
     * {@code id} with no position. Records the operation with the marks before and after.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @param id       the skipped id
     * @param window   how many recent ids to keep, at least 1
     * @param audit    who and why
     * @return the mark after the skip
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Mark skip(String consumer, MarkKey key, long id, int window, Audit audit);

    /**
     * Lowers to {@code mark} every selected mark above it, keeps in each window only the ids at or below
     * it, clears the position of each mark it lowers. Records the operation, also when it changes nothing.
     *
     * @param selector the marks
     * @param mark     the new mark
     * @param audit    who and why
     * @return how many marks were lowered
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    long reset(MarkSelector selector, long mark, Audit audit);

    /**
     * The dry run of {@link #reset}.
     *
     * @param selector the marks
     * @param mark     the new mark
     * @return how many selected marks are above {@code mark}
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    long countAbove(MarkSelector selector, long mark);

    /**
     * Removes every mark of a consumer name. Records the operation.
     *
     * @param consumer the consumer name
     * @param audit    who and why
     * @return how many marks were removed
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    long delete(String consumer, Audit audit);

    /**
     * The dry run of {@link #delete}.
     *
     * @param consumer the consumer name
     * @return how many marks the consumer name has
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    long count(String consumer);

    /**
     * Reads the recorded operations of a consumer name with an id below {@code beforeId}, newest first. A
     * record this version cannot read (a kind written by a later version) is left out.
     *
     * @param consumer the consumer name
     * @param beforeId the operations returned have a lower id
     * @param limit    the largest number of operations returned, at least 1
     * @return the operations, newest first
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    List<Operation> operations(String consumer, long beforeId, int limit);

    /**
     * The latest {@code updatedAt} among the selected marks.
     *
     * @param selector the marks
     * @return the latest write, empty when none is selected
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Instant> lastWrite(MarkSelector selector);

    /**
     * The latest {@code updatedAt} among the marks of a consumer name.
     *
     * @param consumer the consumer name
     * @return the latest write, empty when it has no mark
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Instant> lastWrite(String consumer);

    /**
     * Summarises the marks of a consumer name, reading them once, with {@link MarkSummary#of}: one group per
     * source, stream and partition of the kept positions, the recent window ending at the store's clock.
     *
     * @param consumer the consumer name
     * @return the summary
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    MarkSummary summary(String consumer);
}
