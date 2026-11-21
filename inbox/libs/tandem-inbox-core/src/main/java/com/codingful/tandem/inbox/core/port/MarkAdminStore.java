package com.codingful.tandem.inbox.core.port;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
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
}
