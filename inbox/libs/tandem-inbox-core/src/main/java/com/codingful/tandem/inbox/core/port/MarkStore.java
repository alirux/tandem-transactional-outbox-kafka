package com.codingful.tandem.inbox.core.port;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import java.util.Optional;

/**
 * The mark of each aggregate, in the store of the effect (HLD §5.1, LLD-core §3.4). Works in the
 * caller's transaction: never commits, never rolls back, never opens a transaction of its own. The
 * store reports; the core decides.
 *
 * <p>An adapter proves its behaviour with {@code MarkStoreContract} of {@code tandem-inbox-test}, and
 * the row lock with its own concurrency tests.
 *
 * <p><b>SPI:</b> the application or a third party implements this interface and Tandem Inbox calls it.
 * A method added in a minor version is always {@code default}, so an existing implementation keeps
 * working (HLD-api-stability §2).
 */
public interface MarkStore {

    /**
     * The conditional write. With no row, inserts the mark at the event's id; with a mark below the
     * id, raises it, puts the id first among the newest {@code window} ids, stores the event's position
     * ({@code null} included) and leaves the skipped ids. With a mark at or above the id, or the id among
     * the skipped ids, writes nothing and reports the row, which stays locked until the caller's
     * transaction ends.
     *
     * @param consumer the consumer name
     * @param event    the event
     * @param window   how many recent ids to keep, at least 1
     * @return {@link Advance#ADVANCED}, or the row found
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Advance advance(String consumer, InboxEvent event, int window);

    /**
     * Reads one mark, without locking it, in the caller's transaction.
     *
     * @param consumer the consumer name
     * @param key      the mark's key
     * @return the mark, empty when the aggregate has none
     * @throws IllegalStateException when no transaction is active
     * @throws com.codingful.tandem.inbox.core.MarkStoreException when the store fails
     */
    Optional<Mark> find(String consumer, MarkKey key);
}
