package com.codingful.tandem.inbox.core.port;

/**
 * The effect of one event (HLD §4.2, LLD-core §3.2): a closure over the caller's record, run by
 * {@link Inbox#apply} only for a new event. Three rules:
 *
 * <ol>
 *   <li>All the state it changes goes through the current transaction: the same database, the same
 *       connection.</li>
 *   <li>An effect outside the database goes through the consumer's own outbox in the same transaction,
 *       or carries an idempotency key derived from {@code (source, id)}.</li>
 *   <li>It does not manage the transaction: to fail, it throws.</li>
 * </ol>
 *
 * <p><b>SPI:</b> the application or a third party implements this interface and Tandem Inbox calls it.
 * A method added in a minor version is always {@code default}, so an existing implementation keeps
 * working (HLD-api-stability §2).
 */
@FunctionalInterface
public interface InboxHandler {

    /**
     * Applies the effect.
     *
     * @throws Exception any failure; the transaction is then marked rollback only
     */
    void handle() throws Exception;
}
