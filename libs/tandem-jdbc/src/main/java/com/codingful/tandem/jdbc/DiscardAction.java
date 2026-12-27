package com.codingful.tandem.jdbc;

/**
 * What the relay must do before it discards an event, such as copying it elsewhere
 * ({@link FailureDecision#discardAfter}). It runs on the relay worker's thread, only once the discard has been admitted,
 * and may run again for the same event: {@link FailureHandler} states the same conditions on time and repetition.
 *
 * <p><b>SPI:</b> the application implements this interface and Tandem calls it. A method added in a
 * minor version is always {@code default}, so an existing implementation keeps working
 * (HLD-api-stability §4.1).
 *
 * @since 1.1
 */
@FunctionalInterface
public interface DiscardAction {

    /**
     * Does the work the discard depends on.
     *
     * @throws Exception if it could not be done: the row is then blocked instead of discarded
     */
    void run() throws Exception;
}
