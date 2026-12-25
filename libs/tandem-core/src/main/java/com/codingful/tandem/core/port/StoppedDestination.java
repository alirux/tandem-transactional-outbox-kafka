package com.codingful.tandem.core.port;

import java.time.Duration;
import java.util.Objects;

/**
 * A destination that does not answer, as {@link OutboxDispatcher#stopped} reports it (LLD-core §2.3).
 *
 * @param name     what the dispatcher calls the destination, never blank. The relay does not interpret it: it hands it
 *                 back to {@link OutboxDispatcher#isStopped}, so two destinations never share a name
 * @param duration how long the destination has not been answering, never negative
 * @since 1.1
 */
public record StoppedDestination(String name, Duration duration) {

    /**
     * @throws NullPointerException     if {@code name} or {@code duration} is null
     * @throws IllegalArgumentException if {@code name} is blank or {@code duration} is negative
     */
    public StoppedDestination {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(duration, "duration");
        if (name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must not be negative, got " + duration);
        }
    }

    /**
     * @param name     what the dispatcher calls the destination; not blank
     * @param duration how long it has not been answering; not negative
     * @return the stopped destination
     * @throws NullPointerException     if {@code name} or {@code duration} is null
     * @throws IllegalArgumentException if {@code name} is blank or {@code duration} is negative
     */
    public static StoppedDestination of(String name, Duration duration) {
        return new StoppedDestination(name, duration);
    }
}
