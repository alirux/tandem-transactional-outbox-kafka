package com.codingful.tandem.inbox.core;

/**
 * What the conditional write of the mark reports (HLD §5.1, LLD-core §3.4): either the mark advanced
 * and the event is new, or it did not and {@code found} is the row as it stands, read under the lock the
 * write took.
 *
 * @param advanced whether the mark advanced to the event's id
 * @param found    the row found when the mark did not advance; {@code null} when it did
 */
public record Advance(boolean advanced, Mark found) {

    /** The mark advanced: the event is new and is to be applied. */
    public static final Advance ADVANCED = new Advance(true, null);

    /**
     * @param advanced whether the mark advanced
     * @param found    the row found, present exactly when {@code advanced} is {@code false}
     * @throws IllegalArgumentException when {@code found} does not match {@code advanced}
     */
    public Advance {
        if (advanced == (found != null)) {
            throw new IllegalArgumentException("found must be present exactly when the mark did not advance");
        }
    }

    /**
     * @param found the row as it stands
     * @return the report of a write that did not advance the mark
     */
    public static Advance notAdvanced(Mark found) {
        return new Advance(false, java.util.Objects.requireNonNull(found, "found"));
    }
}
