package com.codingful.tandem.inbox.core;

/** The classification of an event found at or below its mark (HLD §3.2, LLD-core §5.3). Pure logic. */
final class Diagnosis {

    enum Kind {
        /** Same partition, at an offset the mark has already passed: read before. */
        REDELIVERY,
        /** A new offset, and the id among the last ids applied or skipped. */
        REPUBLISH,
        /** A new offset, and the id never applied: a probable ordering violation. */
        ORDER_VIOLATION
    }

    private Diagnosis() {
    }

    static Kind classify(InboxEvent event, Mark found) {
        Position at = event.position();
        Position stored = found.position();
        if (at != null && stored != null && at.partition() == stored.partition() && at.offset() <= stored.offset()) {
            return Kind.REDELIVERY;
        }
        if (found.recentIds().contains(event.id())) {
            return Kind.REPUBLISH;
        }
        return Kind.ORDER_VIOLATION;
    }
}
