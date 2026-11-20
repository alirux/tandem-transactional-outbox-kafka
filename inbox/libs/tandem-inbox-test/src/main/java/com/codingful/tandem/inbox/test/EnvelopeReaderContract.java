package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The contract a custom {@link EnvelopeReader} passes (HLD §2.1, LLD-test §4). Framework neutral:
 * {@link #verify()} throws one {@link AssertionError} listing every violation, naming the check and the
 * delivery's stream and position, never a header value.
 *
 * <pre>{@code
 * EnvelopeReaderContract.of(reader)
 *         .events(deliveries)          // one aggregate's events, in the producer's order
 *         .republished(first, again)   // optional
 *         .unreadable(malformed)       // optional
 *         .verify();
 * }</pre>
 */
public final class EnvelopeReaderContract {

    private final EnvelopeReader reader;
    private final List<Delivery> events = new ArrayList<>();
    private final List<Delivery[]> republished = new ArrayList<>();
    private final List<Delivery> unreadable = new ArrayList<>();
    private final List<String> violations = new ArrayList<>();

    private EnvelopeReaderContract(EnvelopeReader reader) {
        this.reader = Objects.requireNonNull(reader, "reader");
    }

    /**
     * @param reader the reader under test
     * @return the contract, to fill and {@link #verify()}
     */
    public static EnvelopeReaderContract of(EnvelopeReader reader) {
        return new EnvelopeReaderContract(reader);
    }

    /**
     * @param deliveries at least two events of one aggregate, in the producer's order
     * @return this contract
     */
    public EnvelopeReaderContract events(List<Delivery> deliveries) {
        events.addAll(deliveries);
        return this;
    }

    /**
     * @param first a delivery of an event
     * @param again a delivery of the same event, republished at another position
     * @return this contract
     */
    public EnvelopeReaderContract republished(Delivery first, Delivery again) {
        republished.add(new Delivery[] {first, again});
        return this;
    }

    /**
     * @param deliveries deliveries the reader must refuse
     * @return this contract
     */
    public EnvelopeReaderContract unreadable(List<Delivery> deliveries) {
        unreadable.addAll(deliveries);
        return this;
    }

    /**
     * Runs every check.
     *
     * @throws AssertionError listing every violation, when there is any
     * @throws IllegalStateException when fewer than two events were given
     */
    public void verify() {
        if (events.size() < 2) {
            throw new IllegalStateException("give at least two events of one aggregate");
        }
        List<InboxEvent> read = new ArrayList<>();
        for (Delivery d : events) {
            InboxEvent e = read("1 every event reads", d);
            if (e == null) {
                continue;
            }
            read.add(e);
            InboxEvent again = read("1 every event reads", d);
            expect(e.equals(again), "1 two reads are equal", d);
            expect(e.stream().equals(d.stream()) && Objects.equals(e.position(), d.position()),
                    "2 stream and position are the delivery's", d);
        }
        for (int i = 1; i < read.size(); i++) {
            InboxEvent previous = read.get(i - 1);
            InboxEvent current = read.get(i);
            expect(current.id() > previous.id(), "3 ids strictly increase", events.get(i));
            expect(current.source().equals(previous.source()) && current.aggregateId().equals(previous.aggregateId()),
                    "3 one source and one aggregate", events.get(i));
        }
        for (Delivery[] pair : republished) {
            InboxEvent a = read("4 republished reads", pair[0]);
            InboxEvent b = read("4 republished reads", pair[1]);
            if (a != null && b != null) {
                expect(a.source().equals(b.source()) && a.id() == b.id() && a.aggregateId().equals(b.aggregateId()),
                        "4 a republish keeps the identity", pair[1]);
            }
        }
        List<Delivery> refused = new ArrayList<>(unreadable);
        refused.add(new Delivery("contract-empty", null, Map.of(), new Position(0, 0)));
        for (Delivery d : refused) {
            try {
                InboxEvent e = reader.read(d);
                violations.add("5 unreadable is refused: read " + (e == null ? "null" : "an event") + " " + where(d));
            } catch (EnvelopeException expected) {
                // the contract
            } catch (RuntimeException e) {
                violations.add("5 unreadable is refused: threw " + e.getClass().getName() + " " + where(d));
            }
        }
        if (!violations.isEmpty()) {
            throw new AssertionError("EnvelopeReader contract violated:\n  " + String.join("\n  ", violations));
        }
    }

    private InboxEvent read(String check, Delivery d) {
        try {
            InboxEvent e = reader.read(d);
            if (e == null) {
                violations.add(check + ": null " + where(d));
            }
            return e;
        } catch (RuntimeException e) {
            violations.add(check + ": threw " + e.getClass().getName() + " " + where(d));
            return null;
        }
    }

    private void expect(boolean condition, String check, Delivery d) {
        if (!condition) {
            violations.add(check + " " + where(d));
        }
    }

    private static String where(Delivery d) {
        return "(stream " + d.stream() + ", position " + d.position() + ")";
    }
}
