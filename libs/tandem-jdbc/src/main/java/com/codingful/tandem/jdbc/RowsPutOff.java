package com.codingful.tandem.jdbc;

import com.codingful.tandem.jdbc.JdbcOutboxStore.Waiting;
import java.util.Collection;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The rows one relay worker has put off and may wake before their delay ends, by destination (LLD-jdbc §3.6). The
 * table does not know a row's destination, so this memory is what lets a recovery wake that destination's rows alone.
 *
 * <p>Losing a row from here never loses the row: it waits out its delay. So a row is forgotten once its delay has
 * passed, and at most {@code capacity} are remembered. Used by the worker's own thread only.
 */
final class RowsPutOff {

    private final int capacity;
    private final LongSupplier nanoTime;
    private final Map<String, Destination> destinations = new LinkedHashMap<>();
    private int size;

    // The database's time and this host's elapsed time, read together: the rows' due times are on the database's clock.
    private long databaseMicros;
    private long readAtNanos;

    RowsPutOff(int capacity, LongSupplier nanoTime) {
        this.capacity = capacity;
        this.nanoTime = nanoTime;
    }

    /** A stopped destination and its rows, the one due soonest first. */
    static final class Destination {
        final String name;
        private final TreeSet<Waiting> rows = new TreeSet<>(
                Comparator.comparingLong(Waiting::dueMicros).thenComparingLong(Waiting::id));
        private long askAgainAtNanos;

        private Destination(String name, long now) {
            this.name = name;
            this.askAgainAtNanos = now;
        }

        List<Waiting> dueSoonest(int limit) {
            return rows.stream().limit(limit).toList();
        }
    }

    /** Takes the database's time as it was just read, and forgets the rows due by then. */
    void databaseTimeIs(long micros) {
        databaseMicros = micros;
        readAtNanos = nanoTime.getAsLong();
        forgetDue();
    }

    /**
     * Remembers a row. When there is no room it takes the place of the row due soonest among those of the destination
     * with the most, so destinations that stay down do not push out the few rows of one that comes and goes.
     */
    void remember(String destination, Waiting row) {
        if (size == capacity) {
            forgetOneOfTheLargest();
        }
        Destination waiting = destinations.computeIfAbsent(destination,
                name -> new Destination(name, nanoTime.getAsLong()));
        if (waiting.rows.add(row)) {
            size++;
        }
    }

    private void forgetOneOfTheLargest() {
        Destination largest = null;
        for (Destination destination : destinations.values()) {
            if (largest == null || destination.rows.size() > largest.rows.size()) {
                largest = destination;
            }
        }
        largest.rows.pollFirst();
        size--;
        if (largest.rows.isEmpty()) {
            destinations.remove(largest.name);
        }
    }

    /** Forgets the rows whose delay has passed: the claim takes them without a wake. */
    void forgetDue() {
        if (size == 0) {
            return;
        }
        long now = databaseMicros + TimeUnit.NANOSECONDS.toMicros(nanoTime.getAsLong() - readAtNanos);
        Iterator<Destination> all = destinations.values().iterator();
        while (all.hasNext()) {
            Destination destination = all.next();
            while (!destination.rows.isEmpty() && destination.rows.first().dueMicros() <= now) {
                destination.rows.pollFirst();
                size--;
            }
            if (destination.rows.isEmpty()) {
                all.remove();
            }
        }
    }

    /** The destinations with rows waiting, each asked about in its turn. */
    Collection<Destination> destinations() {
        return destinations.values();
    }

    /** The names of the destinations with rows waiting; a live view. */
    Set<String> names() {
        return destinations.keySet();
    }

    /** Leaves {@code destination} alone for {@code nanos}: asking about it failed. */
    void askLater(Destination destination, long nanos) {
        destination.askAgainAtNanos = nanoTime.getAsLong() + nanos;
    }

    boolean mayAsk(Destination destination) {
        return nanoTime.getAsLong() - destination.askAgainAtNanos >= 0;
    }

    /** Forgets rows once they were woken. The destination's other rows let those of the other destinations go first. */
    void woken(Destination destination, List<Waiting> rows) {
        for (Waiting row : rows) {
            if (destination.rows.remove(row)) {
                size--;
            }
        }
        destinations.remove(destination.name);
        if (!destination.rows.isEmpty()) {
            destinations.put(destination.name, destination);
        }
    }

    int size() {
        return size;
    }
}
