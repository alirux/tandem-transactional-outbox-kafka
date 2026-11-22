package com.codingful.tandem.inbox.sample.spring;

import com.codingful.tandem.inbox.core.port.InboxMetrics;
import java.util.concurrent.atomic.AtomicLong;

/**
 * <b>[DEMO-ONLY]</b> Counts what the inbox decided, through its metrics port, for the narration. The
 * annotated method does not run on a duplicate, so nothing in the application's code could say that one
 * happened. A real application binds Micrometer instead. The story registers one instance in the billing
 * context, and it keeps counting across the restarts of that context.
 */
public final class Outcomes implements InboxMetrics {

    /**
     * A reading of the counters.
     *
     * @param applied         events whose effect ran and committed
     * @param duplicates      events skipped as already applied
     * @param orderViolations events that arrived out of order
     * @param failures        failed attempts of the annotated method, each rolled back and retried
     */
    public record Counts(long applied, long duplicates, long orderViolations, long failures) {

        /**
         * @param earlier an earlier reading
         * @return what happened since
         */
        public Counts since(Counts earlier) {
            return new Counts(applied - earlier.applied, duplicates - earlier.duplicates,
                    orderViolations - earlier.orderViolations, failures - earlier.failures);
        }
    }

    private final AtomicLong applied = new AtomicLong();
    private final AtomicLong duplicates = new AtomicLong();
    private final AtomicLong orderViolations = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public void applied(String consumer, String source) {
        applied.incrementAndGet();   // on commit
    }

    @Override
    public void duplicate(String consumer, String source) {
        duplicates.incrementAndGet();
    }

    @Override
    public void orderViolation(String consumer, String source) {
        orderViolations.incrementAndGet();
    }

    @Override
    public void handlerFailed(String consumer, String source, String exceptionClass) {
        failures.incrementAndGet();
    }

    /** @return the counters now */
    public Counts read() {
        return new Counts(applied.get(), duplicates.get(), orderViolations.get(), failures.get());
    }
}
