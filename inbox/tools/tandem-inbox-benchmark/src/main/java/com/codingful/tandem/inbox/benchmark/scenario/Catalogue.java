package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.Scenario;
import java.util.List;

/** The scenarios of the harness, in the order they run (docs/LLD-benchmark.md §4). */
public final class Catalogue {

    private Catalogue() {
    }

    /** @return every scenario, {@code I1} to {@code I9} then {@code E1} to {@code E4} */
    public static List<Scenario> all() {
        return List.of(new I1Overhead(), new I2Spring(), new I3Duplicates(), new I4MarkCount(), new I5Processed(),
                new I6ShortLived(), new I7Crash(), new I8Latency(), new I9Soak(), new E1Latency(), new E2Faults(), new E3Unserialized(),
                new E4Tracing());
    }

    /** @return the ids of {@link #all()} */
    public static List<String> ids() {
        return all().stream().map(Scenario::id).toList();
    }
}
