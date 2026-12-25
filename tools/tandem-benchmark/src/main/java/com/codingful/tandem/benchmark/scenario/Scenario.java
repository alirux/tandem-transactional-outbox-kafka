package com.codingful.tandem.benchmark.scenario;

/** Common contract every load-test scenario implements (HLD-load-testing.md §4, LLD-benchmark §8). */
public interface Scenario {

    /** Short id matching the HLD scenario table, e.g. {@code "S1"}. */
    String id();

    /**
     * Whether it runs on the cluster of three brokers instead of the shared environment (LLD-benchmark §8.6).
     * The runner then gives it an environment of its own.
     */
    default boolean needsCluster() {
        return false;
    }

    ScenarioResult run(ScenarioContext context) throws Exception;
}
