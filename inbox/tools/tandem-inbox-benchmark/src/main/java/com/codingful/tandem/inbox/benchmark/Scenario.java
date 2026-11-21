package com.codingful.tandem.inbox.benchmark;

/** One scenario of the catalogue (docs/LLD-benchmark.md §4). */
public interface Scenario {

    /** @return the id, {@code I1} to {@code I7} or {@code E1} to {@code E4} */
    String id();

    /**
     * Runs the scenario against the environment. An exception is a failed scenario; the run goes on.
     *
     * @param context the run
     * @return the result
     * @throws Exception when the scenario cannot run
     */
    ScenarioResult run(ScenarioContext context) throws Exception;
}
