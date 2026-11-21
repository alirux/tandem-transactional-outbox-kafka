package com.codingful.tandem.inbox.benchmark;

import java.nio.file.Path;
import java.util.Locale;

/**
 * What a scenario is given: the configuration and the environment, with the names that keep scenarios
 * apart (docs/LLD-benchmark.md §2: every scenario has its own topic, group and aggregate namespace).
 *
 * @param config      the configuration of the run
 * @param environment the containers and pools
 */
public record ScenarioContext(RunConfig config, BenchmarkEnvironment environment) {

    /**
     * @param id      the scenario id
     * @param variant the variant, or an empty text
     * @return a topic of its own, with the partitions of every topic
     */
    public String newTopic(String id, String variant) {
        String name = ("bench-" + id + (variant.isEmpty() ? "" : "-" + variant) + "-" + Long.toString(System.nanoTime(), 36))
                .toLowerCase(Locale.ROOT);
        environment.createTopic(name, RunConfig.PARTITIONS);
        return name;
    }

    /** @return the directory of the results */
    public Path out() {
        return config.out();
    }
}
