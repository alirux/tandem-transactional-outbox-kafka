package com.codingful.tandem.inbox.benchmark;

import com.codingful.tandem.inbox.benchmark.scenario.Catalogue;
import java.util.ArrayList;
import java.util.List;

/**
 * The entry point of the benchmark (docs/LLD-benchmark.md §3):
 * {@code [--smoke] [--duration=s] [--warmup=s] [--rate=events/s] [--aggregates=n] [--connections=n]
 * [--out=dir] [--probe] [--reverse] [--database=postgres|mysql] [IDS]}. Prints the configuration, the state of the host (also written
 * to {@code host-state.txt}, again at the end) and the settings of the database, then for each scenario {@code --- Running <id> ---} and one
 * {@code PASS} or {@code FAIL} line. A scenario that throws is a {@code FAIL} and the run goes on. The exit
 * code is 1 when any failed.
 */
public final class LoadTestRunner {

    private LoadTestRunner() {
    }

    /**
     * @param args the command line
     * @throws Exception when the environment cannot start
     */
    public static void main(String[] args) throws Exception {
        RunConfig config;
        try {
            config = RunConfig.parse(args, Catalogue.ids());
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.err.println("usage: [--smoke] [--duration=s] [--warmup=s] [--rate=events/s] [--aggregates=n] "
                    + "[--connections=n] [--out=dir] [--probe] [--reverse] [--database=postgres|mysql] [IDS]  (ids: " + String.join(",", Catalogue.ids()) + ")");
            System.exit(2);
            return;
        }
        List<ScenarioResult> results = run(config);
        System.exit(results.stream().allMatch(ScenarioResult::passed) ? 0 : 1);
    }

    /**
     * Runs the selected scenarios against a fresh environment.
     *
     * @param config the configuration
     * @return the result of each scenario that ran
     * @throws Exception when the environment cannot start
     */
    public static List<ScenarioResult> run(RunConfig config) throws Exception {
        System.out.println(config.describe());
        System.out.println(HostState.record(config.out(), "start"));
        ResultsWriter writer = new ResultsWriter(config.out());
        List<ScenarioResult> results = new ArrayList<>();
        try (BenchmarkEnvironment environment = BenchmarkEnvironment.start(config.database(), config.connections())) {
            System.out.println(environment.settings());
            ScenarioContext context = new ScenarioContext(config, environment);
            environment.timeline().start(environment, config.out());
            for (Scenario scenario : Catalogue.all()) {
                if (config.ids().contains(scenario.id())) {
                    results.add(runOne(scenario, context, writer));
                }
            }
        }
        System.out.println(HostState.record(config.out(), "end"));
        System.out.println("results: " + writer.file());
        return results;
    }

    /**
     * Runs one scenario; an exception is a failure, not the end of the run.
     *
     * @param scenario the scenario
     * @param context  the run
     * @param writer   where the rows go
     * @return its result
     */
    public static ScenarioResult runOne(Scenario scenario, ScenarioContext context, ResultsWriter writer) {
        System.out.println("--- Running " + scenario.id() + " ---");
        context.environment().timeline().scenario(scenario.id());
        ScenarioResult result;
        try {
            result = scenario.run(context);
        } catch (Exception | AssertionError e) {
            e.printStackTrace(System.err);
            result = new ScenarioResult(scenario.id(), false, "exception: " + e, List.of());
        }
        context.environment().timeline().scenario("-");
        writer.append(scenario.id(), result.rows());
        System.out.println((result.passed() ? "PASS " : "FAIL ") + scenario.id() + ": " + result.summary());
        return result;
    }
}
