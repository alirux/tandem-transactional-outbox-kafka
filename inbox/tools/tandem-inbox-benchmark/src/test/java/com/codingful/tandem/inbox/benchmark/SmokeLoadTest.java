package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.benchmark.scenario.Catalogue;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The smoke run of every scenario (docs/LLD-benchmark.md §6): one environment for the class, one test per
 * scenario, at the {@code --smoke} sizes. It asserts {@code passed}, never a number, so the harness cannot
 * rot: a change to a library that breaks a scenario fails the build.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class SmokeLoadTest {

    /** On PostgreSQL, with Tandem's outbox. */
    @Tag("integration")
    static class PostgresSmokeLoadTest extends SmokeLoadTest {
        PostgresSmokeLoadTest() {
            super(Database.POSTGRES);
        }
    }

    /** On MySQL, the inbox alone. */
    @Tag("integration")
    @Tag("mysql")
    static class MySqlSmokeLoadTest extends SmokeLoadTest {
        MySqlSmokeLoadTest() {
            super(Database.MYSQL);
        }
    }

    private final RunConfig config;

    private BenchmarkEnvironment environment;
    private ScenarioContext context;
    private ResultsWriter writer;

    SmokeLoadTest(Database database) {
        this.config = RunConfig.parse(new String[] {"--smoke", "--database=" + database.label(),
                "--out=" + Path.of("build", "benchmark", "smoke-" + database.label())}, Catalogue.ids());
    }

    @BeforeAll
    void startEnvironment() throws Exception {
        environment = BenchmarkEnvironment.start(config.database(), config.connections());
        context = new ScenarioContext(config, environment);
        writer = new ResultsWriter(config.out());
    }

    @AfterAll
    void stopEnvironment() {
        if (environment != null) {
            environment.close();
        }
    }

    Stream<String> ids() {
        return config.ids().stream();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("ids")
    void GIVEN_the_smoke_sizes_WHEN_a_scenario_runs_THEN_it_passes(String id) throws Exception {
        var scenario = Catalogue.all().stream().filter(candidate -> candidate.id().equals(id)).findFirst().orElseThrow();

        ScenarioResult result = LoadTestRunner.runOne(scenario, context, writer);

        assertThat(result.passed()).as(result.summary()).isTrue();
        assertThat(result.rows()).as("the rows of " + id).isNotEmpty();
    }
}
