package com.codingful.tandem.inbox.compatibility;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * What {@code schemaCompatTest} concludes from the scenario's failed tests and its declared breaks
 * (LLD-release §3.1).
 *
 * <p>The scenario runs its setup (the container, then phases 1 and 2) before its first test method, and each
 * step of phases 3 and 4 is one of its test methods. A failed test method is therefore a step of the
 * comparison; a failure JUnit reports against the class (a setup or teardown that threw, a class that does
 * not load) is not. A {@code schema-compatibility} declaration names the database and accepts every failed step of its
 * scenario, never a failure outside a step, and is stale when no step failed.
 */
public final class SchemaCompatOutcome {

    /** The gate kind of the declared breaks {@code schemaCompatTest} reads. */
    public static final String GATE = "schema-compatibility";

    /**
     * The items a declaration may name: the databases with a scenario, each the directory of its changelog under
     * {@code schema/}. A break of one database never accepts one of another.
     */
    static final Set<String> DATABASES = Set.of("postgres");

    /**
     * A test that failed, as Gradle reports it.
     *
     * @param className the test class
     * @param name      the test's name: a test method's carries its parameter list, {@code step()}; a failure
     *                  of the class itself gets a name of Gradle's, such as {@code initializationError}
     */
    public record FailedTest(String className, String name) implements Serializable {

        boolean step() {
            return name.endsWith(")");
        }

        @Override
        public String toString() {
            return className + " > " + name;
        }
    }

    /**
     * What a run of the scenario did.
     *
     * @param passed   how many tests passed
     * @param skipped  how many tests were skipped: a step is when the upgrade did not take place
     * @param failures every test that failed
     */
    public record Run(int passed, int skipped, List<FailedTest> failures) {
    }

    /**
     * @param accepted one line per declaration that accepted the failed steps, with its release-notes line
     * @param problems one line per failure the declarations do not accept, or per stale declaration; empty when
     *                 the gate passes
     */
    public record Verdict(List<String> accepted, List<String> problems) {
    }

    private SchemaCompatOutcome() {
    }

    /**
     * @param module       the module that runs the scenario, as declarations name it
     * @param database     the database of the scenario, the item declarations name it by
     * @param run          what the run of the scenario did
     * @param declarations the module's {@code schema-compatibility} entries of the declared breaks
     */
    public static Verdict judge(String module, String database, Run run, List<DeclaredBreaks.Entry> declarations) {
        List<FailedTest> failures = run.failures();
        List<FailedTest> steps = failures.stream().filter(FailedTest::step).toList();
        List<String> problems = new ArrayList<>();
        failures.stream().filter(failure -> !failure.step()).forEach(failure -> problems.add(failure
                + " failed outside the steps of phases 3 and 4 (the container, phase 1 or 2, or the scenario itself): "
                + "it is not a comparison, so no declaration accepts it"));
        // Steps skip because the upgrade failed, which is a failure of its own. Skipped without one, or with no step
        // run at all, the baseline was not compared.
        if (failures.isEmpty() && (run.passed() == 0 || run.skipped() > 0)) {
            problems.add("the scenario did not run every step (passed: " + run.passed() + ", skipped: " + run.skipped()
                    + ") and none failed: nothing says the baseline release works on the current changelog");
        }
        // A failure outside the steps may have kept them from running, so it leaves a declaration's staleness
        // undecided: only the failure is reported.
        boolean comparedEveryStep = problems.isEmpty();
        DeclaredBreaks.Matching matching = DeclaredBreaks.match(steps.isEmpty() ? List.of() : List.of(database),
                declarations);
        List<String> accepted = new ArrayList<>();
        if (!matching.undeclared().isEmpty()) {
            steps.forEach(step -> problems.add(step + " failed: the current changelog and the baseline release are "
                    + "not compatible"));
            problems.add("if intended, in a major version, declare it as '" + GATE + " | " + module + " | " + database
                    + " | <what operators must do before upgrading>'");
        }
        matching.accepted().values().forEach(entry -> accepted.add(entry + ", release notes: " + entry.releaseNote()
                + ", failed steps: " + steps.stream().map(FailedTest::name).collect(Collectors.joining(", "))));
        if (comparedEveryStep) {
            matching.stale().forEach(entry -> problems.add("Declared break matches no failed step, remove it: "
                    + entry));
        }
        return new Verdict(accepted, problems);
    }
}
