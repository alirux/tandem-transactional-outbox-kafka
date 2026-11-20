package com.codingful.tandem.inbox.sample.spring;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Runs the five steps of the example end to end on real PostgreSQL and Kafka, and checks the balances. */
@Tag("integration")
class StoryIT {

    @Test
    void GIVEN_the_five_steps_WHEN_the_story_runs_THEN_every_event_is_applied_once_and_the_contrast_doubles() throws Exception {
        ByteArrayOutputStream narration = new ByteArrayOutputStream();
        Story.Result result;
        try (Infrastructure infrastructure = new Infrastructure().start();
             PrintStream out = new PrintStream(narration, true, StandardCharsets.UTF_8)) {
            result = Story.run(infrastructure, out);
        }

        assertThat(result.problems()).isEmpty();
        assertThat(result.balances()).isEqualTo(Map.of("alice", 70L, "bob", 75L));
        assertThat(result.applied().applied()).isEqualTo(8);
        assertThat(result.applied().duplicates()).isZero();
        assertThat(result.rewound()).isPositive();
        assertThat(result.afterStop().duplicates()).isEqualTo(result.rewound());
        assertThat(result.afterStop().applied()).isZero();
        assertThat(result.reread().duplicates()).isEqualTo(8);
        assertThat(result.reread().applied()).isZero();
        assertThat(result.contrast()).isEqualTo(Map.of("alice", 140L, "bob", 150L));
        assertThat(narration.toString(StandardCharsets.UTF_8)).contains("OK: every event was applied once");
    }
}
