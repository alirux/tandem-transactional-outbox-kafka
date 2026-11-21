package com.codingful.tandem.inbox.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.Test;

/**
 * The meters of {@link MicrometerInboxMetrics} are a frozen contract (docs/LLD-release.md §3):
 * {@code src/test/resources/reference/meters.txt} holds one line per meter, {@code name type unit tag-keys},
 * and the test builds the same lines from the code after one of each signal. A changed or removed line is a
 * break; an added one is a minor change.
 *
 * <p>To rewrite the file after a deliberate change, run
 * {@code ./gradlew :tandem-inbox-micrometer:test -Ptandem.inbox.updateReference=true}, then review the diff.
 */
class MeterReferenceTest {

    private static final Path REFERENCE = Path.of("src/test/resources/reference/meters.txt");
    private static final String HEADER = """
            # Meters of tandem-inbox-micrometer (a frozen contract): name type unit tag-keys
            # Rewritten by -Ptandem.inbox.updateReference=true; a changed or removed line is a break.
            """;

    @Test
    void theMetersAreTheOnesTheReferenceFileHolds() throws IOException {
        String actual = HEADER + String.join("\n", meterLines()) + "\n";

        if (Boolean.getBoolean("tandem.inbox.updateReference")) {
            Files.writeString(REFERENCE, actual, StandardCharsets.UTF_8);
            return;
        }
        assertThat(Files.readString(REFERENCE, StandardCharsets.UTF_8))
                .as("meters.txt is out of date: rerun with -Ptandem.inbox.updateReference=true and review the diff")
                .isEqualTo(actual);
    }

    private static List<String> meterLines() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerInboxMetrics metrics = new MicrometerInboxMetrics(registry);
        metrics.applied("billing", "orders");
        metrics.duplicate("billing", "orders");
        metrics.orderViolation("billing", "orders");
        metrics.handlerFailed("billing", "orders", "java.lang.IllegalStateException");
        metrics.unrecordedSkip("billing", "orders");
        metrics.skipped("billing", "orders");
        metrics.stuck("billing", "orders", 0, Instant.EPOCH);
        metrics.handleLatency("billing", "orders", Duration.ofMillis(5));
        metrics.endToEndLatency("billing", "orders", Duration.ofSeconds(1));
        return registry.getMeters().stream()
                .sorted(Comparator.comparing((Meter meter) -> meter.getId().getName()))
                .map(MeterReferenceTest::line)
                .toList();
    }

    private static String line(Meter meter) {
        Meter.Id id = meter.getId();
        String unit = meter instanceof Timer timer ? timer.baseTimeUnit().name().toLowerCase(java.util.Locale.ROOT)
                : id.getBaseUnit() == null ? "-" : id.getBaseUnit();
        String tagKeys = StreamSupport.stream(id.getTags().spliterator(), false)
                .map(tag -> tag.getKey())
                .sorted()
                .collect(Collectors.joining(","));
        return id.getName() + " " + id.getType().name().toLowerCase(java.util.Locale.ROOT) + " " + unit + " "
                + tagKeys;
    }
}
