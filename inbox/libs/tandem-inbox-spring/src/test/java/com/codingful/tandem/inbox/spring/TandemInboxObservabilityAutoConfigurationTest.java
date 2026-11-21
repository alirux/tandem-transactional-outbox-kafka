package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import com.codingful.tandem.inbox.micrometer.MicrometerInboxMetrics;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** The Spring wiring of LLD-observability §6.1 and §6.2. */
class TandemInboxObservabilityAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class,
                    TandemInboxMicrometerAutoConfiguration.class, TandemInboxObservationAutoConfiguration.class))
            .withBean(DataSource.class, StubDataSource::new);

    @Test
    void withAMeterRegistryTheMetricsAreMicrometers() {
        runner.withBean(MeterRegistry.class, SimpleMeterRegistry::new).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(InboxMetrics.class)).isInstanceOf(MicrometerInboxMetrics.class);
        });
    }

    @Test
    void withoutAMeterRegistryThereAreNoMetrics() {
        runner.run(context -> assertThat(context).doesNotHaveBean(InboxMetrics.class));
    }

    @Test
    void theApplicationsOwnMetricsAreKept() {
        InboxMetrics own = new InboxMetrics() { };
        runner.withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withBean("ownMetrics", InboxMetrics.class, () -> own)
                .run(context -> assertThat(context.getBeansOfType(InboxMetrics.class)).containsOnlyKeys("ownMetrics"));
    }

    @Test
    void withAnObservationRegistryTheRecorderIsThere() {
        runner.withBean(ObservationRegistry.class, ObservationRegistry::create).run(context ->
                assertThat(context.getBean(InboxSpanRecorder.class)).isInstanceOf(ObservationInboxSpanRecorder.class));
        runner.run(context -> assertThat(context).doesNotHaveBean(InboxSpanRecorder.class));
    }

    @Test
    void theInboxesRunEverySpanRecorderBean() {
        InMemoryTransactions transactions = new InMemoryTransactions();
        List<String> calls = new ArrayList<>();
        InboxSpanRecorder first = recorder("first", calls);
        InboxSpanRecorder second = recorder("second", calls);
        MarkInboxes inboxes = new MarkInboxes(new InMemoryMarkStore(transactions), transactions,
                new TandemInboxProperties(), InboxMetrics.NOOP, InboxSpanRecorder.composite(first, second));

        transactions.run(() -> inboxes.named("billing").apply(InboxEvent.of("s", 1, "a", "t", null), () -> { }));

        assertThat(calls).containsExactly("first APPLIED", "second APPLIED");
    }

    private static InboxSpanRecorder recorder(String name, List<String> calls) {
        return new InboxSpanRecorder() {
            @Override
            public boolean isEnabled() {
                return true;
            }

            @Override
            public Span start(String consumer, InboxEvent event) {
                return new Span() {
                    @Override
                    public void end(Outcome outcome) {
                        calls.add(name + " " + outcome);
                    }
                };
            }
        };
    }
}
