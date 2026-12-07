package com.codingful.tandem.spring.relay;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.TopicRouter;
import java.time.Instant;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Whether the relay honours the destination a row names, and what it says when it does not (HLD-row-destination §4). */
class TopicFromHeaderTest {

    private static final String DESTINATION = "invoices";
    private static final OutboxRecord NAMED = row(1, DESTINATION);
    private static final OutboxRecord ALSO_NAMED = row(2, DESTINATION);
    private static final OutboxRecord UNNAMED = row(3, null);
    /** The default rule applied to the aggregate type of every row here. */
    private static final String DEFAULT_TOPIC = "order-line-topic";

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TandemKafkaAutoConfiguration.class))
            .withBean(DataSource.class, NoopDataSource::new)
            .withPropertyValues("tandem.kafka.source=/tandem/test",
                    "tandem.kafka.producer[bootstrap.servers]=localhost:9092");

    private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
    private final Logger logger = (Logger) LoggerFactory.getLogger(IgnoredDestinationRouter.class);

    @BeforeEach
    void captureLogs() {
        logs.start();
        logger.addAppender(logs);
    }

    @AfterEach
    void releaseLogs() {
        logger.detachAppender(logs);
    }

    @Test
    void GIVEN_a_relay_told_to_honour_destinations_WHEN_rows_are_routed_THEN_only_the_ones_naming_one_leave_the_default_rule() {
        runner.withPropertyValues("tandem.kafka.topic-from-header=true").run(context -> {
            TopicRouter router = context.getBean(TopicRouter.class);

            assertThat(router.topicFor(NAMED)).isEqualTo(DESTINATION);
            assertThat(router.topicFor(UNNAMED)).isEqualTo(DEFAULT_TOPIC);
            assertThat(logs.list).isEmpty();
        });
    }

    @Test
    void GIVEN_a_relay_left_at_its_defaults_WHEN_rows_name_a_destination_THEN_the_default_rule_applies_and_one_warning_names_the_setting() {
        runner.run(context -> {
            TopicRouter router = context.getBean(TopicRouter.class);

            assertThat(router.topicFor(NAMED)).isEqualTo(DEFAULT_TOPIC);
            assertThat(router.topicFor(ALSO_NAMED)).isEqualTo(DEFAULT_TOPIC);
            assertThat(logs.list).singleElement().satisfies(event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage())
                        .contains("tandem.kafka.topic-from-header=true", "rowId:" + NAMED.id());
            });
        });
    }

    @Test
    void GIVEN_a_relay_left_at_its_defaults_WHEN_no_row_names_a_destination_THEN_nothing_is_logged() {
        runner.run(context -> {
            assertThat(context.getBean(TopicRouter.class).topicFor(UNNAMED)).isEqualTo(DEFAULT_TOPIC);
            assertThat(logs.list).isEmpty();
        });
    }

    @Test
    void GIVEN_an_application_router_WHEN_destinations_are_honoured_THEN_the_application_still_decides_alone() {
        TopicRouter custom = record -> "fixed-topic";

        runner.withPropertyValues("tandem.kafka.topic-from-header=true")
                .withBean(TopicRouter.class, () -> custom)
                .run(context -> assertThat(context.getBean(TopicRouter.class)).isSameAs(custom));
    }

    private static OutboxRecord row(long id, String destination) {
        OutboxMessage.Builder message = OutboxMessage.builder().aggregateId("order-1").aggregateType("OrderLine")
                .unsequenced().payload(new byte[] {0});
        if (destination != null) {
            message.header(TandemHeaders.DESTINATION, destination);
        }
        return OutboxRecord.builder().id(id).message(message.build()).createdAt(Instant.EPOCH).build();
    }
}
