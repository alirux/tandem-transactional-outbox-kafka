package com.codingful.tandem.core.port;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TopicRouterTest {

    private static final TopicRouter DEFAULT_RULE = TopicRouter.kebabWithSuffix("-topic");
    private static final TopicRouter HEADER_FIRST = TopicRouter.fromHeaderOr(DEFAULT_RULE);

    private static OutboxRecord recordOfType(String aggregateType) {
        OutboxMessage message = OutboxMessage.builder()
                .aggregateId("id-1")
                .aggregateType(aggregateType)
                .seq(1)
                .payload(new byte[] {0})
                .build();
        return OutboxRecord.builder().id(1).message(message).createdAt(Instant.EPOCH).build();
    }

    @ParameterizedTest(name = "{0} is routed to {1}")
    @CsvSource({
            "Order, order-topic",
            "OrderLine, order-line-topic",
            "HTTPServer, http-server-topic",
            "order, order-topic",
            "HTTP, http-topic",
            "OrderID, order-id-topic",
            "XMLHttpRequest, xml-http-request-topic",
            "S3Bucket, s3-bucket-topic"
    })
    void GIVEN_an_aggregate_type_WHEN_routed_THEN_the_topic_is_its_hyphenated_lower_case_name_plus_the_suffix(
            String aggregateType, String expectedTopic) {
        TopicRouter router = TopicRouter.kebabWithSuffix("-topic");

        assertThat(router.topicFor(recordOfType(aggregateType))).isEqualTo(expectedTopic);
    }

    /** A name the default rule would rewrite, so using it as written shows. */
    @Test
    void GIVEN_a_row_whose_writer_named_the_destination_WHEN_routed_THEN_it_goes_there_as_written() {
        String destination = "Billing.Invoices";

        assertThat(HEADER_FIRST.topicFor(recordTo(destination))).isEqualTo(destination);
    }

    @Test
    void GIVEN_a_row_without_a_named_destination_WHEN_routed_THEN_the_fallback_decides() {
        OutboxRecord record = recordOfType("OrderLine");

        assertThat(HEADER_FIRST.topicFor(record)).isEqualTo(DEFAULT_RULE.topicFor(record));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  "})
    void GIVEN_a_row_whose_named_destination_is_blank_WHEN_routed_THEN_it_is_refused_rather_than_sent_elsewhere(
            String blank) {
        assertThatThrownBy(() -> HEADER_FIRST.topicFor(recordTo(blank)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(TandemHeaders.DESTINATION);
    }

    private static OutboxRecord recordTo(String destination) {
        OutboxMessage message = OutboxMessage.builder().aggregateId("id-1").aggregateType("Order").unsequenced()
                .payload(new byte[] {0}).header(TandemHeaders.DESTINATION, destination).build();
        return OutboxRecord.builder().id(1).message(message).createdAt(Instant.EPOCH).build();
    }
}
