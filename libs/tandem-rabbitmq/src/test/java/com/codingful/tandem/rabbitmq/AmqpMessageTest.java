package com.codingful.tandem.rabbitmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.rabbitmq.client.AMQP;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AmqpMessageTest {

    private static final AmqpRoute ROUTE = new AmqpRoute("tandem-events", "order-topic");
    private static final String SECRET_PAYLOAD = "{\"iban\":\"IT60X0542811101000000123456\"}";
    private static final String SECRET_HEADER_VALUE = "Bearer super-secret-token";
    private static final String HEADER_NAME = "authorization";

    @Test
    void GIVEN_a_message_carrying_business_data_WHEN_it_is_rendered_for_a_log_THEN_only_its_shape_is_printed() {
        AmqpMessage message = new AmqpMessage(ROUTE,
                new AMQP.BasicProperties.Builder().headers(Map.of(HEADER_NAME, SECRET_HEADER_VALUE)).build(),
                SECRET_PAYLOAD.getBytes(StandardCharsets.UTF_8));

        assertThat(message.toString())
                .doesNotContain(SECRET_PAYLOAD)
                .doesNotContain(SECRET_HEADER_VALUE)
                .contains(HEADER_NAME)
                .contains(ROUTE.routingKey())
                .contains("bodyBytes=" + SECRET_PAYLOAD.getBytes(StandardCharsets.UTF_8).length);
    }

    @Test
    void GIVEN_a_message_with_no_headers_at_all_WHEN_it_is_rendered_for_a_log_THEN_it_still_renders() {
        AmqpMessage message = new AmqpMessage(new AmqpRoute("", "order-topic"),
                new AMQP.BasicProperties.Builder().build(), new byte[0]);

        assertThat(message.toString()).contains("headerNames=[]");
    }

    @Test
    void GIVEN_a_header_name_of_exactly_255_bytes_WHEN_the_message_is_built_THEN_it_is_accepted() {
        String key = "h".repeat(255);
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder().headers(Map.of(key, "ok")).build();

        assertThat(new AmqpMessage(ROUTE, props, new byte[0]).properties().getHeaders()).containsKey(key);
    }

    @Test
    void GIVEN_a_header_name_longer_than_AMQP_allows_WHEN_the_message_is_built_THEN_it_is_refused() {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(Map.of("h".repeat(256), "value")).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("header name");
    }

    @Test
    void GIVEN_a_header_name_short_in_characters_but_long_in_UTF_8_bytes_WHEN_the_message_is_built_THEN_it_is_refused() {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(Map.of("é".repeat(128), "value")).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void GIVEN_a_null_header_name_WHEN_the_message_is_built_THEN_it_is_refused() {
        Map<String, Object> headers = new HashMap<>();
        headers.put(null, "value");
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder().headers(headers).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void GIVEN_a_nested_header_table_with_an_oversized_key_WHEN_the_message_is_built_THEN_it_is_refused() {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(Map.of("outer", List.of(Map.of("k".repeat(256), "v")))).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("header name");
    }

    @Test
    void GIVEN_a_content_type_longer_than_AMQP_allows_WHEN_the_message_is_built_THEN_it_is_refused() {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .contentType("a".repeat(256)).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("contentType");
    }

    @Test
    void GIVEN_a_header_table_nested_directly_with_an_oversized_key_WHEN_the_message_is_built_THEN_it_is_refused() {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(Map.of("outer", Map.of("k".repeat(256), "v"))).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("header name");
    }

    @Test
    void GIVEN_an_array_of_header_tables_with_an_oversized_key_WHEN_the_message_is_built_THEN_it_is_refused() {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(Map.of("outer", new Object[] {"scalar", Map.of("k".repeat(256), "v")})).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("header name");
    }

    @Test
    void GIVEN_nested_tables_and_lists_within_AMQP_bounds_WHEN_the_message_is_built_THEN_it_is_accepted() {
        Map<String, Object> headers = Map.of(
                "list", List.of("scalar", List.of(Map.of("inner", 1))),
                "array", new Object[] {new Object[] {"scalar", null}, List.of()},
                "table", Map.of("k".repeat(255), Map.of("leaf", true)));
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder().headers(headers).build();

        assertThat(new AmqpMessage(ROUTE, props, new byte[0]).properties().getHeaders()).isEqualTo(headers);
    }

    @Test
    void GIVEN_a_header_table_with_a_non_text_key_WHEN_the_message_is_built_THEN_it_is_refused() {
        Map<Object, Object> nested = new HashMap<>();
        nested.put(42, "value");
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(Map.of("outer", nested)).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(Integer.class.getName());
    }

    @Test
    void GIVEN_a_header_table_that_contains_itself_WHEN_the_message_is_built_THEN_it_is_refused() {
        Map<String, Object> cyclic = new HashMap<>();
        cyclic.put("self", cyclic);
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .headers(Map.of("outer", List.of(cyclic))).build();

        assertThatThrownBy(() -> new AmqpMessage(ROUTE, props, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("contains itself");
    }

    @Test
    void GIVEN_the_same_table_referenced_twice_WHEN_the_message_is_built_THEN_it_is_accepted() {
        Map<String, Object> shared = Map.of("leaf", "v");
        Map<String, Object> headers = Map.of("first", shared, "second", List.of(shared, shared));
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder().headers(headers).build();

        assertThat(new AmqpMessage(ROUTE, props, new byte[0]).properties().getHeaders()).isEqualTo(headers);
    }
}
