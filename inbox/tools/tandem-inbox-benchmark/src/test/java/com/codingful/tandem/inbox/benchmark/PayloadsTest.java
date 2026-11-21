package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class PayloadsTest {

    @Test
    void GIVEN_a_payload_WHEN_built_THEN_it_is_128_bytes_and_parses_back() {
        byte[] payload = Payloads.json("c17", 5, 123_456_789L);

        assertThat(payload).hasSize(Payloads.SIZE);
        assertThat(Payloads.parse(payload)).isEqualTo(new Payloads.Parsed("c17", 5, 123_456_789L));
    }

    @Test
    void GIVEN_a_negative_intended_time_WHEN_parsed_THEN_the_sign_is_kept() {
        assertThat(Payloads.parse(Payloads.json("c1", 9, -42L)).t0()).isEqualTo(-42L);
    }

    @Test
    void GIVEN_aggregates_WHEN_the_customer_is_chosen_THEN_it_is_stable_and_within_the_seeded_range() {
        String customer = Payloads.customerOf("order-1");

        assertThat(Payloads.customerOf("order-1")).isEqualTo(customer);
        assertThat(Integer.parseInt(customer.substring(1))).isBetween(0, Payloads.CUSTOMERS - 1);
    }

    @Test
    void GIVEN_something_that_is_not_a_payload_WHEN_parsed_THEN_it_is_refused() {
        assertThatThrownBy(() -> Payloads.parse("{}".getBytes())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void GIVEN_a_payload_re_serialized_with_spaces_and_another_key_order_WHEN_parsed_THEN_the_fields_are_found() {
        byte[] payload = "{\"t0\": 42, \"pad\": \"xx\", \"amount\": 9, \"customer\": \"c146\"}".getBytes();

        assertThat(Payloads.parse(payload)).isEqualTo(new Payloads.Parsed("c146", 9, 42));
    }
}
