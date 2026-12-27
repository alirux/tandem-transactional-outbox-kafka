package com.codingful.tandem.jdbc;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.test.reference.VectorFile;
import com.codingful.tandem.test.reference.VectorMessage;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Renders {@code schema/write-side/not-unicode.json} (LLD-write-side-vectors §4.4). The byte sequences are
 * written by hand, since no Java string can hold them; the UTF-16 ones are strings, and go through the writer.
 */
class NotUnicodeVectorsTest {

    private static final String PAYLOAD = "payload";
    private static final List<String> TEXT_FIELDS =
            List.of("aggregate_id", "aggregate_type", "type", "content_type", "header_name", "header_value");

    /** Bytes that are not UTF-8, one sequence for each way of being ill-formed. */
    private record IllFormed(String name, String bytes) {
    }

    private static final List<IllFormed> ILL_FORMED = List.of(
            new IllFormed("lone-continuation-byte", "80"),
            new IllFormed("truncated-sequence", "e282"),
            new IllFormed("overlong-encoding", "c0af"),
            new IllFormed("overlong-encoding-of-three-bytes", "e080af"),
            new IllFormed("overlong-encoding-of-four-bytes", "f08080af"),
            new IllFormed("byte-never-used", "ff"),
            new IllFormed("encoded-surrogate", "eda080"),
            new IllFormed("encoded-surrogate-pair", "eda0bdedb880"),
            new IllFormed("above-u-10ffff", "f4908080"));

    /**
     * Code units that belong to no character: a pair cut on either side, one in the wrong order, and a unit left
     * over beside a whole pair. A text cut short ends on the first.
     */
    private static final Map<String, String> UNPAIRED = new TreeMap<>(Map.of(
            "unpaired-high-surrogate", "\uD83D7",
            "unpaired-high-surrogate-at-the-end", "\uD83D",
            "unpaired-low-surrogate", "\uDE007",
            "surrogates-in-reverse-order", "\uDE00\uD83D7",
            "high-surrogate-before-a-pair", "\uD83D\uD83D\uDE00",
            "low-surrogate-after-a-pair", "\uD83D\uDE00\uDE00"));

    /**
     * The first and the last unit of the high range and of the low one, in one field: they try the limits of the
     * check itself, and {@link #UNPAIRED} already tries that every field goes through it.
     */
    private static final Map<String, String> UNPAIRED_BOUNDS = new TreeMap<>(Map.of(
            "unpaired-first-high-surrogate", "\uD8007",
            "unpaired-last-high-surrogate", "\uDBFF7",
            "unpaired-first-low-surrogate", "\uDC007",
            "unpaired-last-low-surrogate", "\uDFFF7"));

    /** No database behind it: opening a connection fails with another exception than a refused message. */
    private final JdbcOutboxRepository repository =
            new JdbcOutboxRepository(new SimpleDataSource("jdbc:none", "", ""), 256);

    @Test
    void GIVEN_values_that_are_not_unicode_text_WHEN_they_reach_the_writer_THEN_none_is_read_as_text_and_the_payloads_are_refused_before_the_database() {
        VectorFile file = VectorFile.of("not-unicode.json", NotUnicodeVectorsTest.class, "test")
                .shared("base_message", VectorMessage.order().type("OrderPlaced").header("x-tenant", "acme").json());
        for (IllFormed illFormed : ILL_FORMED) {
            // Among valid characters, so that a check of the first bytes alone does not pass.
            for (String field : TEXT_FIELDS) {
                add(file, illFormed, field, within("order-", illFormed, ""));
            }
            // JSON in shape: a writer that replaced what it cannot read would store it.
            byte[] payload = within("{\"note\":\"", illFormed, "\"}");
            add(file, illFormed, PAYLOAD, payload);
            assertThatThrownBy(() -> repository.insert(OutboxMessage.builder()
                            .aggregateId("order-7").aggregateType("Order").unsequenced().payload(payload).build()))
                    .as(illFormed.name())
                    .isInstanceOf(IllegalArgumentException.class);
        }

        for (Map.Entry<String, String> bound : UNPAIRED_BOUNDS.entrySet()) {
            add(file, bound, "aggregate_id");
        }
        for (Map.Entry<String, String> unpaired : UNPAIRED.entrySet()) {
            for (String field : TEXT_FIELDS) {
                add(file, unpaired, field);
            }
        }

        file.assertMatches();
    }

    private void add(VectorFile file, Map.Entry<String, String> unpaired, String field) {
        String value = "order-" + unpaired.getValue();
        String name = unpaired.getKey() + "-in-" + field.replace('_', '-');
        assertThatThrownBy(() -> repository.insert(with(field, value).build()))
                .as(name)
                .isInstanceOf(IllegalArgumentException.class);
        file.add(name, object("field", field, "utf16", utf16(value)));
    }

    private static VectorMessage with(String field, String value) {
        VectorMessage message = VectorMessage.order();
        return switch (field) {
            case "aggregate_id" -> message.aggregateId(value);
            case "aggregate_type" -> message.aggregateType(value);
            case "type" -> message.type(value);
            case "content_type" -> message.contentType(value);
            case "header_name" -> message.header(value, "acme");
            case "header_value" -> message.header("x-tenant", value);
            default -> throw new IllegalArgumentException(field);
        };
    }

    private static String utf16(String value) {
        return value.chars().mapToObj(unit -> String.format("%04x", unit)).collect(Collectors.joining());
    }

    private static void add(VectorFile file, IllFormed illFormed, String field, byte[] value) {
        String name = illFormed.name() + "-in-" + field.replace('_', '-');
        assertThatThrownBy(() -> StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)))
                .as(name)
                .isInstanceOf(CharacterCodingException.class);
        file.add(name, object("field", field, "bytes", HexFormat.of().formatHex(value)));
    }

    private static byte[] within(String before, IllFormed illFormed, String after) {
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        value.writeBytes(before.getBytes(StandardCharsets.UTF_8));
        value.writeBytes(HexFormat.of().parseHex(illFormed.bytes()));
        value.writeBytes(after.getBytes(StandardCharsets.UTF_8));
        return value.toByteArray();
    }
}
