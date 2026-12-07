package com.codingful.tandem.core.port;

import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import java.util.Objects;

/**
 * Maps a record to its destination topic (LLD-core §2.4). The routing source field is
 * {@code aggregate_type} (not the finer CloudEvents {@code type}; LLD-kafka §5).
 *
 * <p><b>SPI:</b> the application implements this interface and Tandem calls it. A method added in a
 * minor version is always {@code default}, so an existing implementation keeps working
 * (HLD-api-stability §4.1).
 */
public interface TopicRouter {

    /**
     * @param record the row about to be published
     * @return the destination: the topic on Kafka, the routing key when a neutral encoder is lifted
     *         onto AMQP
     */
    String topicFor(OutboxRecord record);

    /**
     * The default router (Q18, LLD-kafka §5): {@code kebab-case(aggregateType) + suffix}, no
     * pluralization — e.g. {@code Order} → {@code order-topic}, {@code OrderLine} → {@code order-line-topic}.
     * The kebab transform is pure, so it lives in the dependency-free core; {@code tandem-kafka} wires
     * it as the default with the configured suffix.
     */
    static TopicRouter kebabWithSuffix(String suffix) {
        Objects.requireNonNull(suffix, "suffix");
        return record -> kebabCase(record.aggregateType()) + suffix;
    }

    /**
     * Routes a row to the destination its writer named in the {@link TandemHeaders#DESTINATION} header, as
     * written, and every other row to what {@code fallback} says (HLD-row-destination §4).
     *
     * @param fallback routes the rows without the header
     * @return the router; it throws {@link IllegalArgumentException} for a row whose header is blank, since
     *         the writer asked for a destination and named none
     * @throws NullPointerException if {@code fallback} is {@code null}
     * @since 1.1
     */
    static TopicRouter fromHeaderOr(TopicRouter fallback) {
        Objects.requireNonNull(fallback, "fallback");
        return record -> {
            String destination = record.headers().get(TandemHeaders.DESTINATION);
            if (destination == null) {
                return fallback.topicFor(record);
            }
            if (destination.isBlank()) {
                throw new IllegalArgumentException("Blank `" + TandemHeaders.DESTINATION + "` header rowId:" + record.id());
            }
            return destination;
        };
    }

    /** {@code OrderLine} → {@code order-line}; inserts a hyphen at camel-case boundaries and lower-cases. */
    static String kebabCase(String value) {
        StringBuilder out = new StringBuilder(value.length() + 4);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (Character.isUpperCase(c)) {
                boolean prevIsLower = i > 0 && !Character.isUpperCase(value.charAt(i - 1));
                boolean nextIsLower = i + 1 < value.length() && !Character.isUpperCase(value.charAt(i + 1));
                if (i > 0 && (prevIsLower || nextIsLower)) {
                    out.append('-');
                }
                out.append(Character.toLowerCase(c));
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }
}
