package com.codingful.tandem.rabbitmq;

import com.rabbitmq.client.AMQP;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * One wire-ready AMQP message, as a {@link RabbitMessageEncoder} produced it: where it goes, its
 * properties and its body.
 *
 * <p><b>This value hands over ownership and copies nothing</b>, like
 * {@link com.codingful.tandem.core.EncodedMessage}: it lives for exactly one dispatch on the relay's
 * hot path, so an encoder must not retain or mutate what it passes here.
 *
 * <p>Two properties are <b>reserved by the adapter</b> and overwritten before publishing, so an
 * encoder need not set them and cannot keep them: {@code messageId}, which correlates an unroutable
 * return back to its outbox row, and {@code deliveryMode}, which is the persistence the no-loss
 * guarantee rests on (LLD-rabbitmq §1, §2).
 *
 * <p>AMQP carries its string properties and header table keys as short strings (at most 255 bytes in
 * UTF-8). Oversized values are refused here rather than inside {@code basicPublish}: built inside an
 * encoder, the refusal fails the row permanently without touching the publishing channel (LLD-rabbitmq
 * §4).
 *
 * @param route      the exchange and routing key
 * @param properties the AMQP properties, carrying the headers this message puts on the wire
 * @param body       the message body; not copied, see above
 */
public record AmqpMessage(AmqpRoute route, AMQP.BasicProperties properties, byte[] body) {

    /**
     * @throws NullPointerException     if any argument is {@code null}
     * @throws IllegalArgumentException if any AMQP short-string property or header key is {@code null}
     *                                  or longer than 255 bytes in UTF-8, or if a header table
     *                                  contains itself
     */
    public AmqpMessage {
        Objects.requireNonNull(route, "route");
        Objects.requireNonNull(properties, "properties");
        Objects.requireNonNull(body, "body");
        validateProperties(properties);
    }

    private static void validateProperties(AMQP.BasicProperties properties) {
        requireOptionalShortString(properties.getContentType(), "contentType");
        requireOptionalShortString(properties.getContentEncoding(), "contentEncoding");
        requireOptionalShortString(properties.getCorrelationId(), "correlationId");
        requireOptionalShortString(properties.getReplyTo(), "replyTo");
        requireOptionalShortString(properties.getExpiration(), "expiration");
        requireOptionalShortString(properties.getMessageId(), "messageId");
        requireOptionalShortString(properties.getType(), "type");
        requireOptionalShortString(properties.getUserId(), "userId");
        requireOptionalShortString(properties.getAppId(), "appId");
        requireOptionalShortString(properties.getClusterId(), "clusterId");
        Map<String, Object> headers = properties.getHeaders();
        if (headers != null && !headers.isEmpty()) {
            validateHeaderTable(headers, null);
        }
    }

    private static void requireOptionalShortString(String value, String name) {
        if (value != null) {
            AmqpRoute.requireShortString(value, name);
        }
    }

    /** {@code path} is {@code null} until a nested value is met: flat headers allocate nothing. */
    private static void validateHeaderTable(Map<?, ?> table, Set<Object> path) {
        for (Map.Entry<?, ?> entry : table.entrySet()) {
            Object rawKey = entry.getKey();
            if (!(rawKey instanceof String key)) {
                throw new IllegalArgumentException("AMQP header key must be a non-null String, got "
                        + (rawKey == null ? "null" : rawKey.getClass().getName()));
            }
            AmqpRoute.requireShortString(key, "header name");
            Object value = entry.getValue();
            if (isNested(value)) {
                if (path == null) {
                    path = Collections.newSetFromMap(new IdentityHashMap<>());
                }
                validateHeaderValue(value, path);
            }
        }
    }

    private static boolean isNested(Object value) {
        return value instanceof Map<?, ?> || value instanceof List<?> || value instanceof Object[];
    }

    /**
     * {@code path} holds the tables, lists and arrays enclosing {@code value}, so a table shared by two
     * branches passes and only one that contains itself is refused: the client would recurse into it until
     * the stack overflows, an {@link Error} no publish path catches.
     */
    private static void validateHeaderValue(Object value, Set<Object> path) {
        if (!isNested(value)) {
            return;
        }
        if (!path.add(value)) {
            throw new IllegalArgumentException("AMQP header table contains itself");
        }
        if (value instanceof Map<?, ?> nested) {
            validateHeaderTable(nested, path);
        } else {
            for (Object element : value instanceof List<?> list ? list : Arrays.asList((Object[]) value)) {
                validateHeaderValue(element, path);
            }
        }
        path.remove(value);
    }

    /** Header names only: the values are the application's business data and never reach a log (AGENTS Logging §5). */
    private Set<String> headerNames() {
        Map<String, Object> headers = properties.getHeaders();
        return headers == null ? Set.of() : headers.keySet();
    }

    @Override
    public String toString() {
        return "AmqpMessage{exchange=" + route.exchange()
                + ", routingKey=" + route.routingKey()
                + ", bodyBytes=" + body.length
                + ", headerNames=" + headerNames() + '}';
    }
}
