package com.codingful.tandem.rabbitmq;

import com.codingful.tandem.cloudevents.CloudEventFactory;
import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.core.OutboxRecord;
import com.rabbitmq.client.AMQP;
import io.cloudevents.CloudEvent;
import io.cloudevents.SpecVersion;
import java.time.format.DateTimeFormatter;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Tandem's default format on AMQP (LLD-rabbitmq §5): writes the CloudEvent a {@link CloudEventFactory}
 * built in <b>binary</b> mode, so attributes become {@code cloudEvents_*} headers, {@code
 * datacontenttype} becomes the AMQP {@code contentType} property, and the payload becomes the body.
 *
 * <p>This class is only the AMQP binding. What a consumer reads, meaning the attributes and their
 * sources, is decided by the factory and is the same event over any transport. The binding is written
 * by hand because the CloudEvents SDK ships one for AMQP 1.0 (Proton) and none for 0.9.1.
 */
public final class CloudEventAmqpEncoder implements RabbitMessageEncoder {

    private static final String PREFIX = CloudEventsHeaders.AMQP_BINARY_PREFIX;

    /**
     * The headers of every attribute the envelope owns: the spec's own and Tandem's extensions. A row
     * header with one of these names (matched as {@link #isReserved} says) never reaches the wire, whether or not this event carries the
     * attribute: a forwarded {@code cloudEvents_id} would replace the event's identity, and a forwarded
     * {@code cloudEvents_seq} would number an event its writer declared unsequenced.
     */
    private static final Set<String> RESERVED_HEADERS = reservedHeaders();

    private final RabbitRouter router;
    private final CloudEventFactory factory;

    /**
     * @param router maps each record to its exchange and routing key
     * @param cfg    the CloudEvents binding settings ({@code source}, default content type/schema)
     * @throws NullPointerException if either argument is {@code null}
     */
    public CloudEventAmqpEncoder(RabbitRouter router, RabbitRelayConfig cfg) {
        this.router = Objects.requireNonNull(router, "router");
        Objects.requireNonNull(cfg, "cfg");
        this.factory = new CloudEventFactory(cfg.source(), cfg.defaultContentType(), cfg.defaultDataSchema());
    }

    @Override
    public AmqpMessage encode(OutboxRecord record) {
        CloudEvent event = factory.build(record);

        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put(PREFIX + "specversion", event.getSpecVersion().toString());
        headers.put(PREFIX + "id", event.getId());
        headers.put(PREFIX + "source", event.getSource().toString());
        headers.put(PREFIX + "type", event.getType());
        if (event.getSubject() != null) {
            headers.put(PREFIX + "subject", event.getSubject());
        }
        if (event.getTime() != null) {
            headers.put(PREFIX + "time", event.getTime().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME));
        }
        if (event.getDataSchema() != null) {
            headers.put(PREFIX + "dataschema", event.getDataSchema().toString());
        }
        // Extensions (seq when the row has one, partitionkey always) carry whatever type the factory set,
        // rendered as text: an AMQP field table would otherwise encode a long and a string differently
        // for the same attribute depending on the row.
        for (String name : event.getExtensionNames()) {
            headers.put(PREFIX + name, String.valueOf(event.getExtension(name)));
        }
        // datacontenttype rides the contentType property, not a header: that is what the AMQP binding
        // specifies and where an AMQP consumer looks for it.
        factory.passthroughHeaders(record).forEach((name, value) -> {
            if (!isReserved(name)) {
                headers.put(name, value);
            }
        });

        AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
                .contentType(event.getDataContentType())
                .headers(headers)
                .build();

        byte[] body = event.getData() == null ? new byte[0] : event.getData().toBytes();
        return new AmqpMessage(router.routeFor(record), properties, body);
    }

    /**
     * The {@code cloudEvents_} prefix as written, the attribute name after it in any case: attribute names
     * are lower-case by the spec, so {@code cloudEvents_ID} can only mean the id, and a field table would keep
     * it beside the envelope's own.
     */
    private static boolean isReserved(String name) {
        return name.startsWith(PREFIX)
                && RESERVED_HEADERS.contains(PREFIX + name.substring(PREFIX.length()).toLowerCase(Locale.ROOT));
    }

    private static Set<String> reservedHeaders() {
        Set<String> attributes = new HashSet<>(SpecVersion.V1.getAllAttributes());
        attributes.add(CloudEventsHeaders.EXT_SEQ);
        attributes.add(CloudEventsHeaders.EXT_PARTITION_KEY);
        Set<String> headers = new HashSet<>();
        attributes.forEach(attribute -> headers.add(PREFIX + attribute));
        return Set.copyOf(headers);
    }
}
