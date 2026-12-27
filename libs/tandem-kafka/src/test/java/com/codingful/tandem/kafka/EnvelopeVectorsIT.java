package com.codingful.tandem.kafka;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.TopicRouter;
import com.codingful.tandem.jdbc.JdbcOutboxRepository;
import com.codingful.tandem.jdbc.JdbcOutboxStore;
import com.codingful.tandem.test.TandemTestContainer;
import com.codingful.tandem.test.reference.VectorFile;
import com.codingful.tandem.test.reference.VectorMessage;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Renders {@code schema/write-side/envelope.json} (LLD-write-side-vectors §4.8): each message written to
 * PostgreSQL, claimed as the relay claims it, and encoded as the relay publishes it. It stops at the encoded
 * record, since the broker adds nothing to one.
 */
@Tag("integration")
class EnvelopeVectorsIT {

    private static final int BUCKETS = 256;
    private static final Set<Integer> EVERY_BUCKET = IntStream.range(0, BUCKETS).boxed().collect(Collectors.toSet());

    private static final String SOURCE = "/tandem/vectors";
    private static final String TOPIC_SUFFIX = "-topic";
    private static final KafkaRelayConfig CONFIG = KafkaRelayConfig.of(SOURCE);
    private static final KafkaMessageEncoder ENCODER =
            KafkaMessageEncoder.cloudEvents(TopicRouter.kebabWithSuffix(TOPIC_SUFFIX), CONFIG);

    /** They change on every publication. */
    private static final Set<String> VOLATILE_HEADERS = Set.of("ce_id", "ce_time");

    private static final String CALLER_EVENT_ID = "evt-1";

    private static final PostgreSQLContainer<?> POSTGRES = TandemTestContainer.newPostgresContainer();

    private final VectorFile file = VectorFile.of("envelope.json", EnvelopeVectorsIT.class, "integrationTest")
            .shared("relay", object(
                    "source", CONFIG.source().toString(),
                    "default_content_type", CONFIG.defaultContentType(),
                    "default_data_schema", CONFIG.defaultDataSchema(),
                    "topic_router", "kebab-with-suffix",
                    "topic_suffix", TOPIC_SUFFIX));

    @BeforeAll
    static void startPostgresWithTheBaselineSchema() throws IOException {
        POSTGRES.start();
        try (InputStream schema =
                     TandemTestContainer.class.getResourceAsStream("/tandem/schema/postgres/tandem-baseline.sql")) {
            execute(new String(schema.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @AfterAll
    static void stopPostgres() {
        POSTGRES.stop();
    }

    @Test
    void GIVEN_valid_messages_WHEN_they_are_written_and_the_relay_publishes_them_THEN_the_events_match_the_vectors() {
        add("minimal", VectorMessage.order());
        add("complete", VectorMessage.order().type("OrderPlaced").seq(3).contentType("application/vnd.acme.order+json")
                .header(TandemHeaders.DATA_SCHEMA, "https://schemas.example.com/order/1")
                .header(TandemHeaders.CORRELATION_ID, "req-81f2")
                .header(TandemHeaders.TRACEPARENT, "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
                .header(TandemHeaders.TRACESTATE, "vendor=value")
                .header("x-tenant", "acme"));
        add("sequenced-from-zero", VectorMessage.order().seq(0));
        add("type-blank", VectorMessage.order().type(" "));
        add("aggregate-type-of-two-words", VectorMessage.order().aggregateType("OrderLine"));
        add("aggregate-id-not-ascii", VectorMessage.order().aggregateId("注文-😀"));
        add("content-type-from-header", VectorMessage.order().header(TandemHeaders.CONTENT_TYPE, "text/plain"));
        add("content-type-overrides-header", VectorMessage.order().contentType("application/vnd.acme.order+json")
                .header(TandemHeaders.CONTENT_TYPE, "text/plain"));
        add("content-type-empty", VectorMessage.order().contentType(""));
        add("dataschema-empty", VectorMessage.order().header(TandemHeaders.DATA_SCHEMA, ""));
        add("correlation-id-longer-than-its-column",
                VectorMessage.order().header(TandemHeaders.CORRELATION_ID, "c".repeat(254) + "😀-tail"));
        add("header-name-empty", VectorMessage.order().header("", "acme"));
        add("header-value-empty", VectorMessage.order().header("x-tenant", ""));
        add("header-value-not-ascii", VectorMessage.order().header("x-tenant", "città 注文 😀"));
        add("header-named-like-the-event-id", VectorMessage.order().header("ce_id", CALLER_EVENT_ID));
        add("header-named-like-the-event-seq-in-another-case", VectorMessage.order().header("ce_Seq", "7"));
        add("header-with-the-event-prefix-only", VectorMessage.order().header("ce_tenant", "acme"));
        add("payload-normalized", VectorMessage.order()
                .payload("{ \"total\":1.50, \"id\":\"città 注文 😀\", \"lines\":[1,true,null] }"));

        file.assertMatches();
    }

    private void add(String name, VectorMessage message) {
        execute("TRUNCATE tandem_outbox");
        new JdbcOutboxRepository(dataSource(), BUCKETS).insert(message.build());
        List<OutboxRecord> claimed = new JdbcOutboxStore(dataSource(), 10)
                .claimBatch(EVERY_BUCKET, "vectors", Duration.ofMinutes(1), 10);
        assertThat(claimed).as(name).hasSize(1);

        ProducerRecord<String, byte[]> published = ENCODER.encode(claimed.get(0));
        file.add(name, object("message", message.json(), "published", object(
                "topic", published.topic(),
                "key", published.key(),
                "headers", headers(published),
                "body", new String(published.value(), StandardCharsets.UTF_8))));
    }

    /**
     * Sorted by name, since the binary mode gives their order no meaning. The file leaves the volatile ones out,
     * so what it cannot show is checked here: each is published once, and the id is never the caller's.
     */
    private static Map<String, String> headers(ProducerRecord<String, byte[]> published) {
        Map<String, String> headers = new TreeMap<>();
        for (Header header : published.headers()) {
            assertThat(headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8)))
                    .as("a header published twice: %s", header.key()).isNull();
        }
        assertThat(headers).containsKeys(VOLATILE_HEADERS.toArray(String[]::new))
                .doesNotContainEntry("ce_id", CALLER_EVENT_ID);
        headers.keySet().removeAll(VOLATILE_HEADERS);
        return headers;
    }

    private static void execute(String sql) {
        try (Connection connection = connection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            throw new IllegalStateException("test SQL failed", e);
        }
    }

    private static DataSource dataSource() {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getConnection")) {
                        return connection();
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static Connection connection() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }
}
