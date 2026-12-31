package com.codingful.tandem.inbox.benchmark;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import com.codingful.tandem.inbox.core.port.MarkStore;
import com.codingful.tandem.inbox.jdbc.BenchmarkStores;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.kafka.KafkaDelivery;
import com.codingful.tandem.inbox.kafka.MdcInboxSpanRecorder;
import com.codingful.tandem.inbox.micrometer.MicrometerInboxMetrics;
import com.codingful.tandem.inbox.tracing.otel.OtelInboxSpanRecorder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.util.Collection;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/**
 * The consumers under test of the drains, one per variant of {@code I1}, {@code I3}, {@code I4} and
 * {@code I5}: what handles one record of a topic, in one transaction.
 */
public final class Processors {

    /** Handles one record in its own transaction and says what the inbox decided. */
    @FunctionalInterface
    public interface Processor {
        /**
         * @param record the record
         * @return the outcome: {@code APPLIED} also for a consumer that has no inbox
         * @throws Exception when the transaction fails
         */
        Outcome process(ConsumerRecord<String, byte[]> record) throws Exception;
    }

    /** A processor that holds resources of its own, such as an OpenTelemetry SDK. */
    public interface Closeable extends Processor, AutoCloseable {
        @Override
        void close();
    }

    private Processors() {
    }

    /**
     * The effect and nothing else.
     *
     * @param billing the consumer's database
     * @return the baseline of the overhead rows
     */
    public static Processor baseline(DataSource billing) {
        JdbcTransactions transactions = new JdbcTransactions(billing);
        return record -> {
            transactions.run(connection -> Effect.apply(connection, header(record, "ce_source"), record.topic(),
                    header(record, "ce_subject"), Long.parseLong(header(record, "ce_id")), record.value()));
            return Outcome.APPLIED;
        };
    }

    /**
     * The inbox inline, as the plain Java tier is used: the mark and the effect in one transaction.
     *
     * @param billing  the consumer's database
     * @param consumer the consumer name, which keys the marks
     * @param guarded  the guarded form of the conditional write instead of the plain one
     * @param observed the metrics of Micrometer, the MDC recorder and an OpenTelemetry SDK with a no-op
     *                 exporter
     * @return the processor
     */
    public static Closeable inbox(DataSource billing, String consumer, boolean guarded, boolean observed) {
        JdbcTransactions transactions = new JdbcTransactions(billing);
        MarkStore store = guarded ? BenchmarkStores.guarded(transactions) : new JdbcMarkStore(transactions);
        MarkInbox.Builder builder = MarkInbox.builder(consumer, store, transactions);
        OpenTelemetrySdk sdk = null;
        if (observed) {
            sdk = OpenTelemetrySdk.builder().setTracerProvider(SdkTracerProvider.builder()
                    .addSpanProcessor(BatchSpanProcessor.builder(new DiscardingExporter()).build()).build()).build();
            builder.metrics(new MicrometerInboxMetrics(new SimpleMeterRegistry()))
                    .spans(InboxSpanRecorder.composite(new MdcInboxSpanRecorder(), new OtelInboxSpanRecorder(sdk)));
        }
        Inbox inbox = builder.build();
        EnvelopeReader reader = new CloudEventsReader();
        OpenTelemetrySdk toClose = sdk;
        return new Closeable() {
            @Override
            public Outcome process(ConsumerRecord<String, byte[]> record) throws Exception {
                InboxEvent event = reader.read(KafkaDelivery.of(record));
                return transactions.call(connection -> inbox.apply(event, () -> Effect.apply(connection,
                        event.source(), event.stream(), event.aggregateId(), event.id(), record.value())));
            }

            @Override
            public void close() {
                if (toClose != null) {
                    toClose.close();
                }
            }
        };
    }

    /**
     * The classic inbox of {@code I5}: a row per event in a processed messages table, then the effect for
     * an event not seen before.
     *
     * @param billing  the consumer's database
     * @param database which one it is
     * @return the processor
     */
    public static Processor processed(DataSource billing, Database database) {
        JdbcTransactions transactions = new JdbcTransactions(billing);
        String insertOnce = database == Database.MYSQL
                ? "INSERT IGNORE INTO bench_processed (source, stream, subject, event_id) VALUES (?, ?, ?, ?)"
                : "INSERT INTO bench_processed (source, stream, subject, event_id) VALUES (?, ?, ?, ?) "
                        + "ON CONFLICT DO NOTHING";
        return record -> transactions.call(connection -> {
            String source = header(record, "ce_source");
            String subject = header(record, "ce_subject");
            long id = Long.parseLong(header(record, "ce_id"));
            int inserted;
            try (PreparedStatement insert = connection.prepareStatement(insertOnce)) {
                insert.setString(1, source);
                insert.setString(2, record.topic());
                insert.setString(3, subject);
                insert.setLong(4, id);
                inserted = insert.executeUpdate();
            }
            if (inserted == 0) {
                return Outcome.DUPLICATE;
            }
            Effect.apply(connection, source, record.topic(), subject, id, record.value());
            return Outcome.APPLIED;
        });
    }

    /**
     * @param record a record
     * @param name   a header
     * @return its value, or an empty text
     */
    public static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? "" : new String(header.value(), StandardCharsets.UTF_8);
    }

    /** An exporter that drops every span: the cost of the SDK without the cost of a backend. */
    static final class DiscardingExporter implements SpanExporter {
        @Override
        public CompletableResultCode export(Collection<SpanData> spans) {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }
}
