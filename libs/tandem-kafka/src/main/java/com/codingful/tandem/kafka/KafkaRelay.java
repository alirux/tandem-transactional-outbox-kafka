package com.codingful.tandem.kafka;

import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.StoppedDestination;
import com.codingful.tandem.core.port.TandemSpanRecorder;
import com.codingful.tandem.core.port.TopicRouter;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The publish adapter (LLD-kafka §2): implements {@link OutboxDispatcher} by handing an
 * {@link OutboxRecord} to a {@link KafkaMessageEncoder} ({@link KafkaMessageEncoder#cloudEvents}
 * unless the caller supplies another) and sending the result <b>asynchronously</b> on one Kafka
 * producer. The returned future completes on the broker ack ({@code acks=all}), or completes
 * <b>exceptionally</b> with an {@code OutboxDispatchException} carrying the verdict (§4): retriable,
 * permanent, or permanent because of the message itself. It does not wait for the ack, so the relay
 * overlaps many records of distinct aggregates on a single producer.
 */
public final class KafkaRelay implements OutboxDispatcher, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaRelay.class);

    private final Producer<String, byte[]> producer;
    private final KafkaMessageEncoder encoder;
    private final ErrorClassifier classifier;
    private final long deliveryTimeoutMs;
    private final long maxBlockMs;
    private final TandemSpanRecorder spanRecorder;
    private final StoppedPartitions stoppedPartitions;
    private final boolean partitionsByKey;
    /** Partitions of each topic a send was accepted for, as the producer counted them. */
    private final Map<String, Integer> partitionCounts = new ConcurrentHashMap<>();

    /**
     * Builds a producer from {@code producerConfig}, hardening it to the mandated safe values (fails
     * fast on unsafe overrides, §1), and publishes Tandem's CloudEvents envelope
     * ({@link KafkaMessageEncoder#cloudEvents}) with no publish span. {@link #builder} takes another
     * format or a span recorder.
     *
     * @param producerConfig raw Kafka producer properties; {@code acks}/idempotence/etc. are hardened, not user-overridable
     * @param router         maps each record to its destination topic
     * @param cfg            CloudEvents binding settings ({@code source}, default content type/schema)
     * @throws com.codingful.tandem.core.exception.TandemConfigurationException if {@code producerConfig} overrides a mandated safe value
     * @throws NullPointerException     if any argument is {@code null}
     */
    public KafkaRelay(Map<String, ?> producerConfig, TopicRouter router, KafkaRelayConfig cfg) {
        this(builder(producerConfig, KafkaMessageEncoder.cloudEvents(router, cfg)));
    }

    private KafkaRelay(Builder builder) {
        Map<String, Object> hardened = KafkaProducerConfig.harden(builder.producerConfig);
        // Read before the producer exists: a value that cannot be parsed must not leave one open behind it.
        this.deliveryTimeoutMs = KafkaProducerConfig.deliveryTimeoutMs(hardened);
        this.maxBlockMs = KafkaProducerConfig.maxBlockMs(hardened);
        this.producer = new KafkaProducer<>(hardened);
        this.encoder = builder.encoder;
        this.classifier = new DefaultErrorClassifier();
        this.spanRecorder = builder.spanRecorder;
        this.stoppedPartitions = new StoppedPartitions(System::nanoTime);
        this.partitionsByKey = KafkaProducerConfig.partitionsByKey(hardened);
    }

    /**
     * A relay publishing in the format {@code encoder} writes (LLD-kafka §3): routing and the
     * CloudEvents settings are the encoder's concern. {@link KafkaMessageEncoder#cloudEvents} is
     * Tandem's default envelope, and a transport-neutral
     * {@link com.codingful.tandem.core.port.MessageEncoder} reaches here through
     * {@link KafkaMessageEncoder#from}.
     *
     * @param producerConfig raw Kafka producer properties; see {@link #KafkaRelay(Map, TopicRouter, KafkaRelayConfig)}
     * @param encoder        turns each record into the record to send
     * @return a builder with no publish span
     * @throws NullPointerException if either argument is {@code null}
     */
    public static Builder builder(Map<String, ?> producerConfig, KafkaMessageEncoder encoder) {
        return new Builder(producerConfig, encoder);
    }

    /** For tests: inject a producer (e.g. Kafka's {@code MockProducer}) and classifier directly. */
    KafkaRelay(Producer<String, byte[]> producer, KafkaMessageEncoder encoder,
               ErrorClassifier classifier, long deliveryTimeoutMs) {
        this(producer, encoder, classifier, deliveryTimeoutMs, TandemSpanRecorder.NOOP);
    }

    /** For tests: also inject a {@link TandemSpanRecorder}. */
    KafkaRelay(Producer<String, byte[]> producer, KafkaMessageEncoder encoder,
               ErrorClassifier classifier, long deliveryTimeoutMs, TandemSpanRecorder spanRecorder) {
        this(producer, encoder, classifier, deliveryTimeoutMs, spanRecorder, true, System::nanoTime);
    }

    /** For tests: also say whether the default partitioner applies, and inject the time a partition is judged by. */
    KafkaRelay(Producer<String, byte[]> producer, KafkaMessageEncoder encoder,
               ErrorClassifier classifier, long deliveryTimeoutMs, TandemSpanRecorder spanRecorder,
               boolean partitionsByKey, LongSupplier nanoTime) {
        this.producer = Objects.requireNonNull(producer, "producer");
        this.encoder = Objects.requireNonNull(encoder, "encoder");
        this.classifier = Objects.requireNonNull(classifier, "classifier");
        this.deliveryTimeoutMs = deliveryTimeoutMs;
        this.maxBlockMs = 0;   // an injected producer is a test double, which never waits for a broker
        this.spanRecorder = Objects.requireNonNull(spanRecorder, "spanRecorder");
        this.stoppedPartitions = new StoppedPartitions(nanoTime);
        this.partitionsByKey = partitionsByKey;
    }

    @Override
    public CompletableFuture<Void> dispatch(OutboxRecord record) {
        CompletableFuture<Void> ack = new CompletableFuture<>();
        ProducerRecord<String, byte[]> producerRecord;
        try {
            producerRecord = encoder.encode(record);
        } catch (RuntimeException encodeFailure) {
            // Permanent by construction, and deliberately NOT routed through the classifier: that maps
            // *broker* errors and defaults an unknown exception to retriable, whereas re-encoding the
            // same row always fails the same way. Retrying would only keep the aggregate's chain
            // blocked for the whole backoff ladder while the row still looks merely PENDING (§4).
            LOG.error("Encoding outbox row failed rowId:{}, aggregateType:{}, aggregateId:{}", record.id(),
                    record.aggregateType(), record.aggregateId(), encodeFailure);
            ack.completeExceptionally(encodingVerdict(encodeFailure));
            return ack;
        }
        // §6.2: the relay dispatches asynchronously and does not await per record, so the span handle
        // is carried explicitly alongside the send rather than relying on a thread-local scope, and
        // ended from the completion callback below — never synchronously here.
        TandemSpanRecorder.Span span = spanRecorder.isEnabled()
                ? spanRecorder.startPublishSpan(record.id(), record.aggregateType(), record.aggregateId().value(),
                        record.attempts(), producerRecord.topic(),
                        record.headers().get(TandemHeaders.TRACEPARENT), record.headers().get(TandemHeaders.TRACESTATE),
                        record.headers().get(TandemHeaders.CORRELATION_ID))
                : TandemSpanRecorder.Span.NOOP;
        StoppedPartitions.Send send = stoppedPartitions.sending();
        try {
            producer.send(producerRecord, (metadata, exception) -> {
                if (exception == null) {
                    // Before the ack completes: what the relay sends next must find the partition answering.
                    send.settled(acknowledgedBy(producerRecord, metadata));
                    span.end();
                    ack.complete(null);
                } else {
                    LOG.error("Publishing outbox row failed rowId:{}, topic:{}", record.id(),
                            producerRecord.topic(), exception);
                    span.end(exception);
                    OutboxDispatchException verdict = classifier.classify(exception);
                    send.settled(verdict.isRetriable() ? StoppedPartitions.Outcome.FAILED_RETRIABLY
                            : StoppedPartitions.Outcome.INCONCLUSIVE);
                    ack.completeExceptionally(verdict);
                }
            });
        } catch (RuntimeException sendThrew) {
            // send() can throw synchronously (serialization, buffer exhaustion) — classify it too.
            LOG.error("Sending outbox row failed synchronously rowId:{}, topic:{}", record.id(),
                    producerRecord.topic(), sendThrew);
            span.end(sendThrew);
            ack.completeExceptionally(classifier.classify(sendThrew));
            return ack;
        }
        if (!send.refused()) {
            // Only now: the partition count may take a metadata lookup, which a send the producer took has just made.
            // Before the send, or after a refused one, it could wait for max.block.ms a second time.
            send.accepted(countedDestinationOf(producerRecord));
        }
        return ack;
    }

    /**
     * An ack from another partition than the one computed means the kept partition count is out of date (the topic was
     * given more partitions): it is forgotten, and read again after the next send.
     */
    private StoppedPartitions.Outcome acknowledgedBy(ProducerRecord<String, byte[]> sent, RecordMetadata metadata) {
        TopicPartition computed = destinationOf(sent);
        if (metadata != null && computed != null && metadata.hasOffset()
                && metadata.partition() != computed.partition()) {
            partitionCounts.remove(sent.topic());
            return StoppedPartitions.Outcome.INCONCLUSIVE;
        }
        return StoppedPartitions.Outcome.ACKNOWLEDGED;
    }

    /** As {@link #destinationOf}, reading the topic's partition count first if it is not kept yet. */
    private TopicPartition countedDestinationOf(ProducerRecord<String, byte[]> record) {
        if (record.partition() == null && partitionsByKey && !partitionCounts.containsKey(record.topic())) {
            try {
                int partitions = producer.partitionsFor(record.topic()).size();
                if (partitions > 0) {
                    partitionCounts.put(record.topic(), partitions);
                }
            } catch (RuntimeException unknown) {
                LOG.debug("Reading a topic's partition count failed; its partitions are not followed topic:{}",
                        record.topic(), unknown);
            }
        }
        return destinationOf(record);
    }

    /**
     * The partition a record goes to: the one the encoder set, or Kafka's default rule for its key. {@code null} when
     * neither tells, since a wrong guess would hold back a partition that answers. Asks the producer nothing.
     */
    private TopicPartition destinationOf(ProducerRecord<String, byte[]> record) {
        if (record.partition() != null) {
            return new TopicPartition(record.topic(), record.partition());
        }
        Integer partitions = partitionCounts.get(record.topic());
        if (!partitionsByKey || record.key() == null || partitions == null) {
            return null;
        }
        byte[] key = record.key().getBytes(StandardCharsets.UTF_8);
        return new TopicPartition(record.topic(), Utils.toPositive(Utils.murmur2(key)) % partitions);
    }

    /**
     * The record's partition, named {@code topic-partition}, and how long it has not been answering this producer
     * (LLD-kafka §2.1). Always empty for a record without a key, or with a partitioner of the
     * application's own, unless the encoder sets the partition: which partition the record goes to is then not known.
     *
     * @since 1.1
     */
    @Override
    public Optional<StoppedDestination> stopped(OutboxRecord record) {
        if (!stoppedPartitions.any()) {
            return Optional.empty();
        }
        TopicPartition destination;
        try {
            destination = destinationOf(encoder.encode(record));
        } catch (RuntimeException encodeFailure) {
            return Optional.empty();   // the send that follows meets the same failure, and reports it
        }
        return destination == null ? Optional.empty() : stoppedPartitions.stoppedFor(destination)
                .map(duration -> StoppedDestination.of(destination.toString(), duration));
    }

    /**
     * Whether the partition {@code destination} names is still stopped (LLD-kafka §2.1): one that failed is until it
     * acknowledges a send. A name that is not a partition this relay has sent to counts as stopped.
     *
     * @since 1.1
     */
    @Override
    public boolean isStopped(String destination) {
        int dash = destination.lastIndexOf('-');   // a topic's name may contain others
        if (dash < 0) {
            return true;
        }
        try {
            return stoppedPartitions.isStopped(new TopicPartition(destination.substring(0, dash),
                    Integer.parseInt(destination.substring(dash + 1))));
        } catch (NumberFormatException notAPartition) {
            return true;
        }
    }

    /** The encoder's own word that the message is at fault; anything else is permanent, whoever's fault it is. */
    private static OutboxDispatchException encodingVerdict(RuntimeException encodeFailure) {
        return encodeFailure instanceof OutboxDispatchException verdict && verdict.isMessageFault()
                ? verdict : permanent(encodeFailure);
    }

    private static OutboxDispatchException permanent(RuntimeException encodeFailure) {
        String detail = encodeFailure.getMessage() == null ? "" : " - " + encodeFailure.getMessage();
        return new OutboxDispatchException("Encoding the outbox row failed (permanent): "
                + encodeFailure.getClass().getSimpleName() + detail, false, encodeFailure);
    }

    /** The effective producer {@code delivery.timeout.ms} — the relay reads it for the rowLease invariant (LLD-jdbc §3.5). */
    public long deliveryTimeoutMs() {
        return deliveryTimeoutMs;
    }

    /**
     * Reports the producer's effective {@code delivery.timeout.ms} to the relay so it validates the
     * {@code rowLease > deliveryTimeout} invariant against the <b>real</b> value automatically, with
     * no separate config to keep in sync (LLD-jdbc §3.5).
     */
    @Override
    public OptionalLong deliveryTimeoutMillis() {
        return OptionalLong.of(deliveryTimeoutMs);
    }

    /**
     * Reports the producer's effective {@code max.block.ms}: how long a send may wait for metadata or buffer room
     * before {@code delivery.timeout.ms} starts (LLD-jdbc §3.5).
     *
     * @since 1.1
     */
    @Override
    public OptionalLong maxBlockMillis() {
        return OptionalLong.of(maxBlockMs);
    }

    @Override
    public void close() {
        producer.close();
    }

    /**
     * Builds a {@link KafkaRelay} with optional collaborators (HLD-api-stability §4.3). The producer is
     * created and hardened by {@link #build()}, which throws
     * {@link com.codingful.tandem.core.exception.TandemConfigurationException} on an unsafe override.
     */
    public static final class Builder {
        private final Map<String, ?> producerConfig;
        private final KafkaMessageEncoder encoder;
        private TandemSpanRecorder spanRecorder = TandemSpanRecorder.NOOP;

        private Builder(Map<String, ?> producerConfig, KafkaMessageEncoder encoder) {
            this.producerConfig = Objects.requireNonNull(producerConfig, "producerConfig");
            this.encoder = Objects.requireNonNull(encoder, "encoder");
        }

        /**
         * Emits the {@code tandem.relay.publish} span per record when {@link TandemSpanRecorder#isEnabled()}
         * (HLD-tracing.md §6). Default {@link TandemSpanRecorder#NOOP}.
         */
        public Builder spanRecorder(TandemSpanRecorder spanRecorder) {
            this.spanRecorder = Objects.requireNonNull(spanRecorder, "spanRecorder");
            return this;
        }

        public KafkaRelay build() {
            return new KafkaRelay(this);
        }
    }
}
