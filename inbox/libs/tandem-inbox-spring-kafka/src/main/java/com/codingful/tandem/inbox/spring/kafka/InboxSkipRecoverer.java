package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.transaction.support.TransactionOperations;

/**
 * The recorded skip of a record the error handler gives up on (HLD-spring §3, LLD-spring §8.2): refuses
 * its id from then on, leaves the mark of its aggregate where it is, and records the skip, in a transaction of its own, so the next record of its
 * partition finds the skip recorded and nothing is reported as an unrecorded skip.
 *
 * <pre>{@code
 * ConsumerRecordRecoverer recoverer = InboxSkipRecoverer.builder(inboxAdmin, transactionTemplate)
 *         .delegate(deadLetterPublishingRecoverer)   // optional, runs before the skip
 *         .build();
 * new DefaultErrorHandler(recoverer, new FixedBackOff(1000, 9));
 * }</pre>
 *
 * <p>An optional delegate (a {@code DeadLetterPublishingRecoverer}) runs first: if it fails, nothing is
 * skipped and the error handler retries the record. A record whose envelope cannot be read names no id
 * to skip: it is logged at {@code WARN} and passed over. Thread safe.
 */
public final class InboxSkipRecoverer implements ConsumerRecordRecoverer {

    /** The operator recorded when none is configured. */
    public static final String DEFAULT_OPERATOR = "InboxSkipRecoverer";

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.spring.kafka");

    private final InboxAdmin admin;
    private final TransactionOperations transactions;
    private final EnvelopeReader reader;
    private final String consumer;
    private final String stream;
    private final String operator;
    private final ConsumerRecordRecoverer delegate;

    private InboxSkipRecoverer(Builder builder) {
        this.admin = builder.admin;
        this.transactions = builder.transactions;
        this.reader = builder.reader;
        this.consumer = builder.consumer;
        this.stream = builder.stream;
        this.operator = builder.operator;
        this.delegate = builder.delegate;
    }

    /**
     * @param admin        the operations on the marks
     * @param transactions a new transaction on the database of the marks (a {@code TransactionTemplate})
     * @return a builder with the CloudEvents reader, the consumer group of the listener thread, the
     *         record's stream, the operator {@value #DEFAULT_OPERATOR} and no delegate
     * @throws NullPointerException when an argument is {@code null}
     */
    public static Builder builder(InboxAdmin admin, TransactionOperations transactions) {
        return new Builder(admin, transactions);
    }

    @Override
    public void accept(ConsumerRecord<?, ?> record, Exception exception) {
        Objects.requireNonNull(record, "record");
        if (delegate != null) {
            delegate.accept(record, exception);
        }
        InboxEvent event;
        try {
            event = reader.read(SpringKafkaDelivery.of(record, stream));
        } catch (EnvelopeException unreadable) {
            LOG.warn("unreadable record passed over without a mark: topic={} partition={} offset={} cause={}",
                    record.topic(), record.partition(), record.offset(), unreadable.getMessage());
            return;
        }
        String name = consumer != null ? consumer : KafkaUtils.getConsumerGroupId();
        if (name == null) {
            throw new IllegalStateException("no consumer name for the skip of topic=" + record.topic() + " partition="
                    + record.partition() + " offset=" + record.offset()
                    + ": set one on the InboxSkipRecoverer, or run it on a listener thread with a group id");
        }
        Audit audit = new Audit(operator, "skipped after failed attempts: " + causeClass(exception));
        transactions.executeWithoutResult(status -> admin.skip(name, event.key(), event.id(), audit));
    }

    /** The class of what the listener threw, without the container's wrapper; never a message. */
    private static String causeClass(Exception exception) {
        Throwable cause = exception;
        while (cause instanceof ListenerExecutionFailedException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause == null ? "unknown" : cause.getClass().getName();
    }

    /** Builds an {@link InboxSkipRecoverer}; see {@link InboxSkipRecoverer#builder}. */
    public static final class Builder {

        private final InboxAdmin admin;
        private final TransactionOperations transactions;
        private EnvelopeReader reader = new CloudEventsReader();
        private String consumer;
        private String stream;
        private String operator = DEFAULT_OPERATOR;
        private ConsumerRecordRecoverer delegate;

        private Builder(InboxAdmin admin, TransactionOperations transactions) {
            this.admin = Objects.requireNonNull(admin, "admin");
            this.transactions = Objects.requireNonNull(transactions, "transactions");
        }

        /**
         * @param reader the envelope reader of the listeners; default {@code CloudEventsReader}
         * @return this builder
         */
        public Builder reader(EnvelopeReader reader) {
            this.reader = Objects.requireNonNull(reader, "reader");
            return this;
        }

        /**
         * @param consumer the consumer name of the marks; default the consumer group of the listener thread
         * @return this builder
         */
        public Builder consumer(String consumer) {
            this.consumer = Objects.requireNonNull(consumer, "consumer");
            return this;
        }

        /**
         * @param stream the logical stream of the marks, when the listeners set one; default the record's
         *               topic, or the origin topic of a dead letter record
         * @return this builder
         */
        public Builder stream(String stream) {
            this.stream = Objects.requireNonNull(stream, "stream");
            return this;
        }

        /**
         * @param operator who the record of each skip names; default {@value #DEFAULT_OPERATOR}
         * @return this builder
         */
        public Builder operator(String operator) {
            this.operator = Objects.requireNonNull(operator, "operator");
            return this;
        }

        /**
         * @param delegate a recoverer that runs before the skip, a {@code DeadLetterPublishingRecoverer}
         *                 for instance
         * @return this builder
         */
        public Builder delegate(ConsumerRecordRecoverer delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
            return this;
        }

        /** @return the recoverer */
        public InboxSkipRecoverer build() {
            return new InboxSkipRecoverer(this);
        }
    }
}
