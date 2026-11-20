package com.codingful.tandem.inbox.sample.spring.billing;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * <b>[CONSUMER]</b> For step 5 only: the listener of an application without Tandem Inbox. Same effect,
 * same topic, but no {@code @TransactionalInbox}: nothing recognises a duplicate. It has a group of its
 * own and does not start with the application; the story starts it for the contrast.
 */
@Component
public class ContrastListener {

    /** The id of the listener container, which the story starts. */
    public static final String ID = "contrast";
    /** The consumer group of the listener: a group of its own reads the whole topic. */
    public static final String GROUP = "billing-contrast";

    private final JdbcTemplate jdbc;

    ContrastListener(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Adds the amount of a paid order to the contrast balance, every time the record is delivered.
     *
     * @param record a record of the order events
     */
    @KafkaListener(id = ID, topics = "order-topic", groupId = GROUP, autoStartup = "false")
    public void on(ConsumerRecord<String, byte[]> record) {
        BalanceListener.credit(jdbc, "balance_contrast", record);
    }
}
