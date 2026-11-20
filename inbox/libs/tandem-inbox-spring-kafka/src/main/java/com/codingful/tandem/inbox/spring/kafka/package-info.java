/**
 * Tandem Inbox on Spring Kafka: the mapping of a record to a delivery that knows Spring's dead letter
 * headers, the binder of {@code @KafkaListener} methods for {@code @TransactionalInbox}, and the default
 * error handler (docs/LLD-spring.md §3).
 */
package com.codingful.tandem.inbox.spring.kafka;
