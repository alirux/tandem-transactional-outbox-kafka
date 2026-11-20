package org.springframework.kafka.config;

/**
 * Stands in for the share group factory of Spring Kafka 4, which the binder refuses by class name: older
 * lines do not have the type, and on the lines that do, this class shadows it for the test.
 */
public class ShareKafkaListenerContainerFactory<K, V> extends ConcurrentKafkaListenerContainerFactory<K, V> {
}
