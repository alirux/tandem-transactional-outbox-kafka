package com.codingful.tandem.inbox.sample.spring;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * <b>[DEMO-ONLY]</b> Reads and moves the committed offsets of a consumer group with Kafka's admin client:
 * what an operator does with a command line tool. The story uses it to leave a group where a crash between
 * the transaction and the offset commit would leave it, and to send it back to the beginning.
 */
final class Offsets {

    private static final Duration DEADLINE = Duration.ofSeconds(90);

    private final String bootstrapServers;
    private final String topic;

    Offsets(String bootstrapServers, String topic) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
    }

    /**
     * Waits until the topic holds {@code events} records: Tandem's relay has published them all.
     *
     * @param events how many records to wait for
     * @throws IllegalStateException when the topic does not get there in time
     */
    void awaitPublished(int events) throws Exception {
        long deadline = System.nanoTime() + DEADLINE.toNanos();
        try (Admin admin = admin()) {
            while (end(admin).values().stream().mapToLong(Long::longValue).sum() < events) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("the relay did not publish " + events + " events in time");
                }
                Thread.sleep(100);
            }
        }
    }

    /**
     * Waits until the group has committed the end of every partition: it applied everything the topic
     * holds.
     *
     * @param group  the consumer group
     * @param events how many records the topic must hold by then
     * @throws IllegalStateException when the group does not get there in time
     */
    void awaitCaughtUp(String group, int events) throws Exception {
        long deadline = System.nanoTime() + DEADLINE.toNanos();
        try (Admin admin = admin()) {
            while (true) {
                Map<TopicPartition, Long> end = end(admin);
                Map<TopicPartition, Long> committed = committed(admin, group);
                if (end.values().stream().mapToLong(Long::longValue).sum() >= events
                        && end.entrySet().stream().allMatch(e -> committed.getOrDefault(e.getKey(), 0L).equals(e.getValue()))) {
                    return;
                }
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("group " + group + " did not catch up: end " + end + ", committed " + committed);
                }
                Thread.sleep(100);
            }
        }
    }

    /**
     * Moves the committed offset of every partition of the group back by {@code records}, or to the
     * beginning if it is closer. The group must have no running member.
     *
     * @param group   the consumer group
     * @param records how many records to go back on each partition
     * @return how many records the group will read again
     */
    long rewind(String group, long records) throws Exception {
        try (Admin admin = admin()) {
            Map<TopicPartition, OffsetAndMetadata> target = new HashMap<>();
            long again = 0;
            for (Map.Entry<TopicPartition, Long> partition : committed(admin, group).entrySet()) {
                long to = Math.max(0, partition.getValue() - records);
                again += partition.getValue() - to;
                target.put(partition.getKey(), new OffsetAndMetadata(to));
            }
            alter(admin, group, target);
            return again;
        }
    }

    /**
     * Moves the committed offset of every partition of the group to the beginning. The group must have no
     * running member.
     *
     * @param group the consumer group
     * @return how many records the group will read again
     */
    long rewindToBeginning(String group) throws Exception {
        return rewind(group, Long.MAX_VALUE);
    }

    private Admin admin() {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
    }

    private Map<TopicPartition, Long> end(Admin admin) throws ExecutionException, InterruptedException {
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        admin.describeTopics(java.util.List.of(topic)).allTopicNames().get().get(topic).partitions()
                .forEach(info -> latest.put(new TopicPartition(topic, info.partition()), OffsetSpec.latest()));
        Map<TopicPartition, Long> end = new HashMap<>();
        admin.listOffsets(latest).all().get().forEach((partition, info) -> end.put(partition, info.offset()));
        return end;
    }

    private Map<TopicPartition, Long> committed(Admin admin, String group) throws ExecutionException, InterruptedException {
        Map<TopicPartition, Long> committed = new HashMap<>();
        admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()
                .forEach((partition, offset) -> committed.put(partition, offset.offset()));
        return committed;
    }

    /** The group coordinator may take a moment to see the last member gone. */
    private static void alter(Admin admin, String group, Map<TopicPartition, OffsetAndMetadata> target)
            throws InterruptedException {
        ExecutionException last = null;
        for (int attempt = 0; attempt < 20; attempt++) {
            try {
                admin.alterConsumerGroupOffsets(group, target).all().get();
                return;
            } catch (ExecutionException e) {
                last = e;
                Thread.sleep(500);
            }
        }
        throw new IllegalStateException("could not move the offsets of group " + group, last);
    }
}
