package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.spring.ListenerBinding;
import java.lang.reflect.Method;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.ShareKafkaListenerContainerFactory;
import org.springframework.kafka.support.KafkaUtils;

/** Each recognition and each refusal of LLD-spring §3.2, and the binding it gives. */
class KafkaListenerBinderTest {

    static class Listeners {
        @KafkaListener(topics = "orders")
        void listener(ConsumerRecord<String, byte[]> record) {
        }

        @KafkaListener(topics = "orders")
        void withOthers(String ignored, ConsumerRecord<String, byte[]> record) {
        }

        @KafkaListener(topics = "orders")
        void noRecord(String payload) {
        }

        @KafkaListener(topics = "orders")
        void twoRecords(ConsumerRecord<String, byte[]> one, ConsumerRecord<String, byte[]> two) {
        }

        @RetryableTopic
        @KafkaListener(topics = "orders")
        void retryable(ConsumerRecord<String, byte[]> record) {
        }

        @KafkaListener(topics = "orders", batch = "true")
        void batch(ConsumerRecord<String, byte[]> record) {
        }

        @KafkaListener(topics = "orders", containerFactory = "batchFactory")
        void batchFactory(ConsumerRecord<String, byte[]> record) {
        }

        @KafkaListener(topics = "orders", containerFactory = "shareFactory")
        void shareFactory(ConsumerRecord<String, byte[]> record) {
        }

        void notAListener(ConsumerRecord<String, byte[]> record) {
        }

        @KafkaHandler
        void handlerWithoutAListenerClass(ConsumerRecord<String, byte[]> record) {
        }
    }

    @KafkaListener(topics = "orders")
    static class MultiHandler {
        @KafkaHandler
        void handler(ConsumerRecord<String, byte[]> record) {
        }
    }

    @RetryableTopic
    @KafkaListener(topics = "orders")
    static class RetryableClass {
        @KafkaHandler
        void handler(ConsumerRecord<String, byte[]> record) {
        }
    }

    private final DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
    private final KafkaListenerBinder binder = new KafkaListenerBinder(beans);

    KafkaListenerBinderTest() {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> record = new ConcurrentKafkaListenerContainerFactory<>();
        ConcurrentKafkaListenerContainerFactory<String, byte[]> batch = new ConcurrentKafkaListenerContainerFactory<>();
        batch.setBatchListener(true);
        beans.registerSingleton("kafkaListenerContainerFactory", record);
        beans.registerSingleton("batchFactory", batch);
        beans.registerSingleton("shareFactory", new ShareKafkaListenerContainerFactory<String, byte[]>());
    }

    @AfterEach
    void clearTheGroup() {
        KafkaUtils.clearConsumerGroupId();
    }

    private static Method method(Class<?> type, String name) {
        for (Method method : type.getDeclaredMethods()) {
            if (method.getName().equals(name)) {
                return method;
            }
        }
        throw new AssertionError("no method " + name);
    }

    private Optional<ListenerBinding> bind(String name) {
        return binder.bind(method(Listeners.class, name), Listeners.class);
    }

    @Test
    void aKafkaListenerMethodIsRecognisedWhateverItsOtherParameters() {
        assertThat(bind("listener")).isPresent();
        assertThat(bind("withOthers")).isPresent();
    }

    @Test
    void aKafkaHandlerInAListenerClassIsRecognised() {
        assertThat(binder.bind(method(MultiHandler.class, "handler"), MultiHandler.class)).isPresent();
    }

    @Test
    void whatIsNotAKafkaListenerIsLeftToOtherTransports() {
        assertThat(bind("notAListener")).isEmpty();
        assertThat(bind("handlerWithoutAListenerClass")).isEmpty();
    }

    @Test
    void aMethodWithoutExactlyOneConsumerRecordIsRefused() {
        assertThatThrownBy(() -> bind("noRecord")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("exactly one ConsumerRecord");
        assertThatThrownBy(() -> bind("twoRecords")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("exactly one ConsumerRecord");
    }

    @Test
    void nonBlockingRetriesAreRefusedOnTheMethodAndOnTheClass() {
        assertThatThrownBy(() -> bind("retryable")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("@RetryableTopic");
        assertThatThrownBy(() -> binder.bind(method(RetryableClass.class, "handler"), RetryableClass.class))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("@RetryableTopic");
    }

    @Test
    void aBatchListenerIsRefusedByTheAnnotationAndByItsFactory() {
        assertThatThrownBy(() -> bind("batch")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("batch listener");
        assertThatThrownBy(() -> bind("batchFactory")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("batch listener");
    }

    @Test
    void aShareGroupFactoryIsRefused() {
        assertThatThrownBy(() -> bind("shareFactory")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("share group");
    }

    @Test
    void theConsumerIsTheGroupOfTheListenerThread() throws Exception {
        ListenerBinding binding = bind("listener").orElseThrow();
        AtomicReference<String> otherThread = new AtomicReference<>("unset");

        assertThatThrownBy(binding::consumer).isInstanceOf(IllegalStateException.class);
        KafkaUtils.setConsumerGroupId("billing");
        assertThat(binding.consumer()).isEqualTo("billing");
        Thread thread = new Thread(() -> {
            try {
                otherThread.set(binding.consumer());
            } catch (IllegalStateException e) {
                otherThread.set("none");
            }
        });
        thread.start();
        thread.join();
        assertThat(otherThread.get()).isEqualTo("none");
    }

    @Test
    void theDeliveryIsReadFromTheRecordArgumentOnTheStreamGivenOrTheTopic() {
        ListenerBinding binding = bind("withOthers").orElseThrow();
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("orders", 1, 4L, "aggregate", new byte[0]);

        Delivery byTopic = binding.delivery(new Object[] {"ignored", record}, null);
        Delivery byStream = binding.delivery(new Object[] {"ignored", record}, "billing");

        assertThat(byTopic.stream()).isEqualTo("orders");
        assertThat(byTopic.position()).isEqualTo(new Position(1, 4));
        assertThat(byStream.stream()).isEqualTo("billing");
    }

    @Test
    void GIVEN_listeners_that_name_their_stream_WHEN_they_read_a_topic_THEN_its_streams_are_known() {
        ListenerBinding binding = bind("withOthers").orElseThrow();
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("orders", 1, 4L, "aggregate", new byte[0]);

        binding.delivery(new Object[] {"ignored", record}, null);
        assertThat(binder.streamsOf("orders")).isEmpty();

        binding.delivery(new Object[] {"ignored", record}, "billing");
        binding.delivery(new Object[] {"ignored", record}, "billing");
        binding.delivery(new Object[] {"ignored", record}, "legacy");
        assertThat(binder.streamsOf("orders")).containsExactlyInAnyOrder("billing", "legacy");
        assertThat(binder.streamsOf("payments")).isEmpty();
    }
}
