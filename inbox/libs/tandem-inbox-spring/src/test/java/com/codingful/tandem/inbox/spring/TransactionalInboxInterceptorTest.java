package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.OrderViolationException;
import com.codingful.tandem.inbox.spring.FakeTransport.Listens;
import com.codingful.tandem.inbox.spring.FakeTransport.Msg;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** The behaviour of LLD-spring §2.5, through a real proxy and a real transaction manager. */
class TransactionalInboxInterceptorTest {

    static class Handlers {
        private final List<String> ran = new ArrayList<>();

        public List<String> ran() {
            return ran;
        }

        @Listens
        @TransactionalInbox
        public String applied(Msg msg) {
            ran.add(msg.aggregate() + msg.id());
            return "done " + msg.id();
        }

        @Listens
        @TransactionalInbox
        public void runtimeFailure(Msg msg) {
            throw new IllegalArgumentException("runtime");
        }

        @Listens
        @TransactionalInbox
        public void checkedFailure(Msg msg) throws java.io.IOException {
            throw new java.io.IOException("checked");
        }

        @Listens
        @TransactionalInbox(orderViolationPolicy = TransactionalInbox.Policy.FAIL)
        public void failing(Msg msg) {
            ran.add("failing" + msg.id());
        }

        @Listens
        @TransactionalInbox(orderViolationPolicy = TransactionalInbox.Policy.DISCARD)
        public void discarding(Msg msg) {
            ran.add("discarding" + msg.id());
        }

        @Listens
        @TransactionalInbox(consumer = "${test.consumer}", stream = "billing")
        public void named(Msg msg) {
            ran.add("named" + msg.id());
        }
    }

    private final ApplicationContextRunner runner = Contexts.annotationTier()
            .withBean("handlers", Handlers.class).withPropertyValues("test.consumer=resolved");

    @Test
    void anEventIsAppliedOnceAndItsRepeatReturnsNull() {
        runner.run(context -> {
            Handlers handlers = context.getBean(Handlers.class);
            StubDataSource dataSource = context.getBean(StubDataSource.class);

            assertThat(handlers.applied(new Msg("a", 1L))).isEqualTo("done 1");
            assertThat(handlers.applied(new Msg("a", 1L))).isNull();

            assertThat(handlers.ran()).containsExactly("a1");
            assertThat(dataSource.log().stream().filter("commit"::equals)).hasSize(2);
            assertThat(context.getBean(MapMarkStore.class)
                    .find("fake-group", new MarkKey("src", "orders", "a"))).isPresent();
        });
    }

    @Test
    void anUncheckedFailureIsRethrownUnchangedAndRollsBack() {
        runner.run(context -> {
            StubDataSource dataSource = context.getBean(StubDataSource.class);

            assertThatThrownBy(() -> context.getBean(Handlers.class).runtimeFailure(new Msg("a", 1L)))
                    .isExactlyInstanceOf(IllegalArgumentException.class).hasMessage("runtime");

            assertThat(dataSource.log()).contains("rollback").doesNotContain("commit");
        });
    }

    @Test
    void aCheckedFailureIsRethrownUnwrappedAndRollsBackWithoutASecondException() {
        runner.run(context -> {
            StubDataSource dataSource = context.getBean(StubDataSource.class);

            assertThatThrownBy(() -> context.getBean(Handlers.class).checkedFailure(new Msg("a", 1L)))
                    .isExactlyInstanceOf(java.io.IOException.class).hasMessage("checked");

            assertThat(dataSource.log()).contains("rollback").doesNotContain("commit");
        });
    }

    @Test
    void anUnreadableRecordRollsBackWithTheEnvelopeException() {
        runner.run(context -> {
            StubDataSource dataSource = context.getBean(StubDataSource.class);

            assertThatThrownBy(() -> context.getBean(Handlers.class).applied(new Msg("a", null)))
                    .isInstanceOf(EnvelopeException.class);

            assertThat(dataSource.log()).contains("rollback").doesNotContain("commit");
            assertThat(context.getBean(Handlers.class).ran()).isEmpty();
        });
    }

    @Test
    void anOrderViolationIsDiscardedByDefaultAndFailsUnderThePolicy() {
        runner.run(context -> {
            Handlers handlers = context.getBean(Handlers.class);
            handlers.applied(new Msg("a", 5L));
            handlers.failing(new Msg("b", 5L));

            assertThat(handlers.applied(new Msg("a", 2L, 9L))).isNull();
            assertThatThrownBy(() -> handlers.failing(new Msg("b", 2L, 9L))).isInstanceOf(OrderViolationException.class);

            assertThat(handlers.ran()).containsExactly("a5", "failing5");
        });
    }

    @Test
    void GIVEN_an_application_that_stops_on_order_violations_WHEN_one_listener_discards_them_THEN_only_that_listener_moves_on() {
        runner.withPropertyValues("tandem.inbox.order-violation-policy=fail").run(context -> {
            Handlers handlers = context.getBean(Handlers.class);
            handlers.applied(new Msg("a", 5L));
            handlers.discarding(new Msg("b", 5L));

            assertThatThrownBy(() -> handlers.applied(new Msg("a", 2L, 9L))).isInstanceOf(OrderViolationException.class);
            handlers.discarding(new Msg("b", 2L, 9L));
            handlers.discarding(new Msg("b", 6L, 10L));

            assertThat(handlers.ran()).containsExactly("a5", "discarding5", "discarding6");
        });
    }

    @Test
    void theAnnotationNamesTheConsumerWithPlaceholdersAndTheStream() {
        runner.run(context -> {
            context.getBean(Handlers.class).named(new Msg("a", 1L));

            assertThat(context.getBean(MapMarkStore.class)
                    .find("resolved", new MarkKey("src", "billing", "a"))).isPresent();
        });
    }
}
