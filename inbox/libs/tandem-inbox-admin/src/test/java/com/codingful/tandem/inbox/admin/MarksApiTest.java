package com.codingful.tandem.inbox.admin;

import static com.codingful.tandem.inbox.admin.OpenApiConformance.conformsToTheContract;
import static org.assertj.core.api.Assertions.assertThat;
import static com.codingful.tandem.inbox.admin.Req.get;
import static com.codingful.tandem.inbox.admin.Req.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.OperationKind;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;


/** The operations of the {@code Marks} tag, end to end through Spring MVC (LLD-admin §2.4, §6). */
class MarksApiTest {

    private static final String API = "/tandem-inbox/admin/v1";
    private static final MarkKey KEY = new MarkKey("/orders", "orders", "order-7");

    private final AdminWeb web = new AdminWeb();

    private void apply(String consumer, MarkKey key, long... ids) {
        for (long id : ids) {
            InboxEvent event = InboxEvent.of(key.source(), id, key.aggregateId(), key.stream(), new Position(2, 100 + id));
            web.transactions.run(() -> web.store.advance(consumer, event, 3));
        }
    }

    private static Req json(String path, String body) {
        return post(API + path).contentType(MediaType.APPLICATION_JSON).content(body);
    }

    private static Req getMark(String consumer, MarkKey key) {
        return get(API + "/marks/aggregate").param("consumer", consumer).param("source", key.source())
                .param("stream", key.stream()).param("aggregateId", key.aggregateId());
    }

    @Test
    void getMarksSummaryAnswersTheStateOfAConsumerName() {
        apply("billing", KEY, 1, 2);
        apply("billing", new MarkKey("/orders", "orders", "order-8"), 1);
        apply("billing", new MarkKey("/pay", "payments", "pay-1"), 7);
        apply("shipping", KEY, 1);
        web.transactions.run(() -> web.admin.skip("billing", new MarkKey("/orders", "orders", "order-9"), 3,
                new Audit("alice", "INC-9")));
        web.run(mvc -> mvc.perform(get(API + "/marks/summary").param("consumer", "billing"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.consumer").value("billing"))
                .andExpect(jsonPath("$.readAt").exists())
                .andExpect(jsonPath("$.marks").value(4))
                .andExpect(jsonPath("$.writtenLastMinute").value(4))
                .andExpect(jsonPath("$.lastWriteAt").exists())
                .andExpect(jsonPath("$.streamsTruncated").value(false))
                .andExpect(jsonPath("$.streams.length()").value(2))
                .andExpect(jsonPath("$.streams[0].stream").value("orders"))
                .andExpect(jsonPath("$.streams[0].marks").value(3))
                .andExpect(jsonPath("$.streams[0].partitions.length()").value(1))
                .andExpect(jsonPath("$.streams[0].partitions[0].partition").value(2))
                .andExpect(jsonPath("$.streams[0].partitions[0].highestOffset").value(102))
                .andExpect(jsonPath("$.streams[0].partitions[0].lastWriteAt").exists())
                .andExpect(jsonPath("$.streams[1].source").value("/pay"))
                .andExpect(jsonPath("$.latestOperation.kind").value("SKIP"))
                .andExpect(jsonPath("$.latestOperation.operator").value("alice"))
                .andExpect(conformsToTheContract()));
    }

    @Test
    void getMarksSummaryOfAConsumerNameWithNoMarkIsEmpty() {
        web.run(mvc -> mvc.perform(get(API + "/marks/summary").param("consumer", "billing"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.marks").value(0))
                .andExpect(jsonPath("$.streams").isEmpty())
                .andExpect(jsonPath("$.lastWriteAt").doesNotExist())
                .andExpect(jsonPath("$.latestOperation").doesNotExist())
                .andExpect(conformsToTheContract()));
    }

    @Test
    void getMarksSummaryListsTheHundredMostActiveStreamsInOrder() {
        for (int i = 0; i < 101; i++) {
            apply("billing", new MarkKey("/orders", String.format("t%03d", i), "a"), 1);
        }
        // the last by name, the busiest by writes: kept, and the last by name among the quiet ones left out
        apply("billing", new MarkKey("/orders", "t100", "b"), 1);
        web.run(mvc -> mvc.perform(get(API + "/marks/summary").param("consumer", "billing"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.marks").value(102))
                .andExpect(jsonPath("$.streams.length()").value(100))
                .andExpect(jsonPath("$.streams[0].stream").value("t000"))
                .andExpect(jsonPath("$.streams[98].stream").value("t098"))
                .andExpect(jsonPath("$.streams[99].stream").value("t100"))
                .andExpect(jsonPath("$.streams[99].writtenLastMinute").value(2))
                .andExpect(jsonPath("$.streamsTruncated").value(true))
                .andExpect(conformsToTheContract()));
    }

    @Test
    void getMarksSummaryNeedsAConsumer() {
        web.run(mvc -> mvc.perform(get(API + "/marks/summary"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/inbox/problems/invalid-parameter"))
                .andExpect(conformsToTheContract()));
    }

    @Test
    void getMarkAnswersTheMarkWithItsWindowAndPosition() {
        apply("billing", KEY, 1, 2, 3, 4);
        web.run(mvc -> mvc.perform(getMark("billing", KEY))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.consumer").value("billing"))
                .andExpect(jsonPath("$.source").value("/orders"))
                .andExpect(jsonPath("$.mark").value(4))
                .andExpect(jsonPath("$.recentIds").value(org.hamcrest.Matchers.contains(4, 3, 2)))
                .andExpect(jsonPath("$.skippedIds").doesNotExist())
                .andExpect(jsonPath("$.position.partition").value(2))
                .andExpect(jsonPath("$.position.offset").value(104))
                .andExpect(jsonPath("$.updatedAt").value(org.hamcrest.Matchers.endsWith("Z")))
                .andExpect(conformsToTheContract()));
    }

    @Test
    void getMarkOfAnAggregateWithNoMarkIsNotFound() {
        web.run(mvc -> mvc.perform(getMark("billing", KEY))
                .andExpect(status().isNotFound())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/inbox/problems/not-found"))
                .andExpect(conformsToTheContract()));
    }

    @Test
    void getMarkRefusesAMissingOrBlankName() {
        web.run(mvc -> {
            mvc.perform(get(API + "/marks/aggregate").param("consumer", "billing").param("source", "/orders")
                            .param("stream", "orders"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/inbox/problems/invalid-parameter"))
                    .andExpect(jsonPath("$.detail").value("aggregateId is required"))
                    .andExpect(conformsToTheContract());
            mvc.perform(getMark(" ", KEY))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value("consumer must not be blank"))
                    .andExpect(conformsToTheContract());
            mvc.perform(getMark("x".repeat(256), KEY))
                    .andExpect(status().isBadRequest())
                    .andExpect(conformsToTheContract());
        });
    }

    @Test
    void aSourceWithSlashesTravelsAsAValue() {
        MarkKey uri = new MarkKey("urn:acme:orders/eu/1", "orders", "a/b");
        apply("billing", uri, 9);
        web.run(mvc -> mvc.perform(getMark("billing", uri))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.source").value("urn:acme:orders/eu/1"))
                .andExpect(jsonPath("$.aggregateId").value("a/b")));
    }

    @Test
    void GIVEN_an_event_above_the_mark_WHEN_it_is_skipped_THEN_the_answer_lists_it_and_the_principal_is_recorded() {
        apply("billing", KEY, 1, 2);
        web.run(mvc -> mvc.perform(json("/marks/skip", """
                        {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                         "eventId":3,"reason":"INC-7: poison event"}""").principal(() -> "alice"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mark").value(2))
                .andExpect(jsonPath("$.recentIds").value(org.hamcrest.Matchers.contains(3, 2, 1)))
                .andExpect(jsonPath("$.skippedIds").value(org.hamcrest.Matchers.contains(3)))
                .andExpect(conformsToTheContract()));
        assertThat(web.store.operations()).singleElement().satisfies(op -> {
            assertThat(op.kind()).isEqualTo(OperationKind.SKIP.name());
            assertThat(op.audit().operator()).isEqualTo("alice");
            assertThat(op.audit().reason()).isEqualTo("INC-7: poison event");
        });
    }

    @Test
    void anOperationWithoutAPrincipalIsRecordedAsUnauthenticated() {
        web.run(mvc -> mvc.perform(json("/marks/skip", """
                        {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                         "eventId":1,"reason":"poison"}"""))
                .andExpect(status().isOk()));
        assertThat(web.store.operations()).singleElement()
                .satisfies(op -> assertThat(op.audit().operator()).isEqualTo("unauthenticated"));
    }

    @Test
    void GIVEN_an_operator_whose_name_is_longer_than_the_trail_holds_WHEN_an_event_is_skipped_THEN_it_is_done_under_the_name_cut_short() {
        // A certificate's distinguished name or a federated subject, cut between characters and never inside one.
        String kept = "é😀".repeat(127) + "é";
        web.run(mvc -> mvc.perform(json("/marks/skip", """
                        {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                         "eventId":1,"reason":"poison"}""").principal(() -> kept + "😀, O=Acme"))
                .andExpect(status().isOk()));
        assertThat(web.store.operations()).singleElement()
                .satisfies(op -> assertThat(op.audit().operator()).isEqualTo(kept));
    }

    @Test
    void GIVEN_a_reason_at_the_limit_of_the_trail_WHEN_one_character_is_added_THEN_the_skip_is_refused_and_nothing_is_written() {
        String longest = "x".repeat(Audit.MAX_REASON);
        String skip = """
                {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                 "eventId":1,"reason":"%s"}""";
        web.run(mvc -> {
            mvc.perform(json("/marks/skip", skip.formatted(longest + "x")))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value("reason exceeds " + Audit.MAX_REASON + " characters"));
            assertThat(web.store.operations()).isEmpty();
            assertThat(web.store.marks()).isEmpty();

            mvc.perform(json("/marks/skip", skip.formatted(longest))).andExpect(status().isOk());
        });
        assertThat(web.store.operations()).singleElement()
                .satisfies(op -> assertThat(op.audit().reason()).isEqualTo(longest));
    }

    @Test
    void skipRefusesAMissingFieldOrReasonAndWritesNothing() {
        web.run(mvc -> {
            mvc.perform(json("/marks/skip", """
                            {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                             "reason":"poison"}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value("eventId is required"))
                    .andExpect(conformsToTheContract());
            mvc.perform(json("/marks/skip", """
                            {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                             "eventId":1,"reason":"  "}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value("reason must not be blank"))
                    .andExpect(conformsToTheContract());
            mvc.perform(json("/marks/skip", """
                            {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                             "eventId":"three","reason":"poison"}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(conformsToTheContract());
        });
        assertThat(web.store.operations()).isEmpty();
        assertThat(web.store.marks()).isEmpty();
    }

    @Test
    void anUnknownFieldIsIgnored() {
        web.run(mvc -> mvc.perform(json("/marks/skip", """
                        {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                         "eventId":1,"reason":"poison","addedLater":true}"""))
                .andExpect(status().isOk()));
    }

    @Test
    void resetDryRunCountsAndShowsTheLatestWriteWithoutWriting() {
        apply("billing", KEY, 1, 2, 3);
        apply("billing", new MarkKey("/orders", "orders", "order-8"), 1);
        web.run(mvc -> mvc.perform(json("/marks/reset", """
                        {"consumer":"billing","source":"/orders","fromId":2,"reason":"bug 42","dryRun":true}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dryRun").value(true))
                .andExpect(jsonPath("$.marks").value(1))
                .andExpect(jsonPath("$.lastWriteAt").value(org.hamcrest.Matchers.endsWith("Z")))
                .andExpect(conformsToTheContract()));
        assertThat(web.store.operations()).isEmpty();
        assertThat(web.store.marks().get(new InMemoryMarkStore.Key("billing", KEY)).mark()).isEqualTo(3);
    }

    @Test
    void resetNeedsTheAcknowledgementOfTheStoppedConsumer() {
        apply("billing", KEY, 1, 2, 3);
        web.run(mvc -> {
            mvc.perform(json("/marks/reset", """
                            {"consumer":"billing","source":"/orders","fromId":2,"reason":"bug 42"}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.type").value(
                            "https://tandem.codingful.com/inbox/problems/consumer-stop-not-acknowledged"))
                    .andExpect(conformsToTheContract());
            mvc.perform(json("/marks/reset", """
                            {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                             "fromId":2,"reason":"bug 42","acknowledgeConsumerStopped":true}""")
                            .principal(() -> "bob"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.dryRun").value(false))
                    .andExpect(jsonPath("$.marks").value(1))
                    .andExpect(conformsToTheContract());
        });
        assertThat(web.store.marks().get(new InMemoryMarkStore.Key("billing", KEY)).mark()).isEqualTo(1);
        assertThat(web.store.operations()).singleElement().satisfies(op -> {
            assertThat(op.kind()).isEqualTo("RESET");
            assertThat(op.audit().operator()).isEqualTo("bob");
        });
    }

    @Test
    void resetRefusesAnAggregateWithoutItsStreamAndTheLowestId() {
        web.run(mvc -> {
            mvc.perform(json("/marks/reset", """
                            {"consumer":"billing","source":"/orders","aggregateId":"order-7","fromId":2,
                             "reason":"bug","dryRun":true}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value("aggregateId needs stream"))
                    .andExpect(conformsToTheContract());
            mvc.perform(json("/marks/reset", """
                            {"consumer":"billing","source":"/orders","fromId":-9223372036854775808,
                             "reason":"bug","dryRun":true}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(conformsToTheContract());
        });
    }

    @Test
    void resetOfNoMarkAnswersZeroAndNoLastWrite() {
        web.run(mvc -> mvc.perform(json("/marks/reset", """
                        {"consumer":"billing","source":"/orders","fromId":2,"reason":"bug","dryRun":true}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.marks").value(0))
                .andExpect(jsonPath("$.lastWriteAt").doesNotExist())
                .andExpect(conformsToTheContract()));
    }

    @Test
    void deleteRemovesEveryMarkOfTheConsumerOnceAcknowledged() {
        apply("billing", KEY, 1);
        apply("billing", new MarkKey("/orders", "orders", "order-8"), 1);
        apply("shipping", KEY, 1);
        web.run(mvc -> {
            mvc.perform(json("/marks/delete", """
                            {"consumer":"billing","reason":"rebuilt as billing-v2","dryRun":true}"""))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.marks").value(2))
                    .andExpect(conformsToTheContract());
            mvc.perform(json("/marks/delete", """
                            {"consumer":"billing","reason":"rebuilt as billing-v2"}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(conformsToTheContract());
            mvc.perform(json("/marks/delete", """
                            {"consumer":"billing","reason":"rebuilt as billing-v2","acknowledgeConsumerStopped":true}"""))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.marks").value(2))
                    .andExpect(conformsToTheContract());
        });
        assertThat(web.store.marks()).containsOnlyKeys(new InMemoryMarkStore.Key("shipping", KEY));
    }

    @Test
    void aFailureOfTheStoreIsUnavailableAndWritesNothing() {
        web.store.failNext(new java.sql.SQLException("connection refused"));
        web.run(mvc -> mvc.perform(json("/marks/skip", """
                        {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                         "eventId":1,"reason":"poison"}"""))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/inbox/problems/store-unavailable"))
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.not(
                        org.hamcrest.Matchers.containsString("refused"))))
                .andExpect(conformsToTheContract()));
        assertThat(web.store.marks()).isEmpty();
    }
}
