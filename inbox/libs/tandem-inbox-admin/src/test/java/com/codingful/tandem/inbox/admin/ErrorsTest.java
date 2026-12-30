package com.codingful.tandem.inbox.admin;

import static com.codingful.tandem.inbox.admin.OpenApiConformance.conformsToTheContract;
import static org.assertj.core.api.Assertions.assertThat;
import static com.codingful.tandem.inbox.admin.Req.delete;
import static com.codingful.tandem.inbox.admin.Req.get;
import static com.codingful.tandem.inbox.admin.Req.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.inbox.admin.internal.Problems;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Position;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

/**
 * Every response that is not a success is a problem of the contract, including the ones no controller sees, and
 * the host's own errors stay the host's (LLD-admin §2.5, HLD-admin §3).
 */
class ErrorsTest {

    private static final String API = "/tandem-inbox/admin/v1";

    private final AdminWeb web = new AdminWeb();

    private static String type(Problems problem) {
        return Problems.BASE + problem.slug();
    }

    @Test
    void anUnknownPathUnderTheApiIsANotFoundProblem() {
        web.run(mvc -> mvc.perform(get(API + "/nothing/here"))
                .andExpect(status().isNotFound())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value(type(Problems.NOT_FOUND)))
                .andExpect(jsonPath("$.status").value(404)));
    }

    @Test
    void aMethodThePathDoesNotDefineIsAProblemWithAllow() {
        web.run(mvc -> {
            mvc.perform(delete(API + "/marks/aggregate"))
                    .andExpect(status().isMethodNotAllowed())
                    .andExpect(header().string("Allow", org.hamcrest.Matchers.containsString("GET")))
                    .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                    .andExpect(jsonPath("$.type").value(type(Problems.METHOD_NOT_ALLOWED)));
            mvc.perform(get(API + "/marks/skip"))
                    .andExpect(status().isMethodNotAllowed())
                    .andExpect(header().string("Allow", org.hamcrest.Matchers.containsString("POST")));
        });
    }

    @Test
    void aBodyThatIsNotJsonIsAnUnsupportedMediaTypeProblem() {
        web.run(mvc -> mvc.perform(post(API + "/marks/skip").contentType(MediaType.TEXT_PLAIN).content("skip it"))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.type").value(type(Problems.UNSUPPORTED_MEDIA_TYPE)))
                .andExpect(conformsToTheContract()));
    }

    @Test
    void anUnreadableBodyIsAnInvalidParameter() {
        web.run(mvc -> {
            mvc.perform(post(API + "/marks/skip").contentType(MediaType.APPLICATION_JSON).content("{not json"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.type").value(type(Problems.INVALID_PARAMETER)))
                    .andExpect(conformsToTheContract());
            mvc.perform(post(API + "/marks/skip").contentType(MediaType.APPLICATION_JSON))
                    .andExpect(status().isBadRequest())
                    .andExpect(conformsToTheContract());
        });
    }

    @Test
    void anAcceptNothingSatisfiesIsANotAcceptableProblem() {
        web.transactions.run(() -> web.store.advance("billing",
                InboxEvent.of("/orders", 1, "order-7", "orders", new Position(0, 1)), 3));
        web.run(mvc -> mvc.perform(get(API + "/marks/aggregate").param("consumer", "billing")
                        .param("source", "/orders").param("stream", "orders").param("aggregateId", "order-7")
                        .accept(MediaType.TEXT_PLAIN))
                .andExpect(status().isNotAcceptable())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value(type(Problems.NOT_ACCEPTABLE))));
    }

    @Test
    void aProblemIsSentWhateverTheAcceptHeader() {
        web.run(mvc -> mvc.perform(get(API + "/marks/aggregate").accept(MediaType.TEXT_HTML))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON)));
    }

    @Test
    void anUnexpectedFailureSaysNothingOfIt() {
        web.runner(new Failing())
                .run(AdminWeb.mvc(mvc -> mvc.perform(get(API + "/operations").param("consumer", "billing"))
                        .andExpect(status().isInternalServerError())
                        .andExpect(jsonPath("$.type").value(type(Problems.INTERNAL_ERROR)))
                        .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.not(
                                org.hamcrest.Matchers.containsString("secret"))))
                        .andExpect(conformsToTheContract())));
    }

    @Test
    void GIVEN_a_store_that_refuses_a_source_WHEN_it_is_named_in_a_request_THEN_the_problem_is_the_request_s() {
        web.runner(new Refusing()).run(AdminWeb.mvc(mvc -> {
            mvc.perform(get(API + "/marks/aggregate").param("consumer", "billing").param("source", "/orders")
                            .param("stream", "orders").param("aggregateId", "order-7"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.type").value(type(Problems.INVALID_PARAMETER)))
                    .andExpect(jsonPath("$.detail").value(Refusing.REFUSAL))
                    .andExpect(conformsToTheContract());
            mvc.perform(post(API + "/marks/skip").contentType(MediaType.APPLICATION_JSON).content("""
                            {"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
                             "eventId":4,"reason":"poison"}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value(Refusing.REFUSAL))
                    .andExpect(conformsToTheContract());
            mvc.perform(post(API + "/marks/reset").contentType(MediaType.APPLICATION_JSON).content("""
                            {"consumer":"billing","source":"/orders","fromId":2,"reason":"bug","dryRun":true}"""))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value(Refusing.REFUSAL))
                    .andExpect(conformsToTheContract());
        }));
    }

    @Test
    void GIVEN_a_request_without_a_source_WHEN_an_argument_is_refused_THEN_it_stays_an_unexpected_failure() {
        web.runner(new Refusing())
                .run(AdminWeb.mvc(mvc -> mvc.perform(get(API + "/operations").param("consumer", "billing"))
                        .andExpect(status().isInternalServerError())
                        .andExpect(jsonPath("$.type").value(type(Problems.INTERNAL_ERROR)))));
    }

    @Test
    void theHostKeepsItsOwnErrorsAndPaths() {
        web.runner().withBean(AdminWeb.HostController.class)
                .run(AdminWeb.mvc(mvc -> {
                    Throwable failure = org.assertj.core.api.Assertions.catchThrowable(
                            () -> mvc.perform(get("/host/fail")));
                    assertThat(failure).hasRootCauseInstanceOf(IllegalArgumentException.class);
                    mvc.perform(get("/host/unknown")).andExpect(status().isNotFound())
                            .andExpect(content().string(""));
                }));
    }

    /** An {@code InboxAdmin} whose reads fail with a message the response must not carry. */
    static final class Failing extends AdminWebDelegate {
        @Override
        public java.util.List<com.codingful.tandem.inbox.core.Operation> operations(String consumer, long beforeId,
                int limit) {
            throw new IllegalStateException("secret internals");
        }
    }

    /** An {@code InboxAdmin} whose store cannot hold the source it is given. */
    static final class Refusing extends AdminWebDelegate {
        static final String REFUSAL = "source has a character this store cannot hold";

        @Override
        public java.util.Optional<com.codingful.tandem.inbox.core.Mark> mark(String consumer,
                com.codingful.tandem.inbox.core.MarkKey key) {
            throw new IllegalArgumentException(REFUSAL);
        }

        @Override
        public com.codingful.tandem.inbox.core.Mark skip(String consumer, com.codingful.tandem.inbox.core.MarkKey key,
                long id, com.codingful.tandem.inbox.core.Audit audit) {
            throw new IllegalArgumentException(REFUSAL);
        }

        @Override
        public java.util.Optional<java.time.Instant> lastWrite(com.codingful.tandem.inbox.core.MarkSelector selector) {
            throw new IllegalArgumentException(REFUSAL);
        }

        @Override
        public java.util.List<com.codingful.tandem.inbox.core.Operation> operations(String consumer, long beforeId,
                int limit) {
            throw new IllegalArgumentException("not about the request");
        }
    }
}
