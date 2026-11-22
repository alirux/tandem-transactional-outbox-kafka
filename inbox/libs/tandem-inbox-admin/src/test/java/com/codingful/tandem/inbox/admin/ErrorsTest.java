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
}
