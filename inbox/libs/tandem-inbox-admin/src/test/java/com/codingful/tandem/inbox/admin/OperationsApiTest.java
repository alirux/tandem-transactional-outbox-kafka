package com.codingful.tandem.inbox.admin;

import static com.codingful.tandem.inbox.admin.OpenApiConformance.conformsToTheContract;
import static org.hamcrest.Matchers.contains;
import static com.codingful.tandem.inbox.admin.Req.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import org.junit.jupiter.api.Test;

/** {@code listOperations}: the audit trail, newest first, by cursor (LLD-admin §2.4, §3.4). */
class OperationsApiTest {

    private static final String OPERATIONS = "/tandem-inbox/admin/v1/operations";
    private static final MarkKey KEY = new MarkKey("/orders", "orders", "order-7");
    private static final Audit AUDIT = new Audit("alice", "INC-7");

    private final AdminWeb web = new AdminWeb();

    private void operate() {
        web.transactions.run(() -> {
            web.admin.skip("billing", KEY, 5, AUDIT);
            web.admin.skip("billing", KEY, 6, AUDIT);
            web.admin.reset(MarkSelector.stream("billing", "/orders", "orders"), 3, AUDIT);
            web.admin.skip("shipping", KEY, 1, AUDIT);
        });
    }

    @Test
    void listsTheOperationsOfOneConsumerNewestFirst() {
        operate();
        web.run(mvc -> mvc.perform(get(OPERATIONS).param("consumer", "billing"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[*].kind").value(contains("RESET", "SKIP", "SKIP")))
                .andExpect(jsonPath("$.items[0].stream").value("orders"))
                .andExpect(jsonPath("$.items[0].aggregateId").doesNotExist())
                .andExpect(jsonPath("$.items[0].eventId").value(3))
                .andExpect(jsonPath("$.items[2].eventId").value(5))
                .andExpect(jsonPath("$.items[2].markAfter").value(0))
                .andExpect(jsonPath("$.items[2].operator").value("alice"))
                .andExpect(jsonPath("$.nextCursor").doesNotExist())
                .andExpect(conformsToTheContract()));
    }

    @Test
    void pagesByCursorUntilTheLastPage() {
        operate();
        web.run(mvc -> {
            String body = mvc.perform(get(OPERATIONS).param("consumer", "billing").param("limit", "2"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.items.length()").value(2))
                    .andExpect(jsonPath("$.nextCursor").exists())
                    .andExpect(conformsToTheContract())
                    .andReturn().getResponse().getContentAsString();
            String cursor = com.jayway.jsonpath.JsonPath.read(body, "$.nextCursor");
            mvc.perform(get(OPERATIONS).param("consumer", "billing").param("limit", "2").param("cursor", cursor))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.items[*].kind").value(contains("SKIP")))
                    .andExpect(jsonPath("$.items[0].eventId").value(5))
                    .andExpect(jsonPath("$.items[0].markAfter").value(0))
                    .andExpect(jsonPath("$.nextCursor").doesNotExist())
                    .andExpect(conformsToTheContract());
        });
    }

    @Test
    void anEmptyTrailIsAnEmptyPage() {
        web.run(mvc -> mvc.perform(get(OPERATIONS).param("consumer", "billing"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty())
                .andExpect(conformsToTheContract()));
    }

    @Test
    void refusesALimitOutOfRangeAnUnknownCursorAndNoConsumer() {
        web.run(mvc -> {
            for (String limit : new String[] {"0", "501", "ten", "1.5"}) {
                mvc.perform(get(OPERATIONS).param("consumer", "billing").param("limit", limit))
                        .andExpect(status().isBadRequest())
                        .andExpect(conformsToTheContract());
            }
            for (String cursor : new String[] {"0", "-4", "abc"}) {
                mvc.perform(get(OPERATIONS).param("consumer", "billing").param("cursor", cursor))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.detail").value("cursor is not one this API returned"))
                        .andExpect(conformsToTheContract());
            }
            mvc.perform(get(OPERATIONS))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value("consumer is required"))
                    .andExpect(conformsToTheContract());
        });
    }
}
