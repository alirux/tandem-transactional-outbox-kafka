package com.codingful.tandem.inbox.jdbc;

import org.junit.jupiter.api.Test;

/** {@link AbstractConditionalWriteLoadIT} on PostgreSQL, on both forms of the write (docs/HLD-data-model.md §5). */
class ConditionalWriteLoadIT extends AbstractConditionalWriteLoadIT {

    ConditionalWriteLoadIT() {
        super(new PostgresDatabase());
    }

    @Test
    void GIVEN_the_guarded_form_WHEN_many_consumers_race_THEN_every_effect_is_applied_once_and_in_order()
            throws Exception {
        assertEveryEffectIsAppliedOnceAndInOrder(
                connection -> new JdbcMarkStore(new FixedConnection(connection), JdbcMarkStore.Form.GUARDED));
    }
}
