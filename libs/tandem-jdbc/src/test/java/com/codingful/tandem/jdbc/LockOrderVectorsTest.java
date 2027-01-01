package com.codingful.tandem.jdbc;

import static com.codingful.tandem.test.reference.VectorFile.object;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.test.reference.VectorFile;
import com.codingful.tandem.test.reference.VectorMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Renders {@code schema/write-side/lock-order.json} (LLD-write-side-vectors §4.2). */
class LockOrderVectorsTest {

    private record Write(String aggregateId, boolean lockedWrite) {
    }

    @Test
    void GIVEN_batches_that_lock_aggregates_WHEN_the_locks_are_ordered_THEN_the_order_matches_the_vectors() {
        VectorFile file = VectorFile.of("lock-order.json", LockOrderVectorsTest.class, "test");
        add(file, "empty-batch");
        add(file, "no-locked-write", unlocked("order-2"), unlocked("order-1"));
        add(file, "one-locked-write", locked("order-1"));
        add(file, "descending-input", locked("order-3"), locked("order-2"), locked("order-1"));
        add(file, "repeated-aggregate-locked-once", locked("order-2"), locked("order-1"), locked("order-2"));
        add(file, "only-locked-writes-lock", locked("order-3"), unlocked("order-2"), locked("order-1"));
        add(file, "aggregate-locked-by-one-of-its-messages",
                unlocked("order-2"), locked("order-2"), locked("order-1"), unlocked("order-1"));
        add(file, "prefix-before-longer", locked("order-10"), locked("order-2"), locked("order-1"));
        add(file, "code-units-not-alphabetical", locked("é"), locked("a"), locked("Z"), locked("10"), locked("9"));
        // A character above U+FFFF starts with a surrogate, below U+E000 and U+FF21 in UTF-16 and above them in UTF-8.
        add(file, "utf-16-order-differs-from-byte-order", locked("Ａ"), locked("\uE000"), locked("😀"), locked("z"));

        file.assertMatches();
    }

    private static void add(VectorFile file, String name, Write... writes) {
        List<Map<String, Object>> inputs = new ArrayList<>();
        List<OutboxMessage> messages = new ArrayList<>();
        for (Write write : writes) {
            inputs.add(object("aggregate_id", write.aggregateId(), "locked_write", write.lockedWrite()));
            VectorMessage message = VectorMessage.order().aggregateId(write.aggregateId());
            messages.add((write.lockedWrite() ? message.lockedWrite() : message).build());
        }
        file.add(name, object("messages", inputs,
                "lock_order", List.copyOf(JdbcOutboxRepository.lockOrder(messages))));
    }

    private static Write locked(String aggregateId) {
        return new Write(aggregateId, true);
    }

    private static Write unlocked(String aggregateId) {
        return new Write(aggregateId, false);
    }
}
