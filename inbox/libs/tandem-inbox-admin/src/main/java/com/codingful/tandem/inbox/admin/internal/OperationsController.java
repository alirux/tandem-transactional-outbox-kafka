package com.codingful.tandem.inbox.admin.internal;

import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import java.util.List;
import java.util.Objects;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * The audit trail (the {@code Operations} tag of the contract, LLD-admin §2.4, §3.4): {@code listOperations},
 * newest first, by cursor. The cursor is the decimal id of the last operation of the previous page.
 */
@RestController
@RequestMapping("${tandem.inbox.admin.base-path:" + AdminEnabled.DEFAULT_BASE_PATH + "}/v1/operations")
public class OperationsController {

    /** The page size by default. */
    static final int DEFAULT_LIMIT = 50;

    /** The largest page of the contract; the Java API allows more, so the extra row always fits. */
    static final int MAX_LIMIT = 500;

    private final InboxAdmin admin;
    private final AdminTransactions transactions;

    /**
     * @param admin        the operations on the marks
     * @param transactions the transactions they run in
     */
    public OperationsController(InboxAdmin admin, AdminTransactions transactions) {
        this.admin = Objects.requireNonNull(admin, "admin");
        this.transactions = Objects.requireNonNull(transactions, "transactions");
    }

    @GetMapping
    Wire.OperationPage listOperations(@RequestParam(name = "consumer", required = false) String consumer,
            @RequestParam(name = "limit", required = false) String limit,
            @RequestParam(name = "cursor", required = false) String cursor) {
        String c = Requests.name("consumer", consumer);
        int size = limit(limit);
        long beforeId = cursor(cursor);
        List<Operation> read = transactions.read(() -> admin.operations(c, beforeId, size + 1));
        boolean more = read.size() > size;
        List<Operation> page = more ? read.subList(0, size) : read;
        String next = more ? Long.toString(page.get(page.size() - 1).id()) : null;
        return new Wire.OperationPage(page.stream().map(Wire.OperationView::of).toList(), next);
    }

    private static int limit(String limit) {
        if (limit == null) {
            return DEFAULT_LIMIT;
        }
        long value = parse(limit);
        if (value < 1 || value > MAX_LIMIT) {
            throw AdminException.invalid("limit must be an integer from 1 to " + MAX_LIMIT);
        }
        return (int) value;
    }

    private static long cursor(String cursor) {
        if (cursor == null) {
            return Long.MAX_VALUE;
        }
        long value = parse(cursor);
        if (value < 1) {
            throw AdminException.invalid("cursor is not one this API returned");
        }
        return value;
    }

    /** The decimal value, or 0 when the text is not one: below every accepted value. */
    private static long parse(String text) {
        try {
            return Long.parseLong(text.strip());
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
