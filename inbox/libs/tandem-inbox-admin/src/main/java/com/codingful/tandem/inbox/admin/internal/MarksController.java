package com.codingful.tandem.inbox.admin.internal;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import java.security.Principal;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * The operations on the marks (the {@code Marks} tag of the contract, LLD-admin §2.4): {@code getMark},
 * {@code getMarksSummary}, {@code skipEvent}, {@code resetMarks}, {@code deleteMarks}, each over {@link InboxAdmin} in a transaction of its
 * own. The values are checked before any transaction; the operator is the authenticated principal.
 */
@RestController
@RequestMapping("${tandem.inbox.admin.base-path:" + AdminEnabled.DEFAULT_BASE_PATH + "}/v1/marks")
public class MarksController {

    private final InboxAdmin admin;
    private final AdminTransactions transactions;

    /**
     * @param admin        the operations on the marks
     * @param transactions the transactions they run in
     */
    public MarksController(InboxAdmin admin, AdminTransactions transactions) {
        this.admin = Objects.requireNonNull(admin, "admin");
        this.transactions = Objects.requireNonNull(transactions, "transactions");
    }

    @GetMapping("/aggregate")
    Wire.MarkView getMark(@RequestParam(name = "consumer", required = false) String consumer,
            @RequestParam(name = "source", required = false) String source,
            @RequestParam(name = "stream", required = false) String stream,
            @RequestParam(name = "aggregateId", required = false) String aggregateId) {
        String c = Requests.name("consumer", consumer);
        MarkKey key = new MarkKey(Requests.name("source", source), Requests.name("stream", stream),
                Requests.name("aggregateId", aggregateId));
        Optional<Mark> mark = transactions.read(() -> Requests.onKeys(() -> admin.mark(c, key)));
        return mark.map(m -> Wire.MarkView.of(c, key, m)).orElseThrow(() -> new AdminException(Problems.NOT_FOUND,
                "No mark for this aggregate and consumer name"));
    }

    @GetMapping("/summary")
    Wire.MarksSummary getMarksSummary(@RequestParam(name = "consumer", required = false) String consumer) {
        String c = Requests.name("consumer", consumer);
        return transactions.read(() -> {
            MarkSummary summary = admin.summary(c);
            List<Operation> latest = admin.operations(c, Long.MAX_VALUE, 1);
            return Wire.MarksSummary.of(summary, latest.isEmpty() ? null : latest.get(0));
        });
    }

    @PostMapping("/skip")
    Wire.MarkView skipEvent(@RequestBody Wire.SkipRequest request, Principal principal) {
        String consumer = Requests.name("consumer", request.consumer());
        MarkKey key = new MarkKey(Requests.name("source", request.source()), Requests.name("stream", request.stream()),
                Requests.name("aggregateId", request.aggregateId()));
        long eventId = Requests.required("eventId", request.eventId());
        Audit audit = Requests.audit(principal, request.reason());
        Mark after = transactions.write(
                () -> Requests.onKeys(() -> admin.skip(consumer, key, eventId, audit)));
        return Wire.MarkView.of(consumer, key, after);
    }

    @PostMapping("/reset")
    Wire.MarksResult resetMarks(@RequestBody Wire.ResetRequest request, Principal principal) {
        String consumer = Requests.name("consumer", request.consumer());
        String source = Requests.name("source", request.source());
        String stream = Requests.optionalName("stream", request.stream());
        String aggregateId = Requests.optionalName("aggregateId", request.aggregateId());
        if (aggregateId != null && stream == null) {
            throw AdminException.invalid("aggregateId needs stream");
        }
        long fromId = Requests.required("fromId", request.fromId());
        if (fromId == Long.MIN_VALUE) {
            throw AdminException.invalid("fromId must be above " + Long.MIN_VALUE);
        }
        Audit audit = Requests.audit(principal, request.reason());
        boolean dryRun = Requests.dryRunOrAcknowledged(request.dryRun(), request.acknowledgeConsumerStopped());
        MarkSelector selector = new MarkSelector(consumer, source, stream, aggregateId);
        return transactions.write(() -> Requests.onKeys(() -> {
            Optional<Instant> lastWrite = admin.lastWrite(selector);
            long marks = dryRun ? admin.resetDryRun(selector, fromId) : admin.reset(selector, fromId, audit);
            return new Wire.MarksResult(dryRun, marks, Wire.time(lastWrite.orElse(null)));
        }));
    }

    @PostMapping("/delete")
    Wire.MarksResult deleteMarks(@RequestBody Wire.DeleteRequest request, Principal principal) {
        String consumer = Requests.name("consumer", request.consumer());
        Audit audit = Requests.audit(principal, request.reason());
        boolean dryRun = Requests.dryRunOrAcknowledged(request.dryRun(), request.acknowledgeConsumerStopped());
        return transactions.write(() -> {
            Optional<Instant> lastWrite = admin.lastWrite(consumer);
            long marks = dryRun ? admin.deleteMarksDryRun(consumer) : admin.deleteMarks(consumer, audit);
            return new Wire.MarksResult(dryRun, marks, Wire.time(lastWrite.orElse(null)));
        });
    }
}
