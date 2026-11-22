package com.codingful.tandem.inbox.admin;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** An {@link InboxAdmin} that has no marks; tests override the method whose failure they need. */
class AdminWebDelegate implements InboxAdmin {

    @Override
    public Optional<Mark> mark(String consumer, MarkKey key) {
        return Optional.empty();
    }

    @Override
    public Mark skip(String consumer, MarkKey key, long id, Audit audit) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long reset(MarkSelector selector, long fromId, Audit audit) {
        return 0;
    }

    @Override
    public long resetDryRun(MarkSelector selector, long fromId) {
        return 0;
    }

    @Override
    public long deleteMarks(String consumer, Audit audit) {
        return 0;
    }

    @Override
    public long deleteMarksDryRun(String consumer) {
        return 0;
    }

    @Override
    public List<Operation> operations(String consumer, long beforeId, int limit) {
        return List.of();
    }

    @Override
    public Optional<Instant> lastWrite(MarkSelector selector) {
        return Optional.empty();
    }

    @Override
    public Optional<Instant> lastWrite(String consumer) {
        return Optional.empty();
    }

    @Override
    public MarkSummary summary(String consumer) {
        return MarkSummary.of(consumer, Instant.EPOCH, List.of());
    }
}
