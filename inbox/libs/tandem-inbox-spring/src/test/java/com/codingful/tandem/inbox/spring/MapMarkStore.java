package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** A {@link MarkStore} in a map: no transaction of its own, for tests of what surrounds the store. */
final class MapMarkStore implements MarkStore {

    private final Map<String, Mark> marks = new ConcurrentHashMap<>();

    @Override
    public Advance advance(String consumer, InboxEvent event, int window) {
        String key = consumer + "/" + event.key();
        Mark current = marks.get(key);
        if (current != null && current.mark() >= event.id()) {
            return Advance.notAdvanced(current);
        }
        marks.put(key, new Mark(event.id(), List.of(event.id()), List.of(), event.position(), Instant.now()));
        return Advance.ADVANCED;
    }

    @Override
    public Optional<Mark> find(String consumer, MarkKey key) {
        return Optional.ofNullable(marks.get(consumer + "/" + key));
    }
}
