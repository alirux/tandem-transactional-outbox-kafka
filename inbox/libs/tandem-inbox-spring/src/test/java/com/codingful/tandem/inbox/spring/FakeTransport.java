package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.Position;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** A transport of the tests: {@link Listens} marks its listener methods, a name starting with "refused" is refused. */
final class FakeTransport implements ListenerBinder {

    /** The listener annotation of the fake transport. */
    @Retention(RetentionPolicy.RUNTIME)
    @interface Listens {
    }

    /**
     * A record: its aggregate, its {@code ce_id} ({@code null} for a record that cannot be read) and its
     * offset, which is the id unless given.
     */
    record Msg(String aggregate, Long id, long offset) {
        Msg(String aggregate, Long id) {
            this(aggregate, id, id == null ? 0 : id);
        }
    }

    @Override
    public Optional<ListenerBinding> bind(Method method, Class<?> targetClass) {
        if (!method.isAnnotationPresent(Listens.class)) {
            return Optional.empty();
        }
        if (method.getName().startsWith("refused")) {
            throw new IllegalStateException("the fake transport refuses this listener");
        }
        return Optional.of(new ListenerBinding() {
            @Override
            public String consumer() {
                return "fake-group";
            }

            @Override
            public Delivery delivery(Object[] arguments, String stream) {
                Msg msg = (Msg) arguments[0];
                Map<String, String> headers = new HashMap<>();
                headers.put("ce_source", "src");
                headers.put("ce_subject", msg.aggregate());
                if (msg.id() != null) {
                    headers.put("ce_id", msg.id().toString());
                }
                return new Delivery(stream == null ? "orders" : stream, msg.aggregate(), headers,
                        new Position(0, msg.offset()));
            }
        });
    }
}
