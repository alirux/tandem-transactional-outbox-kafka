package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.InboxHandlerException;
import com.codingful.tandem.inbox.core.OrderViolationPolicy;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;
import org.springframework.transaction.NoTransactionException;
import org.springframework.transaction.interceptor.TransactionAspectSupport;

/**
 * The advice of {@link TransactionalInbox} (LLD-spring §2.5). It runs inside the transaction interceptor
 * and resolves everything it needs lazily, so that its advisor can be created early.
 */
final class TransactionalInboxInterceptor implements MethodInterceptor {

    /** What a method resolves to, once: its binding and the annotation's choices. */
    record Resolved(ListenerBinding binding, String consumer, String stream, OrderViolationPolicy policy) {
    }

    private final ObjectProvider<Inboxes> inboxes;
    private final ObjectProvider<EnvelopeReader> reader;
    private final ObjectProvider<ListenerBinder> binders;
    private final Environment environment;
    private final JoinedTransactionNotice notice;
    private final Map<Method, Resolved> resolved = new ConcurrentHashMap<>();

    TransactionalInboxInterceptor(ObjectProvider<Inboxes> inboxes, ObjectProvider<EnvelopeReader> reader,
            ObjectProvider<ListenerBinder> binders, Environment environment,
            ObjectProvider<SpringTransactions> transactions) {
        this.inboxes = inboxes;
        this.reader = reader;
        this.binders = binders;
        this.environment = environment;
        this.notice = new JoinedTransactionNotice(transactions);
    }

    /** Resolves, once per method, what the annotation and the transport say; the validator uses it too. */
    Resolved resolve(Method method, Class<?> targetClass) {
        Method specific = AopUtils.getMostSpecificMethod(method, targetClass);
        Resolved found = resolved.get(specific);
        if (found != null) {
            return found;
        }
        TransactionalInbox annotation = AnnotatedElementUtils.findMergedAnnotation(specific, TransactionalInbox.class);
        if (annotation == null) {
            throw new IllegalStateException("not annotated with @TransactionalInbox: " + specific);
        }
        ListenerBinding binding = binders.orderedStream()
                .map(binder -> binder.bind(specific, targetClass))
                .flatMap(java.util.Optional::stream)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("no ListenerBinder recognises the method (is the"
                        + " transport's module on the classpath, and the method a listener?): " + specific));
        Resolved created = new Resolved(binding, placeholders(annotation.consumer()),
                placeholders(annotation.stream()), policy(annotation.orderViolationPolicy()));
        resolved.put(specific, created);
        return created;
    }

    private String placeholders(String text) {
        return text.isEmpty() ? null : environment.resolveRequiredPlaceholders(text);
    }

    private static OrderViolationPolicy policy(TransactionalInbox.Policy policy) {
        return switch (policy) {
            case DEFAULT -> null;
            case DISCARD -> OrderViolationPolicy.DISCARD;
            case FAIL -> OrderViolationPolicy.FAIL;
        };
    }

    @Override
    public Object invoke(MethodInvocation invocation) throws Throwable {
        Resolved method = resolve(invocation.getMethod(), AopUtils.getTargetClass(invocation.getThis()));
        String consumer = method.consumer() != null ? method.consumer() : method.binding().consumer();
        Delivery delivery = method.binding().delivery(invocation.getArguments(), method.stream());
        InboxEvent event;
        try {
            event = reader.getObject().read(delivery);
        } catch (EnvelopeException e) {
            markRollbackOnly();
            throw e;
        }
        notice.check(invocation.getMethod());
        Inboxes all = inboxes.getObject();
        Object[] result = new Object[1];
        try {
            Outcome outcome = (method.policy() == null ? all.named(consumer) : all.named(consumer, method.policy()))
                    .apply(event, () -> {
                        try {
                            result[0] = invocation.proceed();
                        } catch (Exception | Error e) {
                            throw e;
                        } catch (Throwable t) {
                            throw new IllegalStateException(t);
                        }
                    });
            return outcome == Outcome.APPLIED ? result[0] : null;
        } catch (InboxHandlerException e) {
            markRollbackOnly();
            throw e.getCause();
        } catch (Throwable t) {
            markRollbackOnly();
            throw t;
        }
    }

    /**
     * So that the transaction interceptor rolls back without a second exception, checked exceptions
     * included. A caller's own transaction (no interceptor around) is left to the synchronization of
     * {@link SpringTransactions}.
     */
    private static void markRollbackOnly() {
        try {
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
        } catch (NoTransactionException ignored) {
            // no transaction interceptor in the chain: SpringTransactions made the commit fail instead
        }
    }
}
