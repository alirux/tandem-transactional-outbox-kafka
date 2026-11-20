package com.codingful.tandem.inbox.spring;

import java.lang.reflect.Method;
import java.util.Objects;
import org.aopalliance.aop.Advice;
import org.springframework.aop.Pointcut;
import org.springframework.aop.support.AbstractPointcutAdvisor;
import org.springframework.aop.support.annotation.AnnotationMatchingPointcut;
import org.springframework.core.Ordered;

/**
 * The advisor of {@link TransactionalInbox} (LLD-spring §2.5): an annotation pointcut and the
 * {@link TransactionalInboxInterceptor}. Registered with role infrastructure, so it needs no AspectJ. Its
 * order is the lowest precedence and it is registered after the transaction advisor, which puts it inside.
 */
final class TransactionalInboxAdvisor extends AbstractPointcutAdvisor {

    private static final long serialVersionUID = 1L;

    private final transient Pointcut pointcut = new AnnotationMatchingPointcut(null, TransactionalInbox.class, true);
    private final transient TransactionalInboxInterceptor interceptor;

    TransactionalInboxAdvisor(TransactionalInboxInterceptor interceptor) {
        this.interceptor = Objects.requireNonNull(interceptor, "interceptor");
        setOrder(Ordered.LOWEST_PRECEDENCE);
    }

    @Override
    public Pointcut getPointcut() {
        return pointcut;
    }

    @Override
    public Advice getAdvice() {
        return interceptor;
    }

    TransactionalInboxInterceptor.Resolved resolve(Method method, Class<?> targetClass) {
        return interceptor.resolve(method, targetClass);
    }
}
