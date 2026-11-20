package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.port.MarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.Advisor;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.ResourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.ReflectionUtils;

/**
 * The startup checks of LLD-spring §2.8, run when every singleton exists: a {@link TransactionalInbox}
 * method that would be bypassed in silence or cannot be bound fails the context, and so does a missing or
 * old schema.
 */
final class TransactionalInboxValidator implements SmartInitializingSingleton {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.spring");

    private final ConfigurableListableBeanFactory beanFactory;
    private final TransactionalInboxAdvisor advisor;
    private final ObjectProvider<MarkStore> store;
    private final ObjectProvider<DataSource> dataSource;
    private final ObjectProvider<PlatformTransactionManager> transactionManagers;

    TransactionalInboxValidator(ConfigurableListableBeanFactory beanFactory, TransactionalInboxAdvisor advisor,
            ObjectProvider<MarkStore> store, ObjectProvider<DataSource> dataSource,
            ObjectProvider<PlatformTransactionManager> transactionManagers) {
        this.beanFactory = beanFactory;
        this.advisor = advisor;
        this.store = store;
        this.dataSource = dataSource;
        this.transactionManagers = transactionManagers;
    }

    @Override
    public void afterSingletonsInstantiated() {
        for (String name : beanFactory.getBeanDefinitionNames()) {
            Object bean = beanFactory.containsSingleton(name) ? beanFactory.getSingleton(name) : null;
            if (bean == null || bean instanceof FactoryBean) {
                continue;
            }
            Class<?> target = AopUtils.getTargetClass(bean);
            for (Method method : ReflectionUtils.getUniqueDeclaredMethods(target)) {
                if (!method.isSynthetic() && AnnotatedElementUtils.hasAnnotation(method, TransactionalInbox.class)) {
                    check(name, bean, target, method);
                }
            }
        }
        checkSchema();
    }

    private void check(String name, Object bean, Class<?> target, Method method) {
        String where = "bean '" + name + "', method " + target.getName() + "." + method.getName();
        int modifiers = method.getModifiers();
        if (Modifier.isPrivate(modifiers) || Modifier.isStatic(modifiers) || Modifier.isFinal(modifiers)) {
            throw new IllegalStateException(where + ": a @TransactionalInbox method must not be private, static"
                    + " or final, or the inbox would be bypassed in silence");
        }
        if (method.getReturnType().isPrimitive() && method.getReturnType() != void.class) {
            throw new IllegalStateException(where + ": a @TransactionalInbox method returns void or a reference"
                    + " type, not " + method.getReturnType().getName() + ": a duplicate returns null");
        }
        List<Advisor> chain = bean instanceof Advised advised && AopUtils.isAopProxy(bean)
                ? List.of(advised.getAdvisors()) : List.of();
        int ours = indexOfInbox(chain);
        if (ours < 0) {
            throw new IllegalStateException(where + ": the bean is not proxied with the @TransactionalInbox"
                    + " advisor (a final class, or a bean Spring does not proxy?): the inbox would be bypassed in"
                    + " silence");
        }
        int transaction = indexOfTransaction(chain);
        if (transaction < 0 || transaction > ours) {
            throw new IllegalStateException(where + ": the transaction advisor is not before the"
                    + " @TransactionalInbox advisor in the proxy's chain (is transaction management enabled?):"
                    + " the inbox would run outside the transaction");
        }
        try {
            advisor.resolve(method, target);
        } catch (RuntimeException e) {
            throw new IllegalStateException(where + ": " + e.getMessage(), e);
        }
    }

    private static int indexOfInbox(List<Advisor> chain) {
        for (int i = 0; i < chain.size(); i++) {
            if (chain.get(i) instanceof TransactionalInboxAdvisor) {
                return i;
            }
        }
        return -1;
    }

    private static int indexOfTransaction(List<Advisor> chain) {
        for (int i = 0; i < chain.size(); i++) {
            if (chain.get(i).getAdvice() instanceof TransactionInterceptor) {
                return i;
            }
        }
        return -1;
    }

    /** The schema check of {@link JdbcMarkStore#checkSchema()}, in a transaction of the DataSource's manager. */
    private void checkSchema() {
        if (!(store.getIfAvailable() instanceof JdbcMarkStore jdbc)) {
            return;
        }
        PlatformTransactionManager manager = transactionManager();
        if (manager == null) {
            LOG.debug("no transaction manager for the DataSource: the schema is checked on the first use");
            return;
        }
        try {
            new TransactionTemplate(manager).executeWithoutResult(status -> jdbc.checkSchema());
        } catch (TransactionException | DataAccessException | MarkStoreException e) {
            LOG.warn("the Tandem Inbox schema could not be checked at startup, it is checked on the first use: {}",
                    e.toString());
        }
    }

    private PlatformTransactionManager transactionManager() {
        DataSource source = dataSource.getIfUnique();
        for (PlatformTransactionManager manager : transactionManagers.orderedStream().toList()) {
            if (manager instanceof ResourceTransactionManager resource && resource.getResourceFactory() == source) {
                return manager;
            }
        }
        return transactionManagers.getIfUnique();
    }
}
