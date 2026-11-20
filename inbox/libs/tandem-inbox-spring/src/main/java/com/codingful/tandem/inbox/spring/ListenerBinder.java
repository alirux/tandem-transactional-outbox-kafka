package com.codingful.tandem.inbox.spring;

import java.lang.reflect.Method;
import java.util.Optional;

/**
 * What a transport tells the annotation tier about a listener method (LLD-spring §2.4): it recognises
 * the methods of its own listener annotation and reads the record from their arguments, so
 * {@link TransactionalInbox} stays neutral to the transport.
 *
 * <p><b>SPI:</b> a transport module implements this interface and Tandem Inbox calls it. A method added in
 * a minor version is always {@code default} (HLD-api-stability §2).
 */
public interface ListenerBinder {

    /**
     * Called at startup, and once per method.
     *
     * @param method      the {@code @TransactionalInbox} method
     * @param targetClass the class of the bean the method belongs to, after unwrapping any proxy
     * @return the binding, or empty when the method is not a listener of this transport
     * @throws IllegalStateException when the transport recognises the method but refuses it; the message
     *         says why
     */
    Optional<ListenerBinding> bind(Method method, Class<?> targetClass);
}
