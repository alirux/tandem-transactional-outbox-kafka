package com.codingful.tandem.jdbc;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Set;

/** The built-in {@link FailureHandler} (LLD-failure-handler §2.4): discards the message faults of the listed types. */
final class DiscardMessageFaults implements FailureHandler {

    private final Set<String> aggregateTypes;

    DiscardMessageFaults(Collection<String> aggregateTypes) {
        Set<String> types = new LinkedHashSet<>();
        for (String type : aggregateTypes) {
            if (type == null || type.isBlank()) {
                throw new IllegalArgumentException("An aggregate type to discard must not be blank");
            }
            types.add(type);
        }
        this.aggregateTypes = Set.copyOf(types);
    }

    @Override
    public FailureDecision onFailure(FailedDelivery failure) {
        if (!failure.isMessageFault() || !aggregateTypes.contains(failure.record().aggregateType())) {
            return FailureDecision.block();
        }
        // Only the type: the message may quote the payload, and the reason reaches the Admin API.
        Throwable cause = failure.error().getCause();
        Throwable named = cause == null ? failure.error() : cause;
        return FailureDecision.discard("The message itself cannot be delivered: " + named.getClass().getName());
    }
}
