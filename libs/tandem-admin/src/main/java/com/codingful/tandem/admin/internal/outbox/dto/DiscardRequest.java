package com.codingful.tandem.admin.internal.outbox.dto;

/**
 * Wire representation of the OpenAPI {@code DiscardRequest} schema ({@code POST /outbox/messages/{id}/discard}).
 *
 * <p>{@code acknowledgeOrderingBreak} is boxed because Jackson 3 refuses an absent primitive before the
 * use case can answer with the problem the contract names; it is never {@code null} once read.
 */
public record DiscardRequest(Boolean acknowledgeOrderingBreak, String reason) {

    public DiscardRequest {
        acknowledgeOrderingBreak = Boolean.TRUE.equals(acknowledgeOrderingBreak);
    }
}
