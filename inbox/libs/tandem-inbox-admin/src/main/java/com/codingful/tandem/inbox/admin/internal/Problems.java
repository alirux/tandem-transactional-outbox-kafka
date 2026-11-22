package com.codingful.tandem.inbox.admin.internal;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * The problem types of the Admin API (LLD-admin §2.5): {@code type} is always
 * {@code https://tandem.codingful.com/inbox/problems/{slug}}, the slug a frozen identifier with a page in the
 * site section; the detail is always present. Sent as {@code application/problem+json}.
 */
public enum Problems {

    /** A value of the request: a parameter, a field, an unreadable body. */
    INVALID_PARAMETER(HttpStatus.BAD_REQUEST, "invalid-parameter", "Invalid request parameter"),

    /** A reset or a delete, not a dry run, that does not state the consumer is stopped. */
    CONSUMER_STOP_NOT_ACKNOWLEDGED(HttpStatus.BAD_REQUEST, "consumer-stop-not-acknowledged",
            "The consumer must be stopped"),

    /** No mark, or no such path. */
    NOT_FOUND(HttpStatus.NOT_FOUND, "not-found", "Resource not found"),

    /** A method the path does not define. */
    METHOD_NOT_ALLOWED(HttpStatus.METHOD_NOT_ALLOWED, "method-not-allowed", "Method not allowed"),

    /** An {@code Accept} that admits no representation of the operation. */
    NOT_ACCEPTABLE(HttpStatus.NOT_ACCEPTABLE, "not-acceptable", "No acceptable representation"),

    /** A body that is not JSON. */
    UNSUPPORTED_MEDIA_TYPE(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "unsupported-media-type", "Unsupported media type"),

    /** Anything unexpected. */
    INTERNAL_ERROR(HttpStatus.INTERNAL_SERVER_ERROR, "internal-error", "Unexpected internal error"),

    /** The store of the marks failed. */
    STORE_UNAVAILABLE(HttpStatus.SERVICE_UNAVAILABLE, "store-unavailable", "The store of the marks is unavailable");

    /** Where the pages of the problem types are. */
    public static final String BASE = "https://tandem.codingful.com/inbox/problems/";

    private final HttpStatus status;
    private final String slug;
    private final String title;

    Problems(HttpStatus status, String slug, String title) {
        this.status = status;
        this.slug = slug;
        this.title = title;
    }

    /** @return the slug, frozen */
    public String slug() {
        return slug;
    }

    /** @return the HTTP status */
    public HttpStatus status() {
        return status;
    }

    /**
     * @param detail what happened, never {@code null}
     * @return the problem as a response
     */
    ResponseEntity<Wire.Problem> response(String detail) {
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(body(detail));
    }

    Wire.Problem body(String detail) {
        return new Wire.Problem(BASE + slug, title, status.value(), detail);
    }

    /** @return the problem as JSON text, for a resolver that writes without a binding; fixed text only */
    String json(String detail) {
        return "{\"type\":\"" + BASE + slug + "\",\"title\":\"" + title + "\",\"status\":" + status.value()
                + ",\"detail\":\"" + detail + "\"}";
    }
}
