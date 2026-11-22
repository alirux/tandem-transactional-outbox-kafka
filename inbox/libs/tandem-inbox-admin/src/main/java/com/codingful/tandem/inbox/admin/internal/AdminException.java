package com.codingful.tandem.inbox.admin.internal;

import java.util.Objects;

/**
 * A request the Admin API answers with a problem of its own (LLD-admin §2.5): its message is the problem's
 * detail, so it names the request's values only, never stored data.
 */
public final class AdminException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final transient Problems problem;

    /**
     * @param problem the problem type
     * @param detail  the detail returned to the caller
     */
    public AdminException(Problems problem, String detail) {
        super(detail, null, false, false);
        this.problem = Objects.requireNonNull(problem, "problem");
    }

    /** @return the problem type */
    public Problems problem() {
        return problem;
    }

    static AdminException invalid(String detail) {
        return new AdminException(Problems.INVALID_PARAMETER, detail);
    }
}
