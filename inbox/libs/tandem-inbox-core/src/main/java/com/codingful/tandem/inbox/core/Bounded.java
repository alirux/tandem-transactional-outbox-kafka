package com.codingful.tandem.inbox.core;

import java.util.Objects;

/** The bound of a {@code VARCHAR(255)} key column, in code points (LLD-core §2). */
final class Bounded {

    static final int MAX_CODE_POINTS = 255;

    private Bounded() {
    }

    static String require(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        if (value.codePointCount(0, value.length()) > MAX_CODE_POINTS) {
            throw new IllegalArgumentException(name + " exceeds " + MAX_CODE_POINTS + " characters");
        }
        return value;
    }
}
