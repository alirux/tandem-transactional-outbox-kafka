package com.codingful.tandem.inbox.admin.internal;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * The one reading of the switch of the Admin API (LLD-admin §2.3): served only when
 * {@code tandem.inbox.admin.enabled} is the text {@code true}, ignoring case and surrounding blanks. Any other
 * value, {@code yes} and {@code 1} included, leaves it off: it is an open surface that writes the marks. Every
 * class that needs to know whether the API is served asks {@link #isEnabled(Environment)}.
 */
public final class AdminEnabled implements Condition {

    /** The switch. */
    public static final String PROPERTY = "tandem.inbox.admin.enabled";

    /** The property of the base path. */
    public static final String BASE_PATH_PROPERTY = "tandem.inbox.admin.base-path";

    /** The base path by default; the operations are under it, after {@code /v1}. */
    public static final String DEFAULT_BASE_PATH = "/tandem-inbox/admin";

    /** Instantiated by Spring for {@code @Conditional}. */
    public AdminEnabled() {
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        return isEnabled(context.getEnvironment());
    }

    /**
     * @param environment the application's environment
     * @return whether the Admin API is served
     */
    public static boolean isEnabled(Environment environment) {
        String value = environment.getProperty(PROPERTY);
        return value != null && value.strip().equalsIgnoreCase("true");
    }

    /**
     * @param basePath the configured base path
     * @return the base path, when it starts with {@code /} and does not end with it
     * @throws IllegalStateException naming the property otherwise
     */
    public static String checkBasePath(String basePath) {
        if (basePath == null || !basePath.startsWith("/") || basePath.endsWith("/")) {
            throw new IllegalStateException(BASE_PATH_PROPERTY + " must start with '/' and not end with it: '"
                    + basePath + "'");
        }
        return basePath;
    }
}
