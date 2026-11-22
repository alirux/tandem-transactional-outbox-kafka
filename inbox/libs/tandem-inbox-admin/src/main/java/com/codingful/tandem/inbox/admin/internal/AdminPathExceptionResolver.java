package com.codingful.tandem.inbox.admin.internal;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.MediaType;
import org.springframework.web.ErrorResponse;
import org.springframework.web.HttpMediaTypeNotAcceptableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.servlet.HandlerExceptionResolver;
import org.springframework.web.servlet.ModelAndView;
import org.springframework.web.servlet.NoHandlerFoundException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

/**
 * Renders as problems the errors no controller of the Admin API sees (LLD-admin §2.5): an unknown path under
 * the API ({@code 404}), a method the path does not define ({@code 405}, with {@code Allow}), a body of another
 * media type ({@code 415}), an {@code Accept} nothing satisfies ({@code 406}). Spring raises them before or
 * around the choice of a handler, where the advice does not apply. Scoped by path: every request outside
 * {@code {base-path}/v1} is left to the host.
 *
 * <p>The body is fixed text written as bytes, with no JSON binding, and echoes nothing of the request.
 */
public final class AdminPathExceptionResolver implements HandlerExceptionResolver, Ordered {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.admin");

    private final String apiRoot;

    /**
     * @param basePath the configured base path, before {@code /v1}
     */
    public AdminPathExceptionResolver(String basePath) {
        this.apiRoot = Objects.requireNonNull(basePath, "basePath") + "/v1";
    }

    @Override
    public ModelAndView resolveException(HttpServletRequest request, HttpServletResponse response, Object handler,
            Exception exception) {
        if (!underApiRoot(request)) {
            return null;
        }
        if (exception instanceof HttpRequestMethodNotSupportedException e) {
            return write(response, e, Problems.METHOD_NOT_ALLOWED,
                    "This path does not accept the request method; the Allow header lists the ones it does");
        }
        if (exception instanceof NoHandlerFoundException || exception instanceof NoResourceFoundException) {
            return write(response, (ErrorResponse) exception, Problems.NOT_FOUND,
                    "No operation of the Admin API answers this path");
        }
        if (exception instanceof HttpMediaTypeNotSupportedException e) {
            return write(response, e, Problems.UNSUPPORTED_MEDIA_TYPE, "The request body must be sent as application/json");
        }
        if (exception instanceof HttpMediaTypeNotAcceptableException e) {
            return write(response, e, Problems.NOT_ACCEPTABLE,
                    "The Accept header admits no representation this operation returns");
        }
        return null;
    }

    private boolean underApiRoot(HttpServletRequest request) {
        String path = request.getRequestURI().substring(request.getContextPath().length());
        return path.equals(apiRoot) || path.startsWith(apiRoot + "/");
    }

    private static ModelAndView write(HttpServletResponse response, ErrorResponse error, Problems problem,
            String detail) {
        try {
            error.getHeaders().forEach((name, values) -> {
                if (!name.equalsIgnoreCase("Content-Type")) {
                    values.forEach(value -> response.addHeader(name, value));
                }
            });
            response.setStatus(problem.status().value());
            response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
            response.getOutputStream().write(problem.json(detail).getBytes(StandardCharsets.UTF_8));
            return new ModelAndView();
        } catch (IOException writeFailure) {
            LOG.warn("Writing an Admin API problem failed: status={} slug={}", problem.status().value(), problem.slug(),
                    writeFailure);
            return null;
        }
    }

    /** Ahead of Spring MVC's own resolvers, which would answer with the host's error page. */
    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 1;
    }
}
