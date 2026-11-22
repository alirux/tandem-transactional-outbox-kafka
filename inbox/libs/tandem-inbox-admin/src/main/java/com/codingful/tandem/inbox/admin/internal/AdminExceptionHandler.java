package com.codingful.tandem.inbox.admin.internal;

import com.codingful.tandem.inbox.core.MarkStoreException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.transaction.TransactionException;
import org.springframework.web.HttpMediaTypeNotAcceptableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.ServletRequestBindingException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * The problems of the errors raised in the Admin API's controllers (LLD-admin §2.5). Scoped to this package, so
 * it never renders the host's errors; first in order, so a host's own unscoped advice never renders the API's.
 * A {@code 400} is only for a value of the request; a failure of the store is a {@code 503}, anything else a
 * {@code 500} whose body says nothing of it.
 *
 * <p>The framework's exceptions are matched as plain {@code Exception} and tested by type, so that no handler
 * signature names a type of the Servlet API.
 */
@RestControllerAdvice(basePackageClasses = AdminExceptionHandler.class)
@Order(Ordered.HIGHEST_PRECEDENCE)
public class AdminExceptionHandler {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.admin");

    /** Instantiated by the autoconfiguration. */
    public AdminExceptionHandler() {
    }

    @ExceptionHandler(AdminException.class)
    ResponseEntity<Wire.Problem> handleAdmin(AdminException e) {
        return e.problem().response(e.getMessage());
    }

    @ExceptionHandler({MarkStoreException.class, DataAccessException.class, TransactionException.class})
    ResponseEntity<Wire.Problem> handleStore(Exception e) {
        LOG.warn("Admin API request failed on the store of the marks", e);
        return Problems.STORE_UNAVAILABLE.response("The store of the marks failed; nothing was written");
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Wire.Problem> handle(Exception e) {
        if (e instanceof MissingServletRequestParameterException missing) {
            return Problems.INVALID_PARAMETER.response(missing.getParameterName() + " is required");
        }
        if (e instanceof MethodArgumentTypeMismatchException mismatch) {
            return Problems.INVALID_PARAMETER.response(mismatch.getName() + " is not a valid value");
        }
        if (e instanceof ServletRequestBindingException) {
            return Problems.INVALID_PARAMETER.response("A parameter of the request is missing or invalid");
        }
        if (e instanceof HttpMessageNotReadableException) {
            return Problems.INVALID_PARAMETER.response(
                    "The request body is missing, is not valid JSON, or a field has the wrong type");
        }
        if (e instanceof HttpMediaTypeNotSupportedException) {
            return Problems.UNSUPPORTED_MEDIA_TYPE.response("The request body must be sent as application/json");
        }
        if (e instanceof HttpMediaTypeNotAcceptableException) {
            return Problems.NOT_ACCEPTABLE.response("The Accept header admits no representation this operation returns");
        }
        LOG.error("Admin API request failed", e);
        return Problems.INTERNAL_ERROR.response("An unexpected error occurred; see the server's log");
    }
}
