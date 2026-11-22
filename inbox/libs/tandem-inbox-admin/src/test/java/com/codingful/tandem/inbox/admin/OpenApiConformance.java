package com.codingful.tandem.inbox.admin;

import static org.assertj.core.api.Assertions.assertThat;

import com.atlassian.oai.validator.OpenApiInteractionValidator;
import com.atlassian.oai.validator.model.SimpleResponse;
import com.atlassian.oai.validator.report.ValidationReport;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.ResultMatcher;

/**
 * The responses validated against {@code docs/admin-api.openapi.yaml} (LLD-admin §6), with the core of
 * {@code swagger-request-validator}, as Tandem's tests do: its MockMvc module is built on {@code javax.servlet}.
 * The response only: several tests send a request the contract refuses, and what they prove is that the
 * problem they get back is the contract's.
 */
public final class OpenApiConformance {

    /** The contract, found by walking up from the working directory. */
    public static final Path CONTRACT = locate("docs/admin-api.openapi.yaml");

    private static final OpenApiInteractionValidator VALIDATOR =
            OpenApiInteractionValidator.createFor(CONTRACT.toString()).build();

    private OpenApiConformance() {
    }

    /** @return a matcher failing when the response does not conform to its operation in the contract */
    public static ResultMatcher conformsToTheContract() {
        return result -> assertConforms(result.getRequest(), result.getResponse());
    }

    private static void assertConforms(MockHttpServletRequest request, MockHttpServletResponse response) {
        SimpleResponse.Builder builder = SimpleResponse.Builder.status(response.getStatus());
        for (String name : response.getHeaderNames()) {
            builder.withHeader(name, List.copyOf(response.getHeaders(name)));
        }
        byte[] content = response.getContentAsByteArray();
        if (content.length > 0) {
            builder.withBody(new String(content, StandardCharsets.UTF_8));
        }
        ValidationReport report = VALIDATOR.validateResponse(request.getRequestURI(),
                com.atlassian.oai.validator.model.Request.Method.valueOf(request.getMethod()), builder.build());
        assertThat(report.hasErrors()).as(report.getMessages().toString()).isFalse();
    }

    /** @return the file at {@code relative}, from the first directory up from the working one that holds it */
    public static Path locate(String relative) {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve(relative);
            if (Files.exists(candidate)) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IllegalStateException("could not locate " + relative);
    }
}
