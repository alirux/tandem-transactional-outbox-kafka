package com.codingful.tandem.inbox.admin;

import jakarta.servlet.ServletContext;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.web.servlet.RequestBuilder;

/**
 * A request for MockMvc built on {@link MockHttpServletRequest} alone. Spring Framework 7 changed the return
 * types of {@code MockHttpServletRequestBuilder}'s fluent methods, so test code compiled against the Boot 3
 * baseline would not link on the Boot 4 line; this builder links on all three.
 */
final class Req implements RequestBuilder {

    private final String method;
    private final String uri;
    private final Map<String, List<String>> parameters = new LinkedHashMap<>();
    private final List<String> accept = new ArrayList<>();
    private String contentType;
    private byte[] content;
    private Principal principal;

    private Req(String method, String uri) {
        this.method = method;
        this.uri = uri;
    }

    static Req get(String uri) {
        return new Req("GET", uri);
    }

    static Req post(String uri) {
        return new Req("POST", uri);
    }

    static Req delete(String uri) {
        return new Req("DELETE", uri);
    }

    Req param(String name, String value) {
        parameters.computeIfAbsent(name, n -> new ArrayList<>()).add(value);
        return this;
    }

    Req contentType(MediaType type) {
        this.contentType = type.toString();
        return this;
    }

    Req content(String body) {
        this.content = body.getBytes(StandardCharsets.UTF_8);
        return this;
    }

    Req accept(MediaType type) {
        accept.add(type.toString());
        return this;
    }

    Req principal(Principal user) {
        this.principal = user;
        return this;
    }

    @Override
    public MockHttpServletRequest buildRequest(ServletContext servletContext) {
        MockHttpServletRequest request = new MockHttpServletRequest(servletContext, method, uri);
        parameters.forEach((name, values) -> request.addParameter(name, values.toArray(String[]::new)));
        if (contentType != null) {
            request.setContentType(contentType);
            request.addHeader("Content-Type", contentType);
        }
        if (content != null) {
            request.setContent(content);
        }
        accept.forEach(type -> request.addHeader("Accept", type));
        if (principal != null) {
            request.setUserPrincipal(principal);
        }
        return request;
    }
}
