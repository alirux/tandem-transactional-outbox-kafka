package com.codingful.tandem.inbox.admin.server;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.Statement;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;

/** The server starts on PostgreSQL with the schema, serves the API and its probes (LLD-admin §6). */
@Tag("integration")
class TandemInboxAdminServerIT {

    private final HttpClient http = HttpClient.newHttpClient();

    private HttpResponse<String> get(String url) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void servesTheApiAndItsProbes() throws Exception {
        PostgreSQLContainer<?> postgres = TandemInboxTestContainer.postgres();
        try (Connection c = TandemInboxTestContainer.dataSource().getConnection(); Statement s = c.createStatement()) {
            s.executeUpdate("INSERT INTO tandem_inbox_mark (consumer, source, stream, aggregate_id, mark, recent_ids,"
                    + " updated_at) VALUES ('server-it', '/orders', 'orders', 'order-7', 7, ARRAY[7]::bigint[], now())"
                    + " ON CONFLICT DO NOTHING");
        }
        try (ConfigurableApplicationContext app = SpringApplication.run(TandemInboxAdminServer.class,
                "--server.port=0", "--management.server.port=0",
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword())) {
            String port = app.getEnvironment().getProperty("local.server.port");
            String management = app.getEnvironment().getProperty("local.management.port");
            HttpResponse<String> mark = get("http://localhost:" + port + "/tandem-inbox/admin/v1/marks/aggregate"
                    + "?consumer=server-it&source=/orders&stream=orders&aggregateId=order-7");
            assertThat(mark.statusCode()).isEqualTo(200);
            assertThat(mark.body()).contains("\"mark\":7");
            HttpResponse<String> unknown = get("http://localhost:" + port + "/tandem-inbox/admin/v1/nothing");
            assertThat(unknown.statusCode()).isEqualTo(404);
            assertThat(unknown.headers().firstValue("Content-Type")).hasValue("application/problem+json");
            assertThat(get("http://localhost:" + management + "/actuator/health/readiness").statusCode()).isEqualTo(200);
            assertThat(get("http://localhost:" + management + "/actuator/health/liveness").statusCode()).isEqualTo(200);
            assertThat(get("http://localhost:" + port + "/actuator/health").statusCode()).isEqualTo(404);
        }
    }
}
