package com.codingful.tandem.inbox.admin.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The Admin API of Tandem Inbox with no consumer (LLD-admin §4): the operations on the marks of the database the
 * datasource names, while every instance of the consumer is stopped. The API on port 8080 under
 * {@code /tandem-inbox/admin/v1}, the health probes on 8081. It applies no schema and ships no authentication.
 */
@SpringBootApplication
public class TandemInboxAdminServer {

    /** Not instantiated by hand. */
    protected TandemInboxAdminServer() {
    }

    /**
     * @param args Spring Boot's command line arguments
     */
    public static void main(String[] args) {
        SpringApplication.run(TandemInboxAdminServer.class, args);
    }
}
