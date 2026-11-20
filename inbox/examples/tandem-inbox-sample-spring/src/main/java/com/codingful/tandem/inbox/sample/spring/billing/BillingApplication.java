package com.codingful.tandem.inbox.sample.spring.billing;

import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * <b>[CONSUMER]</b> The billing service as a Spring Boot application: the configuration is in
 * {@code billing.yml}, the listener in {@link BalanceListener}. Tandem Inbox wires itself from the
 * listener's annotation; nothing is declared here.
 */
@SpringBootApplication
public class BillingApplication {
}
