package com.codingful.tandem.inbox.sample.spring.orders;

import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * <b>[PRODUCER]</b> The orders service as a Spring Boot application: the configuration is in
 * {@code orders.yml}, the service in {@link OrderService}, and Tandem's producer and relay wire
 * themselves from the {@code tandem.*} properties. Nothing else is declared.
 */
@SpringBootApplication
public class OrdersApplication {
}
