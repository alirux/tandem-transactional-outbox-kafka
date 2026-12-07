/**
 * Tandem as the outbox behind Spring Modulith's event externalization
 * ({@code spring.modulith.events.externalization.mode=outbox}): the events Modulith selects are written as
 * outbox rows in the publisher's transaction, and the Tandem relay publishes them (HLD-spring-modulith).
 * Spring Boot 4 only.
 */
package com.codingful.tandem.spring.modulith;
