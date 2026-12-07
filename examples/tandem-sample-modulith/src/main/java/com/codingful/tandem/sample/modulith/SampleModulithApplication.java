package com.codingful.tandem.sample.modulith;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * A Spring Modulith application that externalizes its events through Tandem (HLD-spring-modulith).
 *
 * <p>Two application modules, one per direct subpackage: {@code order} publishes the events, and
 * {@code shipping} reacts to one of them. Neither names Tandem. The events marked {@code @Externalized} leave
 * the application through Tandem because of one line of configuration,
 * {@code spring.modulith.events.externalization.mode=outbox}, and one dependency,
 * {@code tandem-spring-modulith}. {@code @EnableAsync} is what {@code @ApplicationModuleListener} needs, as in
 * any Modulith application.
 *
 * <p>Everything that makes the sample self-contained and observable (the containers, the narrating runner)
 * is marked demo-only. A real application keeps this class, its modules and its configuration.
 */
@SpringBootApplication
@EnableAsync
public class SampleModulithApplication {

    public static void main(String[] args) {
        // [DEMO-ONLY] Exit once the runner has told its story; a real application keeps running.
        System.exit(SpringApplication.exit(SpringApplication.run(SampleModulithApplication.class, args)));
    }
}
