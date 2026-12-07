package com.codingful.tandem.sample.modulith;

import com.codingful.tandem.test.TandemTestContainer;
import java.util.Map;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;

/**
 * [DEMO-ONLY] Makes the sample self-contained. Before the context refreshes it starts a real PostgreSQL and
 * Kafka via {@link TandemTestContainer} (which applies Tandem's schema) and publishes their connection
 * details as ordinary Spring properties, so Boot configures the {@code DataSource} and Tandem's
 * autoconfigurations wire on top of it as they would in production. The container is registered as a bean
 * only so the runner can read the outbox and attach a Kafka consumer.
 *
 * <p>Registered in {@code META-INF/spring.factories}. A real application deletes this
 * class and sets {@code spring.datasource.*} and {@code tandem.kafka.*} in its own configuration.
 */
public class DemoContainerInitializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    /** The topic {@code @Externalized("orders::#{orderId()}")} names on the order events. */
    static final String ORDERS_TOPIC = "orders";

    /**
     * The topic of an event marked {@code @Externalized} with no value: Spring Modulith names it after the
     * type, relative to the application's package.
     */
    static final String SHIPMENTS_TOPIC = "shipping.ShipmentScheduled";

    @Override
    public void initialize(ConfigurableApplicationContext applicationContext) {
        TandemTestContainer infrastructure = new TandemTestContainer().start();
        infrastructure.createTopic(ORDERS_TOPIC, 4);
        infrastructure.createTopic(SHIPMENTS_TOPIC, 1);
        Runtime.getRuntime().addShutdownHook(new Thread(infrastructure::close, "tandem-demo-infra-close"));

        Map<String, Object> connectionDetails = Map.of(
                "spring.datasource.url", infrastructure.postgresJdbcUrl(),
                "spring.datasource.username", infrastructure.postgresUsername(),
                "spring.datasource.password", infrastructure.postgresPassword(),
                // Bracket the dotted map key so it binds as the single producer key "bootstrap.servers".
                "tandem.kafka.producer[bootstrap.servers]", infrastructure.bootstrapServers());
        applicationContext.getEnvironment().getPropertySources()
                .addFirst(new MapPropertySource("tandemDemoContainers", connectionDetails));

        applicationContext.getBeanFactory().registerSingleton("tandemInfrastructure", infrastructure);
    }
}
