package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.inbox.benchmark.Drain;
import com.codingful.tandem.inbox.benchmark.DrainMeter;
import com.codingful.tandem.inbox.benchmark.Effect;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Payloads;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.spring.TransactionalInbox;
import com.codingful.tandem.inbox.spring.kafka.SpringKafkaDelivery;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * {@code I2}: the Spring Kafka tier on Spring Boot 4, started inside the run with explicit properties that
 * point at the containers. {@code spring-plain} is a {@code @KafkaListener} that calls {@code Inbox.apply}
 * inside {@code @Transactional}; {@code spring-annotation} is the same effect behind
 * {@code @TransactionalInbox}. The transaction manager is {@code DataSourceTransactionManager}; four
 * listener threads, as the drains of the other scenarios. The service time is taken around the listener
 * call by a {@code RecordInterceptor}, so it covers the transaction, the mark and the effect.
 */
public final class I2Spring implements Scenario {

    @Override
    public String id() {
        return "I2";
    }

    @Override
    @SuppressWarnings("try")
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        BenchmarkEnvironment environment = context.environment();
        String topic = context.newTopic(id(), "");
        EventSource.Sent sent;
        try (EventSource source = new EventSource(environment.bootstrapServers())) {
            sent = source.fill(topic, "i2", config.drainRecords(), config.drainAggregates(), 0);
        }
        Map<String, Drain.Result> drained = new LinkedHashMap<>();
        for (Class<?> application : config.ordered(java.util.List.<Class<?>>of(PlainApp.class, AnnotationApp.class))) {
            boolean annotation = application == AnnotationApp.class;
            String variant = annotation ? "spring-annotation" : "spring-plain";
            environment.resetBilling();
            DrainMeter meter = new DrainMeter(sent.records(), config.warmup());
            String group = "bench-i2-" + variant;
            try (ConfigurableApplicationContext running = start(application, environment, topic, group, meter)) {
                boolean done = meter.await(Drain.TIMEOUT) && running.isRunning();
                report.check(done, variant + ": the listener did not finish in " + Drain.TIMEOUT);
            }
            report.rows(meter.rows(variant));
            report.check(meter.result().failures() == 0, variant + ": " + meter.result().failures() + " failed records");
            new Ledger(environment.billing()).verify(report, variant, sent.distinct(), sent.amountSum(),
                    meter.result().failures());
            drained.put(variant, new Drain.Result(meter.result(), meter.latency(), 0, 0, 0, false,
                    java.util.List.of()));
        }
        report.rows(DrainSupport.overhead("spring-annotation", drained.get("spring-plain"),
                drained.get("spring-annotation")));
        report.row(Row.of("spring-annotation", "overhead.vs", "spring-plain", "-"));
        for (String variant : java.util.List.of("spring-plain", "spring-annotation")) {
            Drain.Result result = drained.get(variant);
            report.note(variant + String.format(Locale.ROOT, " %.0f/s p50 %.2fms p99 %.2fms",
                    result.meter().throughput(), result.latency().p50Ms(), result.latency().p99Ms()));
        }
        return report.finish();
    }

    private static ConfigurableApplicationContext start(Class<?> application, BenchmarkEnvironment environment,
                                                        String topic, String group, DrainMeter meter) {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("spring.main.banner-mode", "off");
        properties.put("spring.main.web-application-type", "none");
        properties.put("logging.level.root", "WARN");
        properties.put("spring.datasource.url", "jdbc:postgresql://" + environment.postgresHost() + ":"
                + environment.postgresPort() + "/billing");
        properties.put("spring.datasource.username", environment.postgresUser());
        properties.put("spring.datasource.password", environment.postgresPassword());
        properties.put("spring.datasource.hikari.maximum-pool-size", String.valueOf(RunConfig.DRAIN_CONSUMERS * 2));
        properties.put("spring.kafka.bootstrap-servers", environment.bootstrapServers());
        properties.put("spring.kafka.consumer.auto-offset-reset", "earliest");
        properties.put("spring.kafka.consumer.key-deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("spring.kafka.consumer.value-deserializer",
                "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        properties.put("spring.kafka.listener.concurrency", String.valueOf(RunConfig.DRAIN_CONSUMERS));
        properties.put("bench.topic", topic);
        properties.put("bench.group", group);
        properties.put("tandem.inbox.consumer", group);
        return new SpringApplicationBuilder(application)
                .web(WebApplicationType.NONE)
                .properties(properties)
                .initializers(applicationContext -> ((GenericApplicationContext) applicationContext).getBeanFactory()
                        .registerSingleton("benchMeter", meter))
                .run();
    }

    // ------------------------------------------------------------------ the applications

    /** The application of {@code spring-plain}. */
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import({PlainListener.class, Measuring.class})
    static class PlainApp {
    }

    /** The application of {@code spring-annotation}. */
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import({AnnotationListener.class, Measuring.class})
    static class AnnotationApp {
    }

    /** The service time of each record, taken around the listener call, transaction included. */
    @Configuration(proxyBeanMethods = false)
    static class Measuring {

        @Bean
        RecordInterceptor<Object, Object> benchInterceptor(DrainMeter meter) {
            ThreadLocal<Long> start = new ThreadLocal<>();
            return new RecordInterceptor<>() {
                @Override
                public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                                                                Consumer<Object, Object> consumer) {
                    start.set(meter.begin());
                    return record;
                }

                @Override
                public void success(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
                    meter.end(start.get());
                }

                @Override
                public void failure(ConsumerRecord<Object, Object> record, Exception exception,
                                    Consumer<Object, Object> consumer) {
                    meter.fail();
                }
            };
        }
    }

    /** The plain tier: the inbox called by hand in a {@code @Transactional} listener. */
    @Component
    static class PlainListener {

        private final Inbox inbox;
        private final EnvelopeReader reader;
        private final JdbcTemplate jdbc;

        PlainListener(Inbox inbox, EnvelopeReader reader, JdbcTemplate jdbc) {
            this.inbox = inbox;
            this.reader = reader;
            this.jdbc = jdbc;
        }

        @KafkaListener(topics = "${bench.topic}", groupId = "${bench.group}")
        @Transactional
        public void on(ConsumerRecord<String, byte[]> record) {
            InboxEvent event = reader.read(SpringKafkaDelivery.of(record));
            inbox.apply(event, () -> effect(jdbc, event.source(), event.stream(), event.aggregateId(), event.id(),
                    record.value()));
        }
    }

    /** The annotation tier: the method is the effect, the annotation is the inbox. */
    @Component
    static class AnnotationListener {

        private final JdbcTemplate jdbc;

        AnnotationListener(JdbcTemplate jdbc) {
            this.jdbc = jdbc;
        }

        @KafkaListener(topics = "${bench.topic}", groupId = "${bench.group}")
        @TransactionalInbox
        public void on(ConsumerRecord<String, byte[]> record) {
            effect(jdbc, header(record, "ce_source"), record.topic(), header(record, "ce_subject"),
                    Long.parseLong(header(record, "ce_id")), record.value());
        }

        private static String header(ConsumerRecord<?, ?> record, String name) {
            return new String(record.headers().lastHeader(name).value(), java.nio.charset.StandardCharsets.UTF_8);
        }
    }

    /** The effect of every scenario, through the template of the application. */
    static void effect(JdbcTemplate jdbc, String source, String stream, String subject, long id, byte[] payload) {
        Payloads.Parsed parsed = Payloads.parse(payload);
        jdbc.update(Effect.UPDATE_BALANCE, parsed.amount(), parsed.customer());
        jdbc.update(Effect.INSERT_LEDGER, source, stream, subject, id);
    }
}
