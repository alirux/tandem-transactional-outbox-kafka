import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.jdbc.JdbcOutboxRepository;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * Relays of two Tandem releases sharing one database under LEASE: both together, a rolling upgrade after a crash of
 * the older one, a rollback after a crash of the newer one, then a clean stop of the last newer one.
 * The writer is the older release's. Usage: java -cp "lib-1.0/*" MixedRelay.java <relay-1.0.jar> <relay-1.1.jar>
 * <jdbcUrl> <bootstrap> <kafka container> <out dir> <phase seconds>
 */
public class MixedRelay {
    static final int HOT = 8, HOT_RATE = 20, COLD = 200, COLD_RATE = 100, WRITERS = 4;
    static final String TYPE = "MixedRelay", TOPIC = "mixed-relay-topic";
    static final Map<String, AtomicLong> written = new ConcurrentHashMap<>();
    static volatile boolean writing = true, consuming = true;
    static volatile String phase = "start";
    static volatile Throwable failure;
    static String url, bootstrap, kafka; static Path out;
    static final Map<String, Process> relays = new TreeMap<>();
    static final long t0 = System.nanoTime();

    record Delivery(String phase, String aggregate, long n, String relay) { }

    static void say(String s) { System.out.printf("%6.1fs %s%n", (System.nanoTime() - t0) / 1e9, s); }

    public static void main(String[] a) throws Exception {
        Path jar10 = Path.of(a[0]), jar11 = Path.of(a[1]);
        url = a[2]; bootstrap = a[3]; kafka = a[4]; out = Path.of(a[5]);
        int seconds = Integer.parseInt(a[6]);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 12, (short) 1))).all().get();
        }
        HikariConfig h = new HikariConfig();
        h.setJdbcUrl(url); h.setUsername("tandem"); h.setPassword("tandem"); h.setMaximumPoolSize(WRITERS + 2);
        List<Delivery> deliveries = new ArrayList<>();
        Map<String, Map<String, Integer>> owned = new TreeMap<>();
        try (HikariDataSource ds = new HikariDataSource(h)) {
            Thread consumer = new Thread(() -> consume(deliveries));
            consumer.start();
            start("a-1.0", jar10, 1); start("b-1.1", jar11, 2);
            ready("a-1.0", 1); ready("b-1.1", 2);
            awaitShared(ds, 2);
            List<Thread> writers = new ArrayList<>();
            for (int w = 0; w < WRITERS; w++) { int id = w; Thread t = new Thread(() -> write(ds, id)); t.start(); writers.add(t); }

            phase = "1-together"; say(phase); run(ds, seconds, owned);
            phase = "2-upgrade"; say(phase + ": kill a-1.0, start c-1.1"); kill("a-1.0"); start("c-1.1", jar11, 3); ready("c-1.1", 3); run(ds, seconds, owned);
            phase = "3-rollback"; say(phase + ": kill b-1.1, start d-1.0"); kill("b-1.1"); start("d-1.0", jar10, 4); ready("d-1.0", 4); run(ds, seconds, owned);
            phase = "4-clean-stop"; say(phase + ": stop c-1.1"); relays.get("c-1.1").destroy();
            if (!relays.get("c-1.1").waitFor(60, TimeUnit.SECONDS)) throw new IllegalStateException("c-1.1 did not stop");
            run(ds, seconds / 2, owned);

            writing = false;
            for (Thread t : writers) t.join();
            phase = "5-drain"; say(phase);
            long end = System.nanoTime() + TimeUnit.MINUTES.toNanos(3); long drained = System.nanoTime();
            while (count(ds, "SELECT count(*) FROM tandem_outbox WHERE status <> 2") > 0 && System.nanoTime() < end) Thread.sleep(200);
            say("drained in " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - drained) + " ms");
            Thread.sleep(3000);
            consuming = false; consumer.join();
            long notDone = count(ds, "SELECT count(*) FROM tandem_outbox WHERE status <> 2");
            long retried = count(ds, "SELECT count(*) FROM tandem_outbox WHERE attempts > 0");
            long maxAttempts = count(ds, "SELECT coalesce(max(attempts), 0) FROM tandem_outbox");
            report(deliveries, owned, notDone, retried, maxAttempts);
        } finally {
            writing = false; consuming = false;
            relays.values().forEach(Process::destroy);
            for (Process p : relays.values()) if (!p.waitFor(30, TimeUnit.SECONDS)) p.destroyForcibly();
        }
        if (failure != null) { failure.printStackTrace(); System.exit(1); }
        System.exit(0);
    }

    static void write(HikariDataSource ds, int writer) {
        try {
            JdbcOutboxRepository outbox = new JdbcOutboxRepository(ds, 256);
            List<String> hot = new ArrayList<>(), cold = new ArrayList<>();
            for (int i = writer; i < HOT; i += WRITERS) hot.add("hot-" + i);
            for (int i = writer; i < COLD; i += WRITERS) cold.add("cold-" + i);
            double hotShare = (double) (HOT * HOT_RATE) / (HOT * HOT_RATE + COLD_RATE);
            long gap = (long) (1e9 * WRITERS / (HOT * HOT_RATE + COLD_RATE)), next = System.nanoTime();
            double credit = 0; int h = 0, c = 0;
            while (writing) {
                credit += hotShare;
                String id;
                if (credit >= 1) { credit -= 1; id = hot.get(h++ % hot.size()); } else { id = cold.get(c++ % cold.size()); }
                AtomicLong last = written.computeIfAbsent(id, k -> new AtomicLong());
                long n = last.get() + 1;
                outbox.insert(OutboxMessage.builder().aggregateId(id).aggregateType(TYPE).type("com.example.mixed").seq(n)
                        .payload(("{\"n\": " + n + "}").getBytes(StandardCharsets.UTF_8)).build());
                last.set(n);
                next += gap;
                LockSupport.parkNanos(next - System.nanoTime());
            }
        } catch (Throwable t) { failure = t; say("WRITER FAILED " + t); }
    }

    static void consume(List<Delivery> deliveries) {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap); p.put("auto.offset.reset", "earliest"); p.put("enable.auto.commit", "false");
        p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            List<TopicPartition> all = new ArrayList<>();
            for (int i = 0; i < 12; i++) all.add(new TopicPartition(TOPIC, i));
            consumer.assign(all); consumer.seekToBeginning(all);
            while (consuming) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(200))) {
                    String source = new String(r.headers().lastHeader("ce_source").value(), StandardCharsets.UTF_8);
                    deliveries.add(new Delivery(phase, r.key(), Long.parseLong(r.value().replaceAll("[^0-9]", "")), source.substring(1)));
                }
            }
        } catch (Throwable t) { failure = t; say("CONSUMER FAILED " + t); }
    }

    static void start(String name, Path jar, int slot) throws Exception {
        ProcessBuilder pb = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx384m", "-jar", jar.toString(),
                "--spring.datasource.url=" + url, "--spring.datasource.username=tandem", "--spring.datasource.password=tandem",
                "--server.port=" + (19080 + slot), "--management.server.port=" + (19180 + slot),
                "--tandem.kafka.source=/" + name, "--tandem.kafka.producer.bootstrap.servers=" + bootstrap,
                "--tandem.kafka.producer.delivery.timeout.ms=10000", "--tandem.kafka.producer.request.timeout.ms=5000",
                "--tandem.relay.coordination=LEASE", "--tandem.relay.instance-id=" + name, "--tandem.relay.bucket-lease=10s",
                "--tandem.relay.row-lease=25s", "--tandem.relay.workers-per-instance=4");
        pb.redirectErrorStream(true).redirectOutput(out.resolve(name + ".log").toFile());
        relays.put(name, pb.start());
    }

    static void ready(String name, int slot) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < end) {
            if (!relays.get(name).isAlive()) throw new IllegalStateException(name + " died at start");
            try {
                java.net.HttpURLConnection c = (java.net.HttpURLConnection) java.net.URI.create("http://localhost:" + (19180 + slot) + "/actuator/health/readiness").toURL().openConnection();
                c.setConnectTimeout(500); c.setReadTimeout(2000);
                if (c.getResponseCode() == 200) { say(name + " ready"); return; }
            } catch (java.io.IOException notYet) { /* still starting */ }
            Thread.sleep(200);
        }
        throw new IllegalStateException(name + " not ready");
    }

    /** The broker is held for a moment first, so the relay dies with sends in flight rather than between two of them. */
    static void kill(String name) throws Exception {
        docker("pause"); Thread.sleep(1500);
        relays.get(name).destroyForcibly().waitFor();
        docker("unpause");
    }

    static void docker(String command) throws Exception {
        if (new ProcessBuilder("docker", command, kafka).redirectErrorStream(true).redirectOutput(new File("/dev/null")).start().waitFor() != 0)
            throw new IllegalStateException("docker " + command);
    }

    static void awaitShared(HikariDataSource ds, int owners) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (count(ds, "SELECT count(DISTINCT owner) FROM tandem_bucket_lease WHERE lease_until > now()") < owners) {
            if (System.nanoTime() > end) throw new IllegalStateException("the buckets are not shared");
            Thread.sleep(200);
        }
        Thread.sleep(5000);
    }

    static void run(HikariDataSource ds, int seconds, Map<String, Map<String, Integer>> owned) throws Exception {
        for (int s = 0; s < seconds; s++) {
            Thread.sleep(1000);
            if (failure != null) throw new IllegalStateException(failure);
        }
        Map<String, Integer> now = new TreeMap<>();
        try (Connection c = ds.getConnection(); Statement st = c.createStatement();
                ResultSet r = st.executeQuery("SELECT coalesce(owner, 'free'), count(*) FROM tandem_bucket_lease GROUP BY 1")) {
            while (r.next()) now.put(r.getString(1), r.getInt(2));
        }
        owned.put(phase, now);
        say("buckets " + now + ", undelivered " + count(ds, "SELECT count(*) FROM tandem_outbox WHERE status <> 2"));
    }

    static long count(HikariDataSource ds, String sql) throws Exception {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement(); ResultSet r = st.executeQuery(sql)) { r.next(); return r.getLong(1); }
    }

    static void report(List<Delivery> deliveries, Map<String, Map<String, Integer>> owned, long notDone, long retried, long maxAttempts) throws Exception {
        Map<String, Long> newest = new HashMap<>();
        Map<String, String> lastRelay = new HashMap<>();
        Map<String, Integer> events = new TreeMap<>(), duplicates = new TreeMap<>();
        Map<String, Integer> handovers = new TreeMap<>(), dupPerAggregate = new TreeMap<>();
        long gaps = 0;
        for (Delivery d : deliveries) {
            long last = newest.getOrDefault(d.aggregate(), 0L);
            if (d.n() > last) {
                // A first delivery must be exactly the next one: anything else is an event overtaken or lost.
                if (d.n() != last + 1) { gaps++; if (gaps < 10) say("ORDER " + d + " after " + last); }
                newest.put(d.aggregate(), d.n());
                events.merge(d.phase() + "," + d.relay(), 1, Integer::sum);
            } else {
                duplicates.merge(d.phase() + "," + d.relay(), 1, Integer::sum);
                dupPerAggregate.merge(d.aggregate(), 1, Integer::sum);
            }
            String from = lastRelay.put(d.aggregate(), d.relay());
            if (from != null && !from.equals(d.relay())) handovers.merge(from.substring(2) + " -> " + d.relay().substring(2), 1, Integer::sum);
        }
        long total = written.values().stream().mapToLong(AtomicLong::get).sum();
        long lost = written.entrySet().stream().mapToLong(e -> Math.max(0, e.getValue().get() - newest.getOrDefault(e.getKey(), 0L))).sum();
        StringBuilder csv = new StringBuilder("phase,relay,first_deliveries,duplicates,buckets_at_end\n");
        TreeMap<String, Integer> keys = new TreeMap<>(events); duplicates.forEach(keys::putIfAbsent);
        for (String k : keys.keySet()) {
            String[] parts = k.split(",");
            csv.append(k).append(',').append(events.getOrDefault(k, 0)).append(',').append(duplicates.getOrDefault(k, 0)).append(',')
                    .append(owned.getOrDefault(parts[0], Map.of()).getOrDefault(parts[1], 0)).append('\n');
        }
        Files.writeString(out.resolve("phases.csv"), csv);
        StringBuilder raw = new StringBuilder();
        for (Delivery d : deliveries) raw.append(d.phase()).append(',').append(d.relay()).append(',').append(d.aggregate()).append(',').append(d.n()).append('\n');
        Files.writeString(out.resolve("deliveries.csv"), raw);
        StringBuilder wrote = new StringBuilder();
        written.forEach((id, n) -> wrote.append(id).append(',').append(n).append('\n'));
        Files.writeString(out.resolve("written.csv"), wrote);
        String totals = "written=" + total + " delivered_first=" + events.values().stream().mapToInt(i -> i).sum() + " lost=" + lost
                + " order_violations=" + gaps + " duplicates=" + duplicates.values().stream().mapToInt(i -> i).sum()
                + " max_duplicates_per_aggregate=" + dupPerAggregate.values().stream().mapToInt(i -> i).max().orElse(0)
                + " rows_not_done=" + notDone + " rows_retried=" + retried + " max_attempts=" + maxAttempts + " handovers=" + handovers;
        Files.writeString(out.resolve("totals.txt"), totals + "\n");
        System.out.print(csv); System.out.println(totals);
    }
}
