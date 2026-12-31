package com.codingful.tandem.inbox.benchmark;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * The configuration of one run, parsed from the command line (docs/LLD-benchmark.md §3):
 * {@code [--smoke] [--duration=s] [--warmup=s] [--rate=events/s] [--aggregates=n] [--connections=n]
 * [--out=dir] [--probe] [--reverse] [--database=postgres|mysql] [IDS]}. Unknown options are refused.
 *
 * @param smoke       the smoke sizes: seconds, a few thousand records
 * @param duration    the seconds of a paced run; also sizes a drain (see {@link #drainRecords()})
 * @param warmup      the seconds recorded into a histogram that is discarded
 * @param rate        events per second of a paced run
 * @param aggregates  the aggregates of a drain, and the orders of a simulated day in {@code I6}
 * @param connections the size of the connection pools
 * @param out         the directory of the results
 * @param ids         the scenario ids to run, in the order of the catalogue; never empty
 * @param probe       {@code E1} also writes its diagnosis, {@code e1-probe.csv} and {@code postgres.log}
 * @param reverse     the scenarios that compare variants on one topic ({@code I1}, {@code I2}, {@code I3},
 *                    {@code I5}) drain them in the reverse order, so that two runs back to back alternate them
 *                    (A B, then B A) and the state of the host weighs on each alike
 * @param database    the consumer's database; on MySQL only the scenarios of the inbox alone run, since
 *                    Tandem's outbox needs PostgreSQL
 */
public record RunConfig(boolean smoke, int duration, int warmup, int rate, int aggregates, int connections,
                        Path out, List<String> ids, boolean probe, boolean reverse, Database database) {

    /** The consumers of a drain: threads, each with its own partitions. */
    public static final int DRAIN_CONSUMERS = 4;
    /** The partitions of every topic. */
    public static final int PARTITIONS = 16;

    /**
     * Parses the arguments.
     *
     * @param args  the command line
     * @param known every scenario id, in the order of the catalogue
     * @return the configuration
     * @throws IllegalArgumentException for an unknown option, a malformed value or an unknown scenario id
     */
    public static RunConfig parse(String[] args, List<String> known) {
        boolean smoke = false;
        Integer duration = null;
        Integer warmup = null;
        Integer rate = null;
        Integer aggregates = null;
        Integer connections = null;
        Path out = null;
        String ids = null;
        boolean probe = false;
        boolean reverse = false;
        Database database = Database.POSTGRES;
        for (String arg : args) {
            if (arg.equals("--smoke")) {
                smoke = true;
            } else if (arg.equals("--probe")) {
                probe = true;
            } else if (arg.equals("--reverse")) {
                reverse = true;
            } else if (arg.startsWith("--database=")) {
                database = Database.of(arg.substring("--database=".length()));
            } else if (arg.startsWith("--duration=")) {
                duration = positive(arg, 1);
            } else if (arg.startsWith("--warmup=")) {
                warmup = positive(arg, 0);
            } else if (arg.startsWith("--rate=")) {
                rate = positive(arg, 1);
            } else if (arg.startsWith("--aggregates=")) {
                aggregates = positive(arg, 1);
            } else if (arg.startsWith("--connections=")) {
                connections = positive(arg, 2);
            } else if (arg.startsWith("--out=")) {
                String value = arg.substring("--out=".length());
                if (value.isBlank()) {
                    throw new IllegalArgumentException("--out needs a directory: " + arg);
                }
                out = Path.of(value);
            } else if (arg.startsWith("-")) {
                throw new IllegalArgumentException("unknown option: " + arg);
            } else if (ids == null) {
                ids = arg;
            } else {
                throw new IllegalArgumentException("only one list of scenario ids is accepted: " + arg);
            }
        }
        List<String> selected = new ArrayList<>();
        if (ids == null) {
            for (String id : known) {
                if (database == Database.POSTGRES || !endToEnd(id)) {
                    selected.add(id);
                }
            }
        } else {
            Set<String> wanted = Set.copyOf(List.of(ids.split(",")));
            for (String id : wanted) {
                if (!known.contains(id)) {
                    throw new IllegalArgumentException("unknown scenario id: " + id + " (known: " + known + ")");
                }
                if (database != Database.POSTGRES && endToEnd(id)) {
                    throw new IllegalArgumentException(id + " needs Tandem's outbox, which runs on PostgreSQL only");
                }
            }
            for (String id : known) {
                if (wanted.contains(id)) {
                    selected.add(id);
                }
            }
        }
        return new RunConfig(smoke,
                duration != null ? duration : smoke ? 2 : 60,
                warmup != null ? warmup : smoke ? 1 : 20,
                rate != null ? rate : smoke ? 200 : 500,
                aggregates != null ? aggregates : smoke ? 500 : 20_000,
                connections != null ? connections : 16,
                out != null ? out : Path.of("build", "benchmark",
                        LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))),
                List.copyOf(selected), probe, reverse, database);
    }

    private static boolean endToEnd(String id) {
        return id.startsWith("E");
    }

    private static int positive(String arg, int minimum) {
        String value = arg.substring(arg.indexOf('=') + 1);
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("not a number: " + arg);
        }
        if (parsed < minimum) {
            throw new IllegalArgumentException("must be at least " + minimum + ": " + arg);
        }
        return parsed;
    }

    /**
     * The distinct events of a drain: {@code duration} thousand records (at least 5 thousand), 3 thousand
     * for a smoke run.
     *
     * @return the number of distinct events
     */
    public int drainRecords() {
        return smoke ? 3_000 : Math.max(5_000, duration * 1_000);
    }

    /** @return the aggregates of a drain: never more than there are records */
    public int drainAggregates() {
        return Math.min(aggregates, drainRecords());
    }

    /** @return the sizes of the mark table of {@code I4} */
    public List<Integer> markSizes() {
        return smoke ? List.of(10_000, 100_000) : List.of(10_000, 100_000, 1_000_000, 10_000_000);
    }

    /** @return the weeks simulated by {@code I6} */
    public int weeks() {
        return smoke ? 2 : 8;
    }

    /** @return the aggregates that {@code E3} reorders */
    public int reorders() {
        return smoke ? 5 : 20;
    }

    /** @return the whole configuration as the first line of the log */
    public String describe() {
        return "tandem-inbox-benchmark database=" + database.label() + " smoke=" + smoke + " duration=" + duration + "s warmup=" + warmup + "s rate="
                + rate + "/s aggregates=" + aggregates + " connections=" + connections + " out=" + out
                + " ids=" + String.join(",", ids) + " drainRecords=" + drainRecords() + (probe ? " probe" : "")
                + (reverse ? " reverse" : "");
    }

    /**
     * The variants of a comparison in the order this run drains them: as given, or reversed with
     * {@code --reverse}.
     *
     * @param variants the variants, in their natural order
     * @param <T>      the type of a variant
     * @return the order of this run
     */
    public <T> List<T> ordered(List<T> variants) {
        List<T> order = new ArrayList<>(variants);
        if (reverse) {
            java.util.Collections.reverse(order);
        }
        return List.copyOf(order);
    }
}
