package com.codingful.tandem.inbox.benchmark;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.testcontainers.DockerClientFactory;

/**
 * The state of the host, written to {@code host-state.txt} at the start and at the end of a run
 * (docs/LLD-benchmark.md §7): the operating system, Docker's VM, and what else used the machine. On a laptop a
 * figure moves with the swap, with Spotlight indexing or with a background daemon on one core, so a run
 * without this record cannot be told apart from a disturbed one. Best effort: a command that is missing or
 * fails is recorded as such, never fails the run.
 *
 * <p>The file is committed with the results, so it names only the processes of the system and of the harness:
 * every other process of the machine counts in a total, without its name.
 */
public final class HostState {

    private static final boolean MAC = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("mac");

    /** The processes named in the file: the system's known disturbances, Docker, and the harness's own. */
    private static final Set<String> NAMED = Set.of("knowledgeconstructiond", "spotlightknowledged", "mds",
            "mds_stores", "mdworker", "mdworker_shared", "mediaanalysisd", "photoanalysisd", "XprotectService",
            "syspolicyd", "com.apple.Virtualization.VirtualMachine", "com.docker.backend", "dockerd",
            "containerd", "java", "postgres", "mysqld");

    /** A row of {@code ps}: CPU, memory, then the command, on macOS a path that may contain spaces. */
    private static final Pattern PROCESS = Pattern.compile("\\s*(\\d+[.,]\\d+)\\s+(\\d+[.,]\\d+)\\s+(.+?)\\s*");

    private HostState() {
    }

    /**
     * Appends the state of the host to {@code host-state.txt}.
     *
     * @param directory where the file goes
     * @param moment    {@code start} or {@code end}
     * @return a one line summary for the log
     */
    public static String record(Path directory, String moment) {
        StringBuilder text = new StringBuilder("== " + moment + " " + ZonedDateTime.now() + "\n");
        text.append("os ").append(System.getProperty("os.name")).append(' ').append(System.getProperty("os.version"))
                .append(' ').append(System.getProperty("os.arch")).append(", ")
                .append(Runtime.getRuntime().availableProcessors()).append(" processors seen by the JVM, ")
                .append("JVM ").append(Runtime.version()).append('\n');
        String docker = docker();
        text.append(docker).append('\n');
        String swap;
        if (MAC) {
            swap = command(List.of("sysctl", "vm.swapusage")).strip();
            text.append(swap).append('\n');
            text.append("$ mdutil -as\n").append(command(List.of("mdutil", "-as")));
            text.append("$ pgrep -l knowledgeconstructiond|mds_stores|mediaanalysisd\n")
                    .append(command(List.of("pgrep", "-l", "knowledgeconstructiond|mds_stores|mediaanalysisd")));
            text.append(processes(command(List.of("ps", "-Ao", "pcpu,pmem,comm"))));
        } else {
            swap = head(command(List.of("sh", "-c", "grep -E '^Swap(Total|Free)' /proc/meminfo")), 2)
                    .replace('\n', ' ').strip();
            text.append(command(List.of("cat", "/proc/loadavg")));
            text.append(swap).append('\n');
            text.append(processes(command(List.of("ps", "-eo", "pcpu,pmem,comm"))));
        }
        try {
            Files.createDirectories(directory);
            Files.writeString(directory.resolve("host-state.txt"), text, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return "host " + moment + ": " + docker + "; " + swap;
    }

    /**
     * The processes of the host by CPU, naming only those of {@link #NAMED}: the others are one line with their
     * number, their total and the busiest of them, enough to tell a disturbed run.
     */
    static String processes(String ps) {
        record Row(double cpu, double memory, String name) {
        }
        List<Row> named = new ArrayList<>();
        int others = 0;
        double total = 0;
        double busiest = 0;
        for (String line : ps.lines().toList()) {
            Matcher row = PROCESS.matcher(line);
            if (!row.matches()) {
                continue;
            }
            double cpu = number(row.group(1));
            String name = row.group(3).substring(row.group(3).lastIndexOf('/') + 1);
            if (NAMED.contains(name)) {
                named.add(new Row(cpu, number(row.group(2)), name));
            } else {
                others++;
                total += cpu;
                busiest = Math.max(busiest, cpu);
            }
        }
        if (named.isEmpty() && others == 0) {
            return "processes: not available\n";
        }
        StringBuilder out = new StringBuilder("processes by CPU (system, Docker and harness by name, idle ones left out, top 12)\n");
        named.stream().filter(row -> row.cpu() > 0).sorted(Comparator.comparingDouble(Row::cpu).reversed()).limit(12)
                .forEach(row -> out.append(String.format(Locale.ROOT, "%5.1f%% cpu %5.1f%% mem  %s\n",
                        row.cpu(), row.memory(), row.name())));
        return out.append(String.format(Locale.ROOT, "%5.1f%% cpu in %d other processes, the busiest %.1f%%\n",
                total, others, busiest)).toString();
    }

    private static double number(String text) {
        return Double.parseDouble(text.replace(',', '.'));
    }

    private static String docker() {
        try {
            var info = DockerClientFactory.instance().getInfo();
            return "docker " + info.getServerVersion() + " on " + info.getOperatingSystem() + ", " + info.getNCPU()
                    + " CPUs, " + (info.getMemTotal() == null ? "?" : info.getMemTotal() / (1024 * 1024)) + " MiB";
        } catch (RuntimeException e) {
            return "docker: " + e.getMessage();
        }
    }

    private static String command(List<String> command) {
        try {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            String out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
            }
            return out.endsWith("\n") || out.isEmpty() ? out : out + "\n";
        } catch (IOException e) {
            return "(" + command.get(0) + ": " + e.getMessage() + ")\n";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "(interrupted)\n";
        }
    }

    private static String head(String text, int lines) {
        StringBuilder out = new StringBuilder();
        text.lines().limit(lines).forEach(line -> out.append(line).append('\n'));
        return out.toString();
    }
}
