package com.codingful.tandem.inbox.benchmark;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.testcontainers.DockerClientFactory;

/**
 * The state of the host, written to {@code host-state.txt} at the start and at the end of a run
 * (docs/LLD-benchmark.md §7): the operating system, Docker's VM, and what else used the machine. On a laptop a
 * figure moves with the swap, with Spotlight indexing or with a background daemon on one core, so a run
 * without this record cannot be told apart from a disturbed one. Best effort: a command that is missing or
 * fails is recorded as such, never fails the run.
 */
public final class HostState {

    private static final boolean MAC = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("mac");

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
            text.append("$ ps -Ao pcpu,pmem,comm -r (top 12)\n")
                    .append(head(command(List.of("ps", "-Ao", "pcpu,pmem,comm", "-r")), 13));
        } else {
            swap = head(command(List.of("sh", "-c", "grep -E '^Swap(Total|Free)' /proc/meminfo")), 2)
                    .replace('\n', ' ').strip();
            text.append(command(List.of("cat", "/proc/loadavg")));
            text.append(swap).append('\n');
            text.append("$ ps -eo pcpu,pmem,comm --sort=-pcpu (top 12)\n")
                    .append(head(command(List.of("ps", "-eo", "pcpu,pmem,comm", "--sort=-pcpu")), 13));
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
