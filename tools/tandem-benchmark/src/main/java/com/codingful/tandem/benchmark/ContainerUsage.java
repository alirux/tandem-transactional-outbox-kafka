package com.codingful.tandem.benchmark;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;

/**
 * What a container has used, read from its own cgroup (LLD-benchmark §8.6).
 *
 * @param cpuMicros   processor time since it started; two readings give the cores used between them
 * @param memoryBytes memory held now, without the file cache the kernel can drop at once, as {@code docker stats}
 *                    counts it
 */
public record ContainerUsage(long cpuMicros, long memoryBytes) {

    private static final String READ_CGROUP =
            "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.stat && echo current $(cat /sys/fs/cgroup/memory.current)";

    /** Empty on a host whose containers do not see cgroup v2: a run is worth having without these figures. */
    static Optional<ContainerUsage> of(GenericContainer<?> container) {
        try {
            ExecResult result = container.execInContainer("sh", "-c", READ_CGROUP);
            return result.getExitCode() == 0 ? parse(result.getStdout()) : Optional.empty();
        } catch (IOException e) {
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

    /** Reads the {@code name value} lines of the cgroup files; empty when one it needs is missing. */
    static Optional<ContainerUsage> parse(String stats) {
        Map<String, Long> values = new HashMap<>();
        for (String line : stats.split("\n")) {
            String[] parts = line.trim().split("\\s+");
            if (parts.length == 2 && parts[1].matches("\\d+")) {
                values.put(parts[0], Long.parseLong(parts[1]));
            }
        }
        Long cpu = values.get("usage_usec");
        Long current = values.get("current");
        Long droppable = values.get("inactive_file");
        if (cpu == null || current == null || droppable == null) {
            return Optional.empty();
        }
        return Optional.of(new ContainerUsage(cpu, Math.max(0, current - droppable)));
    }
}
