package com.codingful.tandem.inbox.benchmark;

import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.model.Statistics;
import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.testcontainers.DockerClientFactory;

/**
 * The CPU and the memory of one container, from the Docker API: a stream of statistics (one per second) whose
 * {@code cpuStats.cpuUsage.totalUsage} is cumulative nanoseconds of CPU. A one-shot {@code statsCmd} takes
 * about a second to answer, which would put a hole in the window of a drain; a stream is read from memory.
 * A reading at an instant is interpolated between the two samples around it, so the window of a drain is
 * the window of its records, not of a call.
 */
final class ContainerCpu implements AutoCloseable {

    /** One statistic: when it arrived ({@link System#nanoTime()}) the cumulative CPU and the memory in use. */
    record Sample(long at, long usage, long memory) {
    }

    private final List<Sample> samples = new ArrayList<>();
    private final Closeable stream;

    /** @param containerId the container to watch */
    ContainerCpu(String containerId) {
        ResultCallback.Adapter<Statistics> callback = new ResultCallback.Adapter<>() {
            @Override
            public void onNext(Statistics statistics) {
                if (statistics.getCpuStats() != null && statistics.getCpuStats().getCpuUsage() != null
                        && statistics.getCpuStats().getCpuUsage().getTotalUsage() != null) {
                    add(new Sample(System.nanoTime(), statistics.getCpuStats().getCpuUsage().getTotalUsage(),
                            memory(statistics)));
                }
            }
        };
        this.stream = DockerClientFactory.lazyClient().statsCmd(containerId).exec(callback);
    }

    /** As {@code docker stats} counts it: without the page cache the kernel can drop. */
    private static long memory(Statistics statistics) {
        var memory = statistics.getMemoryStats();
        if (memory == null || memory.getUsage() == null) {
            return 0;
        }
        Long cache = memory.getStats() == null ? null : memory.getStats().getInactiveFile();
        return Math.max(0, memory.getUsage() - (cache == null ? 0 : cache));
    }

    /** @return the memory of the last sample in bytes, 0 when there is none */
    synchronized long latestMemory() {
        return samples.isEmpty() ? 0 : samples.get(samples.size() - 1).memory();
    }

    /**
     * @param from an instant ({@link System#nanoTime()})
     * @param to   a later one
     * @return the most memory of the samples between them in bytes, 0 when there is none
     */
    synchronized long peakMemory(long from, long to) {
        return samples.stream().filter(s -> s.at() >= from && s.at() <= to).mapToLong(Sample::memory).max().orElse(0);
    }

    private synchronized void add(Sample sample) {
        samples.add(sample);
        notifyAll();
    }

    /**
     * @param at   an instant ({@link System#nanoTime()})
     * @param wait how long to wait for a sample after the instant
     * @return the cumulative CPU nanoseconds at the instant, interpolated; 0 when there is no sample
     * @throws InterruptedException when interrupted
     */
    synchronized long usageAt(long at, Duration wait) throws InterruptedException {
        long deadline = System.nanoTime() + wait.toNanos();
        while ((samples.isEmpty() || samples.get(samples.size() - 1).at() < at) && System.nanoTime() < deadline) {
            wait(Math.max(1, (deadline - System.nanoTime()) / 1_000_000));
        }
        if (samples.isEmpty()) {
            return 0;
        }
        Sample before = samples.get(0);
        Sample after = samples.get(samples.size() - 1);
        for (Sample sample : samples) {
            if (sample.at() <= at) {
                before = sample;
            } else {
                after = sample;
                break;
            }
        }
        return CpuUsage.interpolate(before.at(), before.usage(), after.at(), after.usage(), at);
    }

    /** @return the cores used between the last two samples, 0 when there are fewer than two */
    synchronized double latestCores() {
        if (samples.size() < 2) {
            return 0;
        }
        Sample a = samples.get(samples.size() - 2);
        Sample b = samples.get(samples.size() - 1);
        return CpuUsage.cores(a.usage(), b.usage(), b.at() - a.at());
    }

    @Override
    public void close() {
        try {
            stream.close();
        } catch (IOException e) {
            // closing a stream that is already gone
        }
    }
}
