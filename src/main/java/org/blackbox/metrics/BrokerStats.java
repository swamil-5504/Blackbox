package org.blackbox.metrics;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Message counters for one broker plus a per-second history covering the
 * last {@link #HISTORY_SECONDS} seconds, used for throughput charts.
 *
 * <ul>
 *     <li><b>produced</b>: records appended by this broker as partition leader
 *     (client writes, excluding deduplicated retries)</li>
 *     <li><b>consumed</b>: records returned to clients that fetched through this broker</li>
 *     <li><b>replicated</b>: records this broker copied from leaders as a follower</li>
 * </ul>
 */
public final class BrokerStats {

    public static final int HISTORY_SECONDS = 600;

    public record Point(long timestamp, long produced, long consumed, long replicated) {
    }

    public record Totals(
            long produced,
            long consumed,
            long replicated,
            long produceErrors,
            long produceLatencySamples,
            double averageProduceLatencyMs
    ) {
    }

    private final LongSupplier clock;
    private final AtomicLong produced = new AtomicLong();
    private final AtomicLong consumed = new AtomicLong();
    private final AtomicLong replicated = new AtomicLong();
    private final AtomicLong produceErrors = new AtomicLong();
    private final AtomicLong latencyTotalMicros = new AtomicLong();
    private final AtomicLong latencySamples = new AtomicLong();

    private final long[] seconds = new long[HISTORY_SECONDS];
    private final long[] producedPerSecond = new long[HISTORY_SECONDS];
    private final long[] consumedPerSecond = new long[HISTORY_SECONDS];
    private final long[] replicatedPerSecond = new long[HISTORY_SECONDS];

    public BrokerStats() {
        this(System::currentTimeMillis);
    }

    public BrokerStats(LongSupplier clock) {
        this.clock = clock;
    }

    public void recordProduced(long records) {
        produced.addAndGet(records);
        bucket(producedPerSecond, records);
    }

    public void recordConsumed(long records) {
        if (records > 0) {
            consumed.addAndGet(records);
            bucket(consumedPerSecond, records);
        }
    }

    public void recordReplicated(long records) {
        if (records > 0) {
            replicated.addAndGet(records);
            bucket(replicatedPerSecond, records);
        }
    }

    public void recordProduceError() {
        produceErrors.incrementAndGet();
    }

    public void recordProduceLatency(long micros) {
        latencyTotalMicros.addAndGet(micros);
        latencySamples.incrementAndGet();
    }

    private synchronized void bucket(long[] counters, long records) {
        long second = clock.getAsLong() / 1000;
        int slot = (int) (second % HISTORY_SECONDS);
        if (seconds[slot] != second) {
            seconds[slot] = second;
            producedPerSecond[slot] = 0;
            consumedPerSecond[slot] = 0;
            replicatedPerSecond[slot] = 0;
        }
        counters[slot] += records;
    }

    public Totals totals() {
        long samples = latencySamples.get();
        return new Totals(
                produced.get(),
                consumed.get(),
                replicated.get(),
                produceErrors.get(),
                samples,
                samples == 0 ? 0 : latencyTotalMicros.get() / 1000.0 / samples
        );
    }

    /** One point per second for the last {@code count} complete and current seconds, oldest first. */
    public synchronized List<Point> history(int count) {
        int n = Math.min(Math.max(count, 1), HISTORY_SECONDS);
        long now = clock.getAsLong() / 1000;
        List<Point> points = new ArrayList<>(n);
        for (long second = now - n + 1; second <= now; second++) {
            int slot = (int) (second % HISTORY_SECONDS);
            boolean valid = seconds[slot] == second;
            points.add(new Point(
                    second * 1000,
                    valid ? producedPerSecond[slot] : 0,
                    valid ? consumedPerSecond[slot] : 0,
                    valid ? replicatedPerSecond[slot] : 0
            ));
        }
        return points;
    }
}
