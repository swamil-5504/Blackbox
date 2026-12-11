package org.blackbox.producer;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Chooses the partition for a record. Implementations are thread-safe. */
public interface Partitioner {

    int partition(String topic, String key, int numPartitions);

    String name();

    static Partitioner byName(String name) {
        return switch (name == null ? "key-hash" : name) {
            case "key-hash" -> new KeyHash();
            case "round-robin" -> new RoundRobin();
            default -> throw new IllegalArgumentException("Unknown partitioner: " + name + " (use key-hash or round-robin)");
        };
    }

    /**
     * Records with the same key always go to the same partition (murmur2 hash
     * of the UTF-8 key, the same function Kafka's default partitioner uses), so
     * per-key ordering is preserved. Records without a key are spread round-robin.
     */
    final class KeyHash implements Partitioner {
        private final RoundRobin fallback = new RoundRobin();

        @Override
        public int partition(String topic, String key, int numPartitions) {
            if (key == null) {
                return fallback.partition(topic, null, numPartitions);
            }
            return (murmur2(key.getBytes(StandardCharsets.UTF_8)) & 0x7fffffff) % numPartitions;
        }

        @Override
        public String name() {
            return "key-hash";
        }
    }

    /** Ignores keys and cycles through partitions, per topic. */
    final class RoundRobin implements Partitioner {
        private final Map<String, AtomicInteger> counters = new ConcurrentHashMap<>();

        @Override
        public int partition(String topic, String key, int numPartitions) {
            return Math.floorMod(counters.computeIfAbsent(topic, t -> new AtomicInteger()).getAndIncrement(), numPartitions);
        }

        @Override
        public String name() {
            return "round-robin";
        }
    }

    /** 32-bit murmur2 hash. */
    static int murmur2(byte[] data) {
        int length = data.length;
        int seed = 0x9747b28c;
        final int m = 0x5bd1e995;
        final int r = 24;
        int h = seed ^ length;
        int length4 = length / 4;
        for (int i = 0; i < length4; i++) {
            int i4 = i * 4;
            int k = (data[i4] & 0xff) + ((data[i4 + 1] & 0xff) << 8)
                    + ((data[i4 + 2] & 0xff) << 16) + ((data[i4 + 3] & 0xff) << 24);
            k *= m;
            k ^= k >>> r;
            k *= m;
            h *= m;
            h ^= k;
        }
        switch (length % 4) {
            case 3:
                h ^= (data[(length & ~3) + 2] & 0xff) << 16;
            case 2:
                h ^= (data[(length & ~3) + 1] & 0xff) << 8;
            case 1:
                h ^= data[length & ~3] & 0xff;
                h *= m;
            default:
                break;
        }
        h ^= h >>> 13;
        h *= m;
        h ^= h >>> 15;
        return h;
    }
}
