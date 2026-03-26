package io.pixelsdb.pixels.index.critbit;

import com.google.protobuf.ByteString;
import io.pixelsdb.pixels.common.exception.SinglePointIndexException;
import io.pixelsdb.pixels.index.IndexProto;
import io.pixelsdb.pixels.index.rocksdb.RocksDBIndex;
import org.junit.Test;
import org.rocksdb.RocksDBException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

public class TestIndexMixedTraceBenchmark
{
    private static final long TRACE_SEED = Long.getLong("trace.seed", 20260326L);
    private static final int TRACE_OPS = Integer.getInteger("trace.ops", 1000000);
    private static final int WARMUP_OPS = Integer.getInteger("trace.warmupOps", 100000);
    private static final int KEYSPACE = Integer.getInteger("trace.keyspace", 2000000);
    private static final int HOT_KEYSPACE = Integer.getInteger("trace.hotKeyspace", 200000);
    private static final int PURGE_BATCH = Integer.getInteger("trace.purgeBatch", 64);
    private static final long BASE_TS = Long.getLong("trace.baseTs", 1000000L);
    private static final double HOT_RATIO = Double.parseDouble(System.getProperty("trace.hotRatio", "0.8"));
    private static final double GET_RATIO = Double.parseDouble(System.getProperty("trace.getRatio", "0.55"));
    private static final double PUT_RATIO = Double.parseDouble(System.getProperty("trace.putRatio", "0.20"));
    private static final double UPDATE_RATIO = Double.parseDouble(System.getProperty("trace.updateRatio", "0.15"));
    private static final double DELETE_RATIO = Double.parseDouble(System.getProperty("trace.deleteRatio", "0.08"));
    private static final long ROCKS_TABLE_ID = 900001L;
    private static final long ROCKS_INDEX_ID = 900002L;
    private static final long CRIT_TABLE_ID = 900003L;
    private static final long CRIT_INDEX_ID = 900004L;

    @Test
    public void testMixedTraceEndToEndCompare() throws Exception
    {
        List<TraceEvent> trace = generateTrace();
        List<TraceEvent> warmupTrace = trace.subList(0, Math.min(WARMUP_OPS, trace.size()));
        System.out.println("trace.ops=" + trace.size() + ", warmup.ops=" + warmupTrace.size()
                + ", seed=" + TRACE_SEED + ", keyspace=" + KEYSPACE + ", hotKeyspace=" + HOT_KEYSPACE);
        BenchmarkResult rocks = runForRocksDB(trace, warmupTrace);
        BenchmarkResult crit = runForCritBit(trace, warmupTrace);
        printCompare(rocks, crit);
    }

    private List<TraceEvent> generateTrace()
    {
        Random random = new Random(TRACE_SEED);
        List<TraceEvent> trace = new ArrayList<>(TRACE_OPS);
        long ts = BASE_TS;
        double putThreshold = GET_RATIO + PUT_RATIO;
        double updateThreshold = putThreshold + UPDATE_RATIO;
        double deleteThreshold = updateThreshold + DELETE_RATIO;
        for (int i = 0; i < TRACE_OPS; i++)
        {
            double p = random.nextDouble();
            OpType opType;
            if (p < GET_RATIO)
            {
                opType = OpType.GET;
            }
            else if (p < putThreshold)
            {
                opType = OpType.PUT;
            }
            else if (p < updateThreshold)
            {
                opType = OpType.UPDATE;
            }
            else if (p < deleteThreshold)
            {
                opType = OpType.DELETE;
            }
            else
            {
                opType = OpType.PURGE;
            }
            int keyId = nextKeyId(random);
            long rowId = 1_000_000_000L + i;
            int[] purgeKeyIds = null;
            if (opType == OpType.PURGE)
            {
                purgeKeyIds = new int[PURGE_BATCH];
                for (int j = 0; j < PURGE_BATCH; j++)
                {
                    purgeKeyIds[j] = nextKeyId(random);
                }
            }
            trace.add(new TraceEvent(opType, keyId, rowId, ts++, purgeKeyIds));
        }
        return trace;
    }

    private int nextKeyId(Random random)
    {
        if (random.nextDouble() < HOT_RATIO)
        {
            return random.nextInt(Math.max(HOT_KEYSPACE, 1));
        }
        return random.nextInt(Math.max(KEYSPACE, 1));
    }

    private BenchmarkResult runForRocksDB(List<TraceEvent> trace, List<TraceEvent> warmupTrace) throws Exception
    {
        RocksDBIndex index = null;
        try
        {
            index = new RocksDBIndex(ROCKS_TABLE_ID, ROCKS_INDEX_ID, true);
            warmup(index, warmupTrace);
            return replay(index, trace);
        }
        finally
        {
            if (index != null)
            {
                index.closeAndRemove();
            }
        }
    }

    private BenchmarkResult runForCritBit(List<TraceEvent> trace, List<TraceEvent> warmupTrace) throws Exception
    {
        CritBitIndex index = null;
        try
        {
            index = new CritBitIndex(CRIT_TABLE_ID, CRIT_INDEX_ID, true);
            warmup(index, warmupTrace);
            return replay(index, trace);
        }
        finally
        {
            if (index != null)
            {
                index.closeAndRemove();
            }
        }
    }

    private void warmup(RocksDBIndex index, List<TraceEvent> trace) throws SinglePointIndexException
    {
        for (TraceEvent event : trace)
        {
            execute(index, event);
        }
    }

    private void warmup(CritBitIndex index, List<TraceEvent> trace) throws SinglePointIndexException
    {
        for (TraceEvent event : trace)
        {
            execute(index, event);
        }
    }

    private BenchmarkResult replay(RocksDBIndex index, List<TraceEvent> trace) throws SinglePointIndexException, RocksDBException
    {
        long[] latency = new long[trace.size()];
        long[] opLatency = new long[OpType.values().length];
        long[] opCount = new long[OpType.values().length];
        long start = System.nanoTime();
        int i = 0;
        for (TraceEvent event : trace)
        {
            long opStart = System.nanoTime();
            execute(index, event);
            long cost = System.nanoTime() - opStart;
            latency[i++] = cost;
            opLatency[event.opType.ordinal()] += cost;
            opCount[event.opType.ordinal()]++;
        }
        long total = System.nanoTime() - start;
        return BenchmarkResult.from("rocksdb", trace.size(), total, latency, opLatency, opCount);
    }

    private BenchmarkResult replay(CritBitIndex index, List<TraceEvent> trace) throws SinglePointIndexException
    {
        long[] latency = new long[trace.size()];
        long[] opLatency = new long[OpType.values().length];
        long[] opCount = new long[OpType.values().length];
        long start = System.nanoTime();
        int i = 0;
        for (TraceEvent event : trace)
        {
            long opStart = System.nanoTime();
            execute(index, event);
            long cost = System.nanoTime() - opStart;
            latency[i++] = cost;
            opLatency[event.opType.ordinal()] += cost;
            opCount[event.opType.ordinal()]++;
        }
        long total = System.nanoTime() - start;
        return BenchmarkResult.from("critbit", trace.size(), total, latency, opLatency, opCount);
    }

    private void execute(RocksDBIndex index, TraceEvent event) throws SinglePointIndexException
    {
        IndexProto.IndexKey key = buildKey(event.keyId, event.timestamp);
        switch (event.opType)
        {
            case GET:
                index.getUniqueRowId(key);
                break;
            case PUT:
                index.putEntry(key, event.rowId);
                break;
            case UPDATE:
                index.updatePrimaryEntry(key, event.rowId);
                break;
            case DELETE:
                index.deleteEntry(key);
                break;
            case PURGE:
                index.purgeEntries(buildPurgeKeys(event.purgeKeyIds, event.timestamp));
                break;
            default:
                throw new IllegalStateException("Unknown opType: " + event.opType);
        }
    }

    private void execute(CritBitIndex index, TraceEvent event) throws SinglePointIndexException
    {
        IndexProto.IndexKey key = buildKey(event.keyId, event.timestamp);
        switch (event.opType)
        {
            case GET:
                index.getUniqueRowId(key);
                break;
            case PUT:
                index.putEntry(key, event.rowId);
                break;
            case UPDATE:
                index.updatePrimaryEntry(key, event.rowId);
                break;
            case DELETE:
                index.deleteEntry(key);
                break;
            case PURGE:
                index.purgeEntries(buildPurgeKeys(event.purgeKeyIds, event.timestamp));
                break;
            default:
                throw new IllegalStateException("Unknown opType: " + event.opType);
        }
    }

    private IndexProto.IndexKey buildKey(int keyId, long timestamp)
    {
        return IndexProto.IndexKey.newBuilder()
                .setIndexId(1L)
                .setKey(ByteString.copyFromUtf8("key-" + keyId))
                .setTimestamp(timestamp)
                .build();
    }

    private List<IndexProto.IndexKey> buildPurgeKeys(int[] keyIds, long timestamp)
    {
        List<IndexProto.IndexKey> keys = new ArrayList<>(keyIds.length);
        for (int keyId : keyIds)
        {
            keys.add(buildKey(keyId, timestamp));
        }
        return keys;
    }

    private void printCompare(BenchmarkResult rocks, BenchmarkResult crit)
    {
        System.out.println(rocks.format());
        System.out.println(crit.format());
        double throughputGain = crit.throughputOps / rocks.throughputOps;
        double p99Gain = rocks.p99Micros / crit.p99Micros;
        System.out.println("compare.throughput_gain_x=" + formatDouble(throughputGain));
        System.out.println("compare.p99_improve_x=" + formatDouble(p99Gain));
    }

    private String formatDouble(double value)
    {
        return String.format("%.3f", value);
    }

    enum OpType
    {
        GET, PUT, UPDATE, DELETE, PURGE
    }

    static final class TraceEvent
    {
        private final OpType opType;
        private final int keyId;
        private final long rowId;
        private final long timestamp;
        private final int[] purgeKeyIds;

        private TraceEvent(OpType opType, int keyId, long rowId, long timestamp, int[] purgeKeyIds)
        {
            this.opType = opType;
            this.keyId = keyId;
            this.rowId = rowId;
            this.timestamp = timestamp;
            this.purgeKeyIds = purgeKeyIds;
        }
    }

    static final class BenchmarkResult
    {
        private final String indexName;
        private final int ops;
        private final double throughputOps;
        private final double p50Micros;
        private final double p95Micros;
        private final double p99Micros;
        private final long[] opCount;
        private final long[] opLatency;

        private BenchmarkResult(String indexName, int ops, double throughputOps,
                                double p50Micros, double p95Micros, double p99Micros,
                                long[] opCount, long[] opLatency)
        {
            this.indexName = indexName;
            this.ops = ops;
            this.throughputOps = throughputOps;
            this.p50Micros = p50Micros;
            this.p95Micros = p95Micros;
            this.p99Micros = p99Micros;
            this.opCount = opCount;
            this.opLatency = opLatency;
        }

        static BenchmarkResult from(String indexName, int ops, long totalNanos, long[] latency,
                                    long[] opLatency, long[] opCount)
        {
            long[] copy = Arrays.copyOf(latency, latency.length);
            Arrays.sort(copy);
            double p50 = nanosToMicros(copy[(int) (copy.length * 0.50)]);
            double p95 = nanosToMicros(copy[(int) (copy.length * 0.95)]);
            double p99 = nanosToMicros(copy[(int) (copy.length * 0.99)]);
            double throughput = ops * 1_000_000_000.0 / totalNanos;
            return new BenchmarkResult(indexName, ops, throughput, p50, p95, p99,
                    Arrays.copyOf(opCount, opCount.length), Arrays.copyOf(opLatency, opLatency.length));
        }

        String format()
        {
            StringBuilder sb = new StringBuilder();
            sb.append("benchmark.index=").append(indexName)
                    .append(", ops=").append(ops)
                    .append(", throughput_ops=").append(String.format("%.2f", throughputOps))
                    .append(", p50_us=").append(String.format("%.2f", p50Micros))
                    .append(", p95_us=").append(String.format("%.2f", p95Micros))
                    .append(", p99_us=").append(String.format("%.2f", p99Micros));
            for (OpType opType : OpType.values())
            {
                int i = opType.ordinal();
                if (opCount[i] > 0)
                {
                    double avgUs = nanosToMicros(opLatency[i] * 1.0 / opCount[i]);
                    sb.append(", ").append(opType.name().toLowerCase()).append("_ops=").append(opCount[i])
                            .append(", ").append(opType.name().toLowerCase()).append("_avg_us=")
                            .append(String.format("%.2f", avgUs));
                }
            }
            return sb.toString();
        }

        private static double nanosToMicros(double nanos)
        {
            return nanos / 1000.0;
        }
    }
}
