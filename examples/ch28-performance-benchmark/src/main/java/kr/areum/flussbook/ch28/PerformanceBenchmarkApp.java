package kr.areum.flussbook.ch28;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLongArray;

/** Reproducible client-observed benchmark used by chapter 28. */
public final class PerformanceBenchmarkApp {
    static final String DATABASE = System.getenv().getOrDefault("BENCHMARK_DATABASE", "benchmark");

    private PerformanceBenchmarkApp() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !"run".equals(args[0])) {
            throw new IllegalArgumentException("Usage: PerformanceBenchmarkApp run");
        }
        BenchmarkConfig benchmark = BenchmarkConfig.fromEnvironment();
        Configuration client = new Configuration();
        String propertiesFile = System.getenv().getOrDefault("FLUSS_CLIENT_PROPERTIES", "");
        if (!propertiesFile.isBlank()) {
            Properties properties = new Properties();
            try (var reader = Files.newBufferedReader(Path.of(propertiesFile), StandardCharsets.UTF_8)) {
                properties.load(reader);
            }
            for (String key : properties.stringPropertyNames()) {
                client.setString(key, properties.getProperty(key));
            }
        }
        // tag::ch28-target-connection[]
        client.setString(
                "bootstrap.servers",
                System.getenv().getOrDefault(
                        "FLUSS_BOOTSTRAP_SERVERS", "coordinator-server:9123"));
        // end::ch28-target-connection[]
        try (Connection connection = ConnectionFactory.createConnection(client)) {
            Result result = execute(connection, benchmark);
            writeResult(benchmark, result);
            System.out.println(result.summary(benchmark));
        }
    }

    static Result execute(Connection connection, BenchmarkConfig config)
            throws Exception {
        String namespace = System.getenv().getOrDefault("TABLE_NAMESPACE", "");
        require(DATABASE.matches("[a-z][a-z0-9_]{0,62}"), "invalid benchmark database");
        require(namespace.matches("[a-z0-9_]{0,40}"), "invalid table namespace");
        TablePath tablePath = TablePath.of(DATABASE, namespace + "events_" + config.runId());
        createTable(connection, tablePath);
        String payload = payload(config.seed(), config.payloadBytes());
        try (Table table = connection.getTable(tablePath)) {
            warmUp(table, config, payload);
            WriteResult write = measureWrite(table, config, payload);
            ScanResult scan = measureScan(table, config);
            return new Result(write, scan);
        }
    }

    private static void createTable(Connection connection, TablePath path)
            throws Exception {
        Schema schema = Schema.newBuilder()
                .column("sequence_no", DataTypes.BIGINT())
                .column("event_id", DataTypes.STRING())
                .column("payload", DataTypes.STRING())
                .build();
        try (Admin admin = connection.getAdmin()) {
            admin.createDatabase(
                            DATABASE,
                            DatabaseDescriptor.builder()
                                    .comment("CH28 benchmark fixtures")
                                    .build(),
                            true)
                    .get();
            admin.createTable(
                            path,
                            TableDescriptor.builder()
                                    .schema(schema)
                                    .distributedBy(1)
                                    .build(),
                            false)
                    .get();
        }
    }

    private static void warmUp(
            Table table, BenchmarkConfig config, String payload) throws Exception {
        AppendWriter writer = table.newAppend().createWriter();
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (int index = 0; index < config.warmupRecords(); index++) {
            futures.add(writer.append(row(index, config.runId(), payload)));
        }
        writer.flush();
        futures.forEach(CompletableFuture::join);
    }

    private static WriteResult measureWrite(
            Table table, BenchmarkConfig config, String payload) throws Exception {
        List<GenericRow> rows = new ArrayList<>(config.records());
        for (int index = 0; index < config.records(); index++) {
            rows.add(row(
                    config.warmupRecords() + index,
                    config.runId(),
                    payload));
        }

        // tag::ch28-measure-start[]
        AtomicLongArray latencyNanos = new AtomicLongArray(config.records());
        Queue<CompletableFuture<?>> inFlight = new ArrayDeque<>();
        long startedEpochMillis = System.currentTimeMillis();
        long started = System.nanoTime();
        AppendWriter writer = table.newAppend().createWriter();
        // end::ch28-measure-start[]
        // tag::ch28-append-sample[]
        for (int index = 0; index < rows.size(); index++) {
            int sample = index;
            long appendStarted = System.nanoTime();
            CompletableFuture<?> observed = writer.append(rows.get(index))
                    .whenComplete((ignored, failure) -> {
                        if (failure == null) {
                            latencyNanos.set(
                                    sample,
                                    System.nanoTime() - appendStarted);
                        }
                    });
            inFlight.add(observed);
            if (inFlight.size() >= config.maxInFlight()) {
                inFlight.remove().join();
            }
        }
        // end::ch28-append-sample[]
        // tag::ch28-measure-finish[]
        writer.flush();
        while (!inFlight.isEmpty()) {
            inFlight.remove().join();
        }
        long elapsed = System.nanoTime() - started;
        long finishedEpochMillis = System.currentTimeMillis();
        // end::ch28-measure-finish[]
        long[] sorted = new long[config.records()];
        for (int index = 0; index < sorted.length; index++) {
            sorted[index] = latencyNanos.get(index);
            require(sorted[index] > 0, "missing latency sample " + index);
        }
        // tag::ch28-latency-summary[]
        Arrays.sort(sorted);
        return new WriteResult(
                elapsed,
                percentile(sorted, 50),
                percentile(sorted, 95),
                percentile(sorted, 99),
                sorted[sorted.length - 1],
                startedEpochMillis,
                finishedEpochMillis);
        // end::ch28-latency-summary[]
    }

    private static ScanResult measureScan(Table table, BenchmarkConfig config)
            throws Exception {
        long count = 0;
        long sequenceSum = 0;
        long started = System.nanoTime();
        try (LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.subscribe(0, config.warmupRecords());
            long deadline = System.nanoTime()
                    + Duration.ofSeconds(config.timeoutSeconds()).toNanos();
            while (count < config.records() && System.nanoTime() < deadline) {
                ScanRecords records = scanner.poll(Duration.ofSeconds(1));
                for (ScanRecord record : records) {
                    InternalRow row = record.getRow();
                    long expected = config.warmupRecords() + count;
                    require(row.getLong(0) == expected,
                            "sequence mismatch at measured row " + count);
                    require(row.getString(2).toString().length()
                                    == config.payloadBytes(),
                            "payload mismatch at measured row " + count);
                    sequenceSum += row.getLong(0);
                    count++;
                }
            }
        }
        long elapsed = System.nanoTime() - started;
        require(count == config.records(),
                "scan timeout: expected " + config.records() + ", got " + count);
        long first = config.warmupRecords();
        long last = first + config.records() - 1L;
        long expectedSum = (first + last) * config.records() / 2L;
        require(sequenceSum == expectedSum,
                "sequence sum mismatch: " + sequenceSum);
        return new ScanResult(elapsed, count, sequenceSum);
    }

    static long percentile(long[] sortedValues, int percentile) {
        if (sortedValues.length == 0 || percentile < 1 || percentile > 100) {
            throw new IllegalArgumentException("invalid percentile input");
        }
        int rank = (int) Math.ceil(percentile / 100.0 * sortedValues.length);
        return sortedValues[Math.max(0, rank - 1)];
    }

    static String payload(long seed, int size) {
        char[] chars = new char[size];
        long state = seed;
        for (int index = 0; index < chars.length; index++) {
            state = state * 6364136223846793005L
                    + 1442695040888963407L;
            chars[index] = (char) ('!' + Long.remainderUnsigned(state, 90));
        }
        return new String(chars);
    }

    private static GenericRow row(long sequence, String runId, String payload) {
        GenericRow row = new GenericRow(3);
        row.setField(0, sequence);
        row.setField(
                1,
                BinaryString.fromString(
                        String.format(Locale.ROOT, "%s-%08d", runId, sequence)));
        row.setField(2, BinaryString.fromString(payload));
        return row;
    }

    private static void writeResult(BenchmarkConfig config, Result result)
            throws IOException {
        Path directory = Path.of(
                System.getenv().getOrDefault("RESULT_DIR", "/results"));
        Files.createDirectories(directory);
        Files.writeString(
                directory.resolve("result-" + config.runId() + ".json"),
                result.json(config),
                StandardCharsets.UTF_8);
    }

    static double seconds(long nanos) {
        return nanos / 1_000_000_000.0;
    }

    static double millis(long nanos) {
        return nanos / 1_000_000.0;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    record BenchmarkConfig(
            String runId,
            long seed,
            int records,
            int warmupRecords,
            int payloadBytes,
            int maxInFlight,
            int timeoutSeconds) {
        static BenchmarkConfig fromEnvironment() {
            String runId = env("RUN_ID", "smoke_01");
            if (!runId.matches("[a-z][a-z0-9_]{2,30}")) {
                throw new IllegalArgumentException("invalid RUN_ID: " + runId);
            }
            BenchmarkConfig config = new BenchmarkConfig(
                    runId,
                    longEnv("BENCHMARK_SEED", 20260809L),
                    intEnv("RECORD_COUNT", 20_000),
                    intEnv("WARMUP_RECORDS", 2_000),
                    intEnv("PAYLOAD_BYTES", 512),
                    intEnv("MAX_IN_FLIGHT", 64),
                    intEnv("BENCHMARK_TIMEOUT_SECONDS", 120));
            if (config.records < 100
                    || config.warmupRecords < 0
                    || config.payloadBytes < 16
                    || config.maxInFlight < 1
                    || config.timeoutSeconds < 10) {
                throw new IllegalArgumentException("benchmark values out of range");
            }
            return config;
        }

        private static String env(String name, String fallback) {
            return System.getenv().getOrDefault(name, fallback);
        }

        private static int intEnv(String name, int fallback) {
            return Integer.parseInt(env(name, Integer.toString(fallback)));
        }

        private static long longEnv(String name, long fallback) {
            return Long.parseLong(env(name, Long.toString(fallback)));
        }
    }

    record WriteResult(
            long elapsedNanos,
            long p50Nanos,
            long p95Nanos,
            long p99Nanos,
            long maxNanos,
            long startedEpochMillis,
            long finishedEpochMillis) {}

    record ScanResult(long elapsedNanos, long records, long sequenceSum) {}

    record Result(WriteResult write, ScanResult scan) {
        String summary(BenchmarkConfig config) {
            return String.format(
                    Locale.ROOT,
                    "run=%s write_rps=%.1f ack_p50_ms=%.3f "
                            + "ack_p95_ms=%.3f ack_p99_ms=%.3f scan_rps=%.1f "
                            + "verified=true",
                    config.runId,
                    config.records / seconds(write.elapsedNanos),
                    millis(write.p50Nanos),
                    millis(write.p95Nanos),
                    millis(write.p99Nanos),
                    scan.records / seconds(scan.elapsedNanos));
        }

        String json(BenchmarkConfig config) {
            double writeSeconds = seconds(write.elapsedNanos);
            double scanSeconds = seconds(scan.elapsedNanos);
            double payloadMib = config.records * (double) config.payloadBytes
                    / 1024.0 / 1024.0;
            return String.format(
                    Locale.ROOT,
                    "{\n"
                            + "  \"schema_version\": 1,\n"
                            + "  \"measurement\": \"client-observed-append-ack-and-log-scan\",\n"
                            + "  \"run_id\": \"%s\",\n"
                            + "  \"seed\": %d,\n"
                            + "  \"records\": %d,\n"
                            + "  \"warmup_records\": %d,\n"
                            + "  \"payload_bytes\": %d,\n"
                            + "  \"max_in_flight\": %d,\n"
                            + "  \"write_started_epoch_ms\": %d,\n"
                            + "  \"write_finished_epoch_ms\": %d,\n"
                            + "  \"latency_samples\": %d,\n"
                            + "  \"write_elapsed_seconds\": %.6f,\n"
                            + "  \"write_records_per_second\": %.3f,\n"
                            + "  \"write_payload_mib_per_second\": %.3f,\n"
                            + "  \"append_ack_latency_p50_ms\": %.6f,\n"
                            + "  \"append_ack_latency_p95_ms\": %.6f,\n"
                            + "  \"append_ack_latency_p99_ms\": %.6f,\n"
                            + "  \"append_ack_latency_max_ms\": %.6f,\n"
                            + "  \"scan_elapsed_seconds\": %.6f,\n"
                            + "  \"scan_records_per_second\": %.3f,\n"
                            + "  \"scan_payload_mib_per_second\": %.3f,\n"
                            + "  \"sequence_sum\": %d,\n"
                            + "  \"verified\": true\n"
                            + "}\n",
                    config.runId,
                    config.seed,
                    config.records,
                    config.warmupRecords,
                    config.payloadBytes,
                    config.maxInFlight,
                    write.startedEpochMillis,
                    write.finishedEpochMillis,
                    config.records,
                    writeSeconds,
                    config.records / writeSeconds,
                    payloadMib / writeSeconds,
                    millis(write.p50Nanos),
                    millis(write.p95Nanos),
                    millis(write.p99Nanos),
                    millis(write.maxNanos),
                    scanSeconds,
                    scan.records / scanSeconds,
                    payloadMib / scanSeconds,
                    scan.sequenceSum);
        }
    }
}
