package kr.areum.flussbook.ch28;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;

/** E3 adapter around the CH28 payload/percentile and append-future method. */
public final class LoadComparisonApp {
    private static final String DATABASE = "load_comparison";
    private static final int RECORDS = 2000;
    private static final int WARMUP = 200;
    private static final int PAYLOAD_BYTES = 128;
    private static final long SEED = 20261001L;
    private static final int TIMEOUT_SECONDS = 90;
    private static final String BATCH_TIMEOUT = "5ms";
    private static final String MEASUREMENT = "client-append-future-and-flush";
    private static final AtomicInteger ERRORS = new AtomicInteger();
    private static final AtomicLongArray LATENCIES = new AtomicLongArray(RECORDS);
    private static final Map<String, Object> RESULT = new LinkedHashMap<>();

    private LoadComparisonApp() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3 || !List.of("run", "verify").contains(args[0])) {
            throw new IllegalArgumentException("Usage: run|verify RUN_ID MAX_APP_IN_FLIGHT");
        }
        String mode = args[0];
        String runId = args[1];
        require(runId.matches("[ab][0-9]{2}"), "run ID must be a01..a99 or b01..b99");
        int maxAppInFlight = Integer.parseInt(args[2]);
        require(maxAppInFlight == 1 || maxAppInFlight == 64, "cap must be 1 or 64");
        Path output = Path.of(System.getenv().getOrDefault("RESULT_DIR", "/results"));
        Files.createDirectories(output);
        String payload = PerformanceBenchmarkApp.payload(SEED, PAYLOAD_BYTES);
        RESULT.put("schema_version", 2);
        RESULT.put("run_id", runId);
        RESULT.put("measurement", MEASUREMENT);
        RESULT.put("seed", SEED);
        RESULT.put("records", RECORDS);
        RESULT.put("warmup_records", WARMUP);
        RESULT.put("payload_bytes", PAYLOAD_BYTES);
        RESULT.put("payload_sha256", digest(payload));
        RESULT.put("max_app_in_flight", maxAppInFlight);
        RESULT.put("max_in_flight", maxAppInFlight);
        RESULT.put("in_flight_definition", "application-pending-append-future-queue");
        RESULT.put("client_writer_batch_timeout", BATCH_TIMEOUT);
        RESULT.put("client_writer_acks", "all");
        RESULT.put("client_writer_rpc_in_flight_per_bucket", 5);
        RESULT.put("java_version", System.getProperty("java.version"));
        TablePath path = TablePath.of(DATABASE, "events_" + runId);
        RESULT.put("table_path", path.toString());
        Configuration configuration = new Configuration();
        configuration.setString("bootstrap.servers", System.getenv().getOrDefault(
                "FLUSS_BOOTSTRAP_SERVERS", "coordinator-server:9123"));
        configuration.setString("client.writer.batch-timeout", BATCH_TIMEOUT);
        configuration.setString("client.writer.acks", "all");
        configuration.setString("client.writer.max-inflight-requests-per-bucket", "5");
        try (Connection connection = ConnectionFactory.createConnection(configuration);
                Admin admin = connection.getAdmin()) {
            if (mode.equals("run")) {
                createTable(admin, path);
            }
            TableInfo info = admin.getTableInfo(path).get(15, TimeUnit.SECONDS);
            int buckets = info.getNumBuckets();
            int replication = info.getProperties().get(ConfigOptions.TABLE_REPLICATION_FACTOR);
            require(buckets == 1 && replication == 1, "table layout drift");
            RESULT.put("bucket_count", buckets);
            RESULT.put("replication_factor", replication);
            try (Table table = connection.getTable(path)) {
                if (mode.equals("run")) {
                    warmUp(table, runId, payload);
                    measure(table, runId, payload, maxAppInFlight, output);
                }
                verify(admin, table, path, runId, payload);
            }
            require(ERRORS.get() == 0, "append future errors");
            RESULT.put("write_errors", ERRORS.get());
            RESULT.put("verified", true);
            RESULT.put("status", mode.equals("run") ? "completed" : "read-only-verified");
            String filename = mode.equals("run") ? "result-" : "verification-";
            Files.writeString(output.resolve(filename + runId + ".json"), json(RESULT));
            System.out.println(json(RESULT));
        } catch (Exception failure) {
            RESULT.put("write_errors", ERRORS.get());
            RESULT.put("latency_samples", completedSamples());
            RESULT.put("verified", false);
            RESULT.put("status", "failed");
            RESULT.put("error", failure.toString());
            Files.writeString(output.resolve("failure-" + runId + ".json"), json(RESULT));
            throw failure;
        }
    }

    private static void createTable(Admin admin, TablePath path) throws Exception {
        Schema schema = Schema.newBuilder()
                .column("sequence_no", DataTypes.BIGINT())
                .column("event_id", DataTypes.STRING())
                .column("payload", DataTypes.STRING()).build();
        admin.createDatabase(DATABASE,
                DatabaseDescriptor.builder().comment("E3 fixed load fixtures").build(), true)
                .get(15, TimeUnit.SECONDS);
        admin.createTable(path, TableDescriptor.builder().schema(schema)
                .distributedBy(1).property("table.replication.factor", "1").build(), false)
                .get(15, TimeUnit.SECONDS);
    }

    private static GenericRow row(long sequence, String runId, String payload) {
        GenericRow value = new GenericRow(3);
        value.setField(0, sequence);
        value.setField(1, BinaryString.fromString(eventId(runId, sequence)));
        value.setField(2, BinaryString.fromString(payload));
        return value;
    }

    private static String eventId(String runId, long sequence) {
        return String.format(Locale.ROOT, "%s-%08d", runId, sequence);
    }

    private static void warmUp(Table table, String runId, String payload) throws Exception {
        AppendWriter writer = table.newAppend().createWriter();
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (int index = 0; index < WARMUP; index++) {
            futures.add(writer.append(row(index, runId, payload)));
        }
        writer.flush();
        for (CompletableFuture<?> future : futures) {
            future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    private static void measure(Table table, String runId, String payload,
            int maxAppInFlight, Path output) throws Exception {
        List<GenericRow> rows = new ArrayList<>(RECORDS);
        for (int index = 0; index < RECORDS; index++) {
            rows.add(row(WARMUP + index, runId, payload));
        }
        Queue<CompletableFuture<?>> inFlight = new ArrayDeque<>();
        long startedEpochMillis = System.currentTimeMillis();
        long started = System.nanoTime();
        long deadline = started + Duration.ofSeconds(TIMEOUT_SECONDS).toNanos();
        AppendWriter writer = table.newAppend().createWriter();
        // tag::e3-append-sample[]
        for (int index = 0; index < rows.size(); index++) {
            int sample = index;
            long appendStarted = System.nanoTime();
            CompletableFuture<?> observed = writer.append(rows.get(index))
                    .whenComplete((ignored, failure) -> {
                        if (failure == null) {
                            LATENCIES.set(sample,
                                    System.nanoTime() - appendStarted);
                        } else {
                            ERRORS.incrementAndGet();
                        }
                    });
            inFlight.add(observed);
            if (inFlight.size() >= maxAppInFlight) {
                inFlight.remove().get(remaining(deadline),
                        TimeUnit.NANOSECONDS);
            }
        }
        writer.flush();
        while (!inFlight.isEmpty()) {
            inFlight.remove().get(remaining(deadline),
                        TimeUnit.NANOSECONDS);
        }
        // end::e3-append-sample[]
        long elapsed = System.nanoTime() - started;
        long finishedEpochMillis = System.currentTimeMillis();
        long[] sorted = new long[RECORDS];
        StringBuilder raw = new StringBuilder("sample_index,sequence_no,append_ack_ns\n");
        for (int index = 0; index < RECORDS; index++) {
            sorted[index] = LATENCIES.get(index);
            require(sorted[index] > 0, "missing latency sample " + index);
            raw.append(index).append(',').append(WARMUP + index).append(',')
                    .append(sorted[index]).append('\n');
        }
        Files.writeString(output.resolve("latencies-" + runId + ".csv"), raw);
        Arrays.sort(sorted);
        RESULT.put("latency_samples", RECORDS);
        RESULT.put("write_started_epoch_ms", startedEpochMillis);
        RESULT.put("write_finished_epoch_ms", finishedEpochMillis);
        RESULT.put("write_elapsed_seconds", elapsed / 1_000_000_000.0);
        RESULT.put("write_records_per_second", RECORDS / (elapsed / 1_000_000_000.0));
        for (int percentile : List.of(50, 95, 99, 100)) {
            RESULT.put("append_ack_latency_p" + percentile + "_ms",
                    PerformanceBenchmarkApp.percentile(sorted, percentile) / 1_000_000.0);
        }
    }

    private static long remaining(long deadline) {
        long left = deadline - System.nanoTime();
        require(left > 0, "write deadline expired");
        return left;
    }

    private static int completedSamples() {
        int count = 0;
        for (int index = 0; index < RECORDS; index++) {
            if (LATENCIES.get(index) > 0) {
                count++;
            }
        }
        return count;
    }

    private static void verify(Admin admin, Table table, TablePath path,
            String runId, String payload) throws Exception {
        long before = admin.listOffsets(path, List.of(0), new OffsetSpec.LatestSpec())
                .all().get(15, TimeUnit.SECONDS).get(0);
        require(before == WARMUP + RECORDS, "unexpected latest offset: " + before);
        long count = 0;
        long sequenceSum = 0;
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        try (LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.subscribe(0, 0);
            while (count < before && System.nanoTime() < deadline) {
                ScanRecords polled = scanner.poll(Duration.ofMillis(200));
                for (ScanRecord record : polled) {
                    InternalRow value = record.getRow();
                    require(record.logOffset() == count, "offset mismatch at " + count);
                    require(value.getLong(0) == count, "sequence mismatch at " + count);
                    require(value.getString(1).toString().equals(eventId(runId, count)),
                            "event ID mismatch at " + count);
                    require(value.getString(2).toString().equals(payload),
                            "full payload mismatch at " + count);
                    sequenceSum += value.getLong(0);
                    count++;
                }
            }
        }
        require(count == before, "scan deadline or unexpected rows: " + count);
        long after = admin.listOffsets(path, List.of(0), new OffsetSpec.LatestSpec())
                .all().get(15, TimeUnit.SECONDS).get(0);
        require(before == after, "log changed during verification");
        RESULT.put("verified_rows", count);
        RESULT.put("verified_payloads", count);
        RESULT.put("verified_event_ids", count);
        RESULT.put("verified_offsets", count);
        RESULT.put("sequence_sum", sequenceSum);
        RESULT.put("latest_offset", after);
    }

    private static String digest(String value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String json(Map<String, Object> values) {
        List<String> fields = new ArrayList<>();
        values.forEach((key, value) -> fields.add("  " + quote(key) + ": "
                + (value instanceof String ? quote((String) value) : value.toString())));
        return "{\n" + String.join(",\n", fields) + "\n}\n";
    }

    private static String quote(String value) {
        return '"' + value.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t") + '"';
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
