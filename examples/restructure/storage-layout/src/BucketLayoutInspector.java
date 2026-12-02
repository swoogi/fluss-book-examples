import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Read-only observation of a fixed, quiescent Log Table; no hash reconstruction. */
public final class BucketLayoutInspector {
    private static final TablePath PATH =
            TablePath.of("commerce", "order_events_by_day");
    private static final Set<String> KEYS = Set.of(
            "ord-0001", "ord-0002", "ord-0003", "ord-0004",
            "ord-0010", "ord-0011", "ord-0014", "ord-0017");
    private static final List<Integer> BUCKETS = List.of(0, 1, 2, 3);

    public static void main(String[] args) throws Exception {
        String mode = args.length == 0 ? "rows" : args[0];
        require(Set.of("metadata", "rows").contains(mode), "mode: metadata|rows");
        Configuration configuration = new Configuration();
        configuration.setString("bootstrap.servers", "coordinator-server:9123");
        try (Connection connection = ConnectionFactory.createConnection(configuration);
                Admin admin = connection.getAdmin()) {
            TableInfo info = admin.getTableInfo(PATH).get(10, TimeUnit.SECONDS);
            require(info.getNumBuckets() == 4, "table bucket count must be 4");
            require(info.getBucketKeys().equals(List.of("order_id")), "bucket key");
            require(info.getPartitionKeys().equals(List.of("event_day")), "partition key");
            System.out.printf("TABLE|name=%s|id=%d|buckets=%d|bucket_keys=%s"
                            + "|partition_keys=%s%n",
                    PATH, info.getTableId(), info.getNumBuckets(),
                    info.getBucketKeys(), info.getPartitionKeys());
            List<PartitionInfo> partitions = new ArrayList<>(
                    admin.listPartitionInfos(PATH).get(10, TimeUnit.SECONDS));
            partitions.sort(Comparator.comparing(PartitionInfo::getPartitionName));
            require(partitions.size() == 2, "expected exactly two partitions");
            Set<String> days = new HashSet<>();
            for (PartitionInfo partition : partitions) {
                days.add(partition.getPartitionName());
                require(partition.getBucketCount() == 4, "partition bucket count");
                System.out.printf("PARTITION|day=%s|id=%d|buckets=%d|remote_dir=%s%n",
                        partition.getPartitionName(), partition.getPartitionId(),
                        partition.getBucketCount(), partition.getRemoteDataDir());
            }
            require(days.equals(Set.of("2026-08-05", "2026-08-06")), "partition dates");
            if (mode.equals("metadata")) {
                System.out.println("metadata=observed partitions=2 buckets_per_partition=4");
                return;
            }
            Map<String, Integer> firstDayBuckets = new HashMap<>();
            int total = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            try (Table table = connection.getTable(PATH)) {
                for (PartitionInfo partition : partitions) {
                    String day = partition.getPartitionName();
                    Map<Integer, Long> ends = admin.listOffsets(
                            PATH, day, BUCKETS, new OffsetSpec.LatestSpec())
                            .all().get(10, TimeUnit.SECONDS);
                    Set<String> seenKeys = new HashSet<>();
                    for (int bucket : BUCKETS) {
                        long end = ends.get(bucket);
                        require(end >= 0 && end <= 8, "unexpected end offset: " + end);
                        System.out.printf("OFFSET|day=%s|bucket=%d|latest_offset=%d%n",
                                day, bucket, end);
                        Set<Long> offsets = new HashSet<>();
                        if (end == 0) {
                            continue;
                        }
                        try (LogScanner scanner = table.newScan().createLogScanner()) {
                            scanner.subscribeFromBeginning(partition.getPartitionId(), bucket);
                            while (offsets.size() < end && System.nanoTime() < deadline) {
                                ScanRecords polled = scanner.poll(Duration.ofMillis(200));
                                for (TableBucket actual : polled.buckets()) {
                                    require(actual.getBucket() == bucket
                                                    && actual.getPartitionId().equals(
                                                            partition.getPartitionId())
                                                    && actual.getTableId() == info.getTableId(),
                                            "returned TableBucket does not match subscription");
                                    for (ScanRecord record : polled.records(actual)) {
                                        long offset = record.logOffset();
                                        require(offset >= 0 && offset < end,
                                                "input changed after offset snapshot");
                                        require(offsets.add(offset), "duplicate offset");
                                        InternalRow row = record.getRow();
                                        String key = row.getString(1).toString();
                                        require(row.getString(7).toString().equals(day),
                                                "row does not match partition");
                                        require(KEYS.contains(key) && seenKeys.add(key),
                                                "unexpected or duplicated order key: " + key);
                                        Integer prior = firstDayBuckets.putIfAbsent(key,
                                                actual.getBucket());
                                        require(prior == null || prior == actual.getBucket(),
                                                "same key mapped to different buckets");
                                        System.out.printf("ROW|day=%s|bucket=%d|offset=%d"
                                                        + "|event_id=%s|order_id=%s|event_type=%s"
                                                        + "|event_time=%s|customer_id=%s"
                                                        + "|amount=%s|address=%s%n",
                                                day, actual.getBucket(), offset,
                                                row.getString(0), key, row.getString(2),
                                                row.getTimestampLtz(3, 3), row.getString(4),
                                                row.getDecimal(5, 12, 2), row.getString(6));
                                        total++;
                                    }
                                }
                            }
                        }
                        require(offsets.size() == end,
                                "scan timeout: " + day + "/" + bucket);
                    }
                    require(seenKeys.equals(KEYS), "expected all eight keys in " + day);
                    Map<Integer, Long> after = admin.listOffsets(
                            PATH, day, BUCKETS, new OffsetSpec.LatestSpec())
                            .all().get(10, TimeUnit.SECONDS);
                    require(ends.equals(after), "input changed during observation");
                }
            }
            require(total == 16, "expected 16 rows, got " + total);
            System.out.println("layout=observed rows=16 partitions=2 key_bucket=actual"
                    + " offset_scope=partition_bucket");
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
