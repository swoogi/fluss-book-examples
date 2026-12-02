import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.lookup.LookupResult;
import org.apache.fluss.client.metadata.ActiveKvSnapshots;
import org.apache.fluss.client.metadata.KvSnapshotMetadata;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.KvSnapshotNotExistException;
import org.apache.fluss.fs.FsPathAndFileName;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;

import java.util.List;
import java.util.OptionalLong;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Read-only snapshot metadata and point lookup; never creates a snapshot or lease. */
public final class SnapshotInspector {
    private static final TablePath CURRENT = TablePath.of("commerce", "orders_current");
    private static final TablePath INPUTS = TablePath.of("commerce", "order_inputs");

    public static void main(String[] args) {
        int status = 1;
        try {
            run(args);
            status = 0;
        } catch (Exception error) {
            error.printStackTrace(System.err);
        }
        System.exit(status);
    }

    private static void run(String[] args) throws Exception {
        require(args.length > 0, "current | wait PREVIOUS_ID PREVIOUS_OFFSET"
                + " | status ID | state created|paid|deleted");
        Configuration configuration = new Configuration();
        configuration.setString("bootstrap.servers", "coordinator-server:9123");
        Connection connection = ConnectionFactory.createConnection(configuration);
        try (Admin admin = connection.getAdmin()) {
            TableInfo info = admin.getTableInfo(CURRENT).get(10, TimeUnit.SECONDS);
            require(info.getNumBuckets() == 1, "expected one PK bucket");
            System.out.println("table_id=" + info.getTableId());
            switch (args[0]) {
                case "current":
                    showLatest(admin);
                    break;
                case "wait":
                    require(args.length == 3, "wait PREVIOUS_ID PREVIOUS_OFFSET");
                    waitSnapshot(admin, Long.parseLong(args[1]), Long.parseLong(args[2]));
                    break;
                case "status":
                    require(args.length == 2, "status SNAPSHOT_ID");
                    showStatus(admin, info.getTableId(), Long.parseLong(args[1]));
                    break;
                case "state":
                    require(args.length == 2, "state created|paid|deleted");
                    verifyState(connection, admin, args[1]);
                    break;
                default:
                    throw new IllegalArgumentException("Unknown observation: " + args[0]);
            }
            ActiveKvSnapshots active = admin.listKvSnapshots(info.getTableId(), null)
                    .get(10, TimeUnit.SECONDS);
            System.out.println("active_snapshot_ids=" + new TreeSet<>(
                    active.getSnapshotIdsByBucket().getOrDefault(0, java.util.Set.of())));
            System.out.println("active_scope=retained_plus_lease_pinned");
            if (args[0].equals("status")) {
                boolean present = active.getSnapshotIdsByBucket()
                        .getOrDefault(0, java.util.Set.of()).contains(Long.parseLong(args[1]));
                System.out.println("target_snapshot_active=" + present);
            }
        } finally {
            closeConnection(connection);
        }
    }

    private static void showLatest(Admin admin) throws Exception {
        KvSnapshots latest = admin.getLatestKvSnapshots(CURRENT).get(10, TimeUnit.SECONDS);
        OptionalLong id = latest.getSnapshotId(0);
        if (id.isEmpty()) {
            System.out.println("snapshot_id=none");
            return;
        }
        printMetadata(admin, latest.getTableId(), id.getAsLong());
    }

    private static void waitSnapshot(Admin admin, long previous, long previousOffset)
            throws Exception {
        long target = offset(admin, CURRENT, new OffsetSpec.LatestSpec());
        require(target > previousOffset, "No new PK write: latest offset=" + target
                + " previous snapshot offset=" + previousOffset);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        ExecutionException lastMetadataError = null;
        while (System.nanoTime() < deadline) {
            KvSnapshots latest = admin.getLatestKvSnapshots(CURRENT)
                    .get(10, TimeUnit.SECONDS);
            OptionalLong id = latest.getSnapshotId(0);
            if (id.isPresent() && id.getAsLong() > previous) {
                try {
                    KvSnapshotMetadata snapshot = metadata(admin,
                            latest.getTableId(), id.getAsLong());
                    if (snapshot.getLogOffset() >= target) {
                        System.out.println("target_changelog_offset=" + target);
                        printMetadata(id.getAsLong(), snapshot);
                        System.out.println("snapshot_completion=observed");
                        return;
                    }
                } catch (ExecutionException error) {
                    // Another completion can subsume a snapshot between the two read RPCs.
                    lastMetadataError = error;
                    if (!(error.getCause() instanceof KvSnapshotNotExistException)) {
                        throw error;
                    }
                }
            }
            Thread.sleep(1000);
        }
        throw new IllegalStateException("No new completed snapshot covering target offset "
                + target + " observed within 60s; this is an observation deadline",
                lastMetadataError);
    }

    private static void showStatus(Admin admin, long tableId, long id) throws Exception {
        require(id >= 0, "snapshot ID must be nonnegative");
        try {
            printMetadata(admin, tableId, id);
            System.out.println("snapshot_status=retained snapshot_id=" + id);
        } catch (ExecutionException error) {
            if (!(error.getCause() instanceof KvSnapshotNotExistException)) {
                throw error;
            }
            System.out.println("snapshot_metadata_exception=" + error.getCause());
            System.out.println("snapshot_status=metadata_unavailable snapshot_id=" + id);
        }
    }

    private static KvSnapshotMetadata metadata(Admin admin, long tableId, long id)
            throws Exception {
        return admin.getKvSnapshotMetadata(new TableBucket(tableId, 0), id)
                .get(10, TimeUnit.SECONDS);
    }

    private static void printMetadata(Admin admin, long tableId, long id) throws Exception {
        printMetadata(id, metadata(admin, tableId, id));
    }

    private static void printMetadata(long id, KvSnapshotMetadata metadata) {
        System.out.printf("snapshot_id=%d log_offset=%d referenced_files=%d%n",
                id, metadata.getLogOffset(), metadata.getSnapshotFiles().size());
        for (FsPathAndFileName file : metadata.getSnapshotFiles()) {
            System.out.printf("snapshot_reference=%s local_name=%s%n",
                    file.getPath(), file.getFileName());
        }
    }

    private static void verifyState(Connection connection, Admin admin, String stage)
            throws Exception {
        int inputCount;
        int changeCount;
        switch (stage) {
            case "created": inputCount = 1; changeCount = 1; break;
            case "paid": inputCount = 2; changeCount = 3; break;
            case "deleted": inputCount = 2; changeCount = 4; break;
            default: throw new IllegalArgumentException("created|paid|deleted");
        }
        showOffsets(admin, INPUTS, inputCount);
        showOffsets(admin, CURRENT, changeCount);
        try (Table table = connection.getTable(CURRENT)) {
            GenericRow key = new GenericRow(1);
            key.setField(0, BinaryString.fromString("ord-00000001"));
            LookupResult result = table.newLookup().createLookuper().lookup(key)
                    .get(10, TimeUnit.SECONDS);
            InternalRow row = result.getSingletonRow();
            if (stage.equals("deleted")) {
                require(row == null, "current PK row must be absent after explicit DELETE");
                System.out.println("current_row=absent order_id=ord-00000001");
            } else {
                require(row != null, "current PK row is missing");
                String event = stage.equals("created") ? "e1" : "e3";
                require(row.getString(0).toString().equals("ord-00000001")
                                && row.getString(1).toString().equals("cus-000001")
                                && row.getString(2).toString().equals(stage)
                                && row.getDecimal(3, 12, 2).toBigDecimal()
                                        .compareTo(new java.math.BigDecimal("15000.00")) == 0
                                && row.getString(4).toString().equals(event),
                        "current PK payload mismatch");
                System.out.printf("current_row=%s customer_id=%s status=%s"
                                + " amount=%s last_event_id=%s%n",
                        row.getString(0), row.getString(1), row.getString(2),
                        row.getDecimal(3, 12, 2), row.getString(4));
            }
        }
        System.out.println("state=observed stage=" + stage);
    }

    private static void showOffsets(Admin admin, TablePath path, long expected)
            throws Exception {
        long earliest = offset(admin, path, new OffsetSpec.EarliestSpec());
        long latest = offset(admin, path, new OffsetSpec.LatestSpec());
        System.out.printf("OFFSETS|table=%s|bucket=0|earliest=%d|latest=%d%n",
                path, earliest, latest);
        require(earliest == 0 && latest == expected,
                "Unexpected offset range for fixed " + path + " fixture");
    }

    private static long offset(Admin admin, TablePath path, OffsetSpec spec)
            throws Exception {
        return admin.listOffsets(path, List.of(0), spec).all().get(10, TimeUnit.SECONDS)
                .get(0);
    }

    private static void closeConnection(Connection connection) throws Exception {
        ExecutorService closer = Executors.newSingleThreadExecutor(task -> {
            Thread thread = new Thread(task, "snapshot-inspector-close");
            thread.setDaemon(true);
            return thread;
        });
        try {
            closer.submit(() -> { connection.close(); return null; })
                    .get(5, TimeUnit.SECONDS);
        } finally {
            closer.shutdownNow();
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
