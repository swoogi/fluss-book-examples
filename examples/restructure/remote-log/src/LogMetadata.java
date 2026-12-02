import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import java.util.List;
import java.util.concurrent.TimeUnit;

/** Read-only table identity and earliest/latest offsets; no writer or scanner. */
public final class LogMetadata {
    public static void main(String[] args) {
        int status = 1;
        try {
            Configuration config = new Configuration();
            config.setString("bootstrap.servers", "coordinator-server:9123");
            Connection connection = ConnectionFactory.createConnection(config);
            // The short-lived observation process exits explicitly after its RPCs.
            // No background client thread can extend the outer command deadline.
            try (Admin admin = connection.getAdmin()) {
                TablePath path = TablePath.of("commerce", "order_event_archive");
                TableInfo info = admin.getTableInfo(path).get(10, TimeUnit.SECONDS);
                if (info.getNumBuckets() != 1) {
                    throw new IllegalStateException("Expected one Log Table bucket");
                }
                long earliest = admin.listOffsets(path, List.of(0),
                        new OffsetSpec.EarliestSpec()).all().get(10, TimeUnit.SECONDS).get(0);
                long latest = admin.listOffsets(path, List.of(0),
                        new OffsetSpec.LatestSpec()).all().get(10, TimeUnit.SECONDS).get(0);
                System.out.println("table_id=" + info.getTableId());
                System.out.println("table_path=" + path);
                System.out.println("bucket_id=0");
                System.out.println("earliest_offset=" + earliest);
                System.out.println("latest_offset_exclusive=" + latest);
                status = 0;
            }
        } catch (Exception error) {
            error.printStackTrace(System.err);
        }
        System.exit(status);
    }
}
