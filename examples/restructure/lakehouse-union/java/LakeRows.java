import java.util.ArrayList;
import java.util.Collections;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;

/** Read-only observation of rows physically present in the Paimon table. */
public class LakeRows {
    public static void main(String[] args) throws Exception {
        try (Catalog catalog = CatalogFactory.createCatalog(
                CatalogContext.create(new Path("file:///warehouse/paimon")))) {
            Table table = catalog.getTable(Identifier.create("commerce", "orders_latest"));
            ReadBuilder builder = table.newReadBuilder();
            ArrayList<String> rows = new ArrayList<>();
            try (RecordReader<InternalRow> reader = builder.newRead()
                    .createReader(builder.newScan().plan().splits())) {
                reader.forEachRemaining(row -> rows.add(String.join("|",
                        row.getString(0).toString(),
                        row.getString(1).toString(),
                        row.getString(2).toString(),
                        row.getDecimal(3, 12, 2).toString(),
                        row.getString(4).toString(),
                        Long.toString(row.getLong(5)),
                        java.time.Instant.ofEpochMilli(
                                row.getTimestamp(6, 3).getMillisecond()).toString())));
            }
            Collections.sort(rows);
            rows.forEach(System.out::println);
        }
    }
}
