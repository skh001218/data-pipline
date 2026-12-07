package elp.realtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;

/** Checkpointed copy of the validated, deduplicated events used for daily close. */
public final class BronzeArchive {
    static final String SOURCE = "_bronze_source";
    private static final TableIdentifier EVENTS = TableIdentifier.of(Namespace.of("bronze"), "shop_events");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "event_id", Types.StringType.get()),
            Types.NestedField.required(2, "event_ts", Types.LongType.get()),
            Types.NestedField.required(3, "classification", Types.StringType.get()),
            Types.NestedField.required(4, "normalized_json", Types.StringType.get()),
            Types.NestedField.required(5, "raw_b64", Types.StringType.get()),
            Types.NestedField.required(6, "topic", Types.StringType.get()),
            Types.NestedField.required(7, "partition", Types.IntegerType.get()),
            Types.NestedField.required(8, "offset", Types.LongType.get()),
            Types.NestedField.required(9, "received_at", Types.LongType.get()));

    private BronzeArchive() {}

    static void attach(DataStream<String> classified, String warehouse) throws Exception {
        Configuration hadoop = configuration();
        try (var catalog = new HadoopCatalog(hadoop, warehouse)) {
            // The DLQ attachment has initialized the shared bronze namespace.
            if (!catalog.tableExists(EVENTS)) catalog.createTable(EVENTS, SCHEMA);
        }
        // One append per classified event, with the legacy classification derived from the 1m verdict.
        DataStream<RowData> rows = classified.map(BronzeArchive::toRow)
                .returns(RowData.class).uid("bronze-accepted-row-v1");
        var loader = TableLoader.fromCatalog(CatalogLoader.hadoop("local", hadoop, Map.of("warehouse", warehouse)), EVENTS);
        // The Iceberg committer publishes the append on checkpoint completion.
        FlinkSink.forRowData(rows).tableLoader(loader).uidPrefix("bronze-archive-v1").append();
    }

    private static RowData toRow(String value) throws IOException {
        ObjectNode normalized = (ObjectNode) RealtimeJob.JSON.readTree(value);
        JsonNode source = normalized.get(SOURCE);
        String classification = RealtimeJob.legacyClassification(normalized.get(RealtimeJob.LATE_1M).booleanValue());
        normalized.retain("event_id", "event_ts", "original_event_ts", "event_type", "user_key", "session_key",
                "product_id", "category_id", "category_top", "brand", "price", "price_band", "data_origin",
                "received_at", "offset", RealtimeJob.LATE_1M, RealtimeJob.LATE_5M);
        return GenericRowData.of(StringData.fromString(normalized.get("event_id").textValue()),
                normalized.get("event_ts").longValue(), StringData.fromString(classification),
                StringData.fromString(normalized.toString()), StringData.fromString(source.get("raw_b64").textValue()),
                StringData.fromString(source.get("topic").textValue()), source.get("partition").intValue(),
                normalized.get("offset").longValue(), normalized.get("received_at").longValue());
    }

    private static Configuration configuration() {
        Configuration hadoop = new Configuration();
        hadoop.setClassLoader(Configuration.class.getClassLoader());
        hadoop.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        return hadoop;
    }

    /** Read committed rows, optionally identifying the exact Iceberg snapshot scanned for a UTC date. */
    public static void main(String[] args) throws Exception {
        if (args.length < 2 || args.length > 4) {
            throw new IllegalArgumentException(
                    "usage: BronzeArchive <warehouse> <date [--snapshot] | start end | date start end>");
        }
        boolean pinSnapshot = args.length == 3 && "--snapshot".equals(args[2]);
        Expression filter = Expressions.alwaysTrue();
        if (args.length == 2 || args.length == 4 || pinSnapshot) {
            LocalDate date = LocalDate.parse(args[1]);
            long start = date.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            long end = date.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            filter = Expressions.and(Expressions.greaterThanOrEqual("event_ts", start), Expressions.lessThan("event_ts", end));
        }
        if (args.length >= 3 && !pinSnapshot) {
            long start = Long.parseLong(args[args.length - 2]);
            long end = Long.parseLong(args[args.length - 1]);
            if (start < 0 || end < start) throw new IllegalArgumentException("invalid Kafka offset range");
            filter = Expressions.and(filter, Expressions.and(
                    Expressions.greaterThanOrEqual("offset", start), Expressions.lessThan("offset", end)));
        }

        var matches = new ArrayList<ObjectNode>();
        long snapshotId = 0;
        try (var catalog = new HadoopCatalog(configuration(), args[0])) {
            var table = catalog.loadTable(EVENTS);
            var scan = IcebergGenerics.read(table).where(filter);
            if (pinSnapshot) {
                var snapshot = table.currentSnapshot();
                if (snapshot == null) throw new IllegalStateException("Bronze archive has no committed snapshot");
                snapshotId = snapshot.snapshotId();
                scan.useSnapshot(snapshotId);
            }
            try (var rows = scan.build()) {
                for (var row : rows) {
                    matches.add(RealtimeJob.JSON.createObjectNode()
                            .put("event_id", row.getField("event_id").toString())
                            .put("event_ts", (Long) row.getField("event_ts"))
                            .put("classification", row.getField("classification").toString())
                            .put("normalized_json", row.getField("normalized_json").toString())
                            .put("raw_b64", row.getField("raw_b64").toString())
                            .put("topic", row.getField("topic").toString())
                            .put("partition", (Integer) row.getField("partition"))
                            .put("offset", (Long) row.getField("offset"))
                            .put("received_at", (Long) row.getField("received_at")));
                }
            }
        }
        matches.sort(Comparator.comparing((ObjectNode row) -> row.get("topic").textValue())
                .thenComparingInt(row -> row.get("partition").intValue())
                .thenComparingLong(row -> row.get("offset").longValue()));
        if (pinSnapshot) {
            var payload = RealtimeJob.JSON.createObjectNode().put("snapshot_id", snapshotId);
            payload.putArray("rows").addAll(matches);
            System.out.println("BRONZE_SNAPSHOT=" + RealtimeJob.JSON.writeValueAsString(payload));
        } else {
            System.out.println("BRONZE_ROWS=" + RealtimeJob.JSON.writeValueAsString(matches));
        }
    }
}
