package elp.realtime;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Base64;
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
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;

/** Durable copy of the Kafka DLQ. Clean event publication belongs to R5. */
public final class DlqArchive {
    private static final Namespace BRONZE = Namespace.of("bronze");
    private static final TableIdentifier DLQ = TableIdentifier.of(BRONZE, "shop_events_dlq");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "topic", Types.StringType.get()),
            Types.NestedField.required(2, "partition", Types.IntegerType.get()),
            Types.NestedField.required(3, "offset", Types.LongType.get()),
            Types.NestedField.required(4, "received_at", Types.LongType.get()),
            Types.NestedField.required(5, "classification", Types.StringType.get()),
            Types.NestedField.required(6, "reason", Types.StringType.get()),
            Types.NestedField.required(7, "raw_b64", Types.StringType.get()));

    private DlqArchive() {}

    static void attach(DataStream<String> rejected, String warehouse) throws Exception {
        Configuration hadoop = configuration();
        try (var catalog = new HadoopCatalog(hadoop, warehouse)) {
            if (!catalog.namespaceExists(BRONZE)) catalog.createNamespace(BRONZE);
            if (!catalog.tableExists(DLQ)) catalog.createTable(DLQ, SCHEMA);
        }
        DataStream<RowData> rows = rejected.<RowData>map(value -> {
            JsonNode envelope = RealtimeJob.JSON.readTree(value);
            JsonNode record = RealtimeJob.JSON.readTree(Base64.getDecoder().decode(envelope.path("body").asText()));
            return GenericRowData.of(StringData.fromString(record.path("topic").asText()),
                    record.path("partition").intValue(), record.path("offset").longValue(), record.path("received_at").longValue(),
                    StringData.fromString(record.path("classification").asText()), StringData.fromString(record.path("reason").asText()),
                    StringData.fromString(record.path("raw_b64").asText()));
        }).returns(RowData.class).uid("dlq-row-v1");
        var loader = TableLoader.fromCatalog(CatalogLoader.hadoop("local", hadoop, Map.of("warehouse", warehouse)), DLQ);
        FlinkSink.forRowData(rows).tableLoader(loader).uidPrefix("dlq-archive-v1").append();
    }

    private static Configuration configuration() {
        Configuration hadoop = new Configuration();
        hadoop.setClassLoader(Configuration.class.getClassLoader());
        hadoop.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        return hadoop;
    }

    /** Integration inspection prints metadata only, not quarantined payloads. */
    public static void main(String[] args) throws Exception {
        if (args.length != 3) throw new IllegalArgumentException("expected warehouse and half-open Kafka offset range");
        try (var catalog = new HadoopCatalog(configuration(), args[0])) {
            var matches = new ArrayList<JsonNode>();
            var table = catalog.loadTable(DLQ);
            try (var rows = IcebergGenerics.read(table).where(Expressions.and(
                    Expressions.greaterThanOrEqual("offset", Long.parseLong(args[1])),
                    Expressions.lessThan("offset", Long.parseLong(args[2])))).build()) {
                for (var row : rows) {
                    byte[] data = Base64.getDecoder().decode(row.getField("raw_b64").toString());
                    String sha = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(data));
                    matches.add(RealtimeJob.JSON.createObjectNode().put("topic", row.getField("topic").toString())
                            .put("partition", (Integer) row.getField("partition")).put("offset", (Long) row.getField("offset"))
                            .put("received_at", (Long) row.getField("received_at"))
                            .put("classification", row.getField("classification").toString()).put("reason", row.getField("reason").toString())
                            .put("raw_sha256", sha));
                }
            }
            matches.sort(Comparator.comparingLong(node -> node.path("offset").longValue()));
            System.out.println("DLQ_ARCHIVE=" + RealtimeJob.JSON.writeValueAsString(matches));
        }
    }
}
