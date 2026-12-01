package elp.r0;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;

public final class CheckpointProbe {
    private static final Namespace NAMESPACE = Namespace.of("probe");
    private static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "events");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "event_id", Types.StringType.get()));

    public static void main(String[] args) throws Exception {
        String run = args[0];
        if (!run.matches("r0_[a-f0-9]{12}")) {
            throw new IllegalArgumentException("Expected a unique R0 run name");
        }
        String root = "file:///opt/flink/rt-state/r0/" + run;
        String warehouse = root + "/warehouse";
        Configuration hadoop = new Configuration();
        hadoop.setClassLoader(Configuration.class.getClassLoader());
        hadoop.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        if (args.length == 2 && args[1].equals("read")) {
            readTable(hadoop, warehouse);
            return;
        }
        try (HadoopCatalog catalog = new HadoopCatalog(hadoop, warehouse)) {
            if (!catalog.tableExists(TABLE)) {
                catalog.createNamespace(NAMESPACE);
                catalog.createTable(TABLE, SCHEMA);
            }
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());
        // The Python driver triggers each checkpoint after observing the desired input.
        env.enableCheckpointing(600_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(20_000);
        env.getCheckpointConfig().setCheckpointStorage(root + "/checkpoints");
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        KafkaSource<String> kafka = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setTopics(run)
                .setGroupId(run)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        DataStream<String> events = env.fromSource(kafka, WatermarkStrategy.noWatermarks(), "r0-kafka")
                .uid("r0-kafka");
        DataStream<RowData> rows = events
                .map(value -> (RowData) GenericRowData.of(StringData.fromString(value.split(",", 2)[0])))
                .returns(RowData.class)
                .uid("r0-rows");
        TableLoader tableLoader = TableLoader.fromCatalog(
                CatalogLoader.hadoop("r0", hadoop, Map.of("warehouse", warehouse)), TABLE);
        FlinkSink.forRowData(rows).tableLoader(tableLoader).uidPrefix("r0-iceberg").append();
        events.addSink(new ClickHouseSink(run)).name("r0-clickhouse").uid("r0-clickhouse");
        env.execute("Iceberg checkpoint probe " + run);
    }

    private static void readTable(Configuration hadoop, String warehouse) throws Exception {
        try (HadoopCatalog catalog = new HadoopCatalog(hadoop, warehouse)) {
            Table table = catalog.loadTable(TABLE);
            List<String> ids = new ArrayList<>();
            try (var rows = IcebergGenerics.read(table).select("event_id").build()) {
                for (var row : rows) {
                    ids.add(row.getField("event_id").toString());
                }
            }
            ids.sort(String::compareTo);
            System.out.println("R0_ROWS=" + String.join(",", ids));
        }
    }

    private static final class ClickHouseSink extends RichSinkFunction<String> {
        private final String table;
        private transient HttpClient client;

        private ClickHouseSink(String table) {
            this.table = table;
        }

        @Override
        public void open(org.apache.flink.api.common.functions.OpenContext context) {
            client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        }

        @Override
        public void invoke(String value, Context context) throws Exception {
            String[] fields = value.split(",", 2);
            int revision = Integer.parseInt(fields[1]);
            String sql = "INSERT INTO rt." + table + " VALUES "
                    + "('events_1m', 0, 60000, 'view', " + revision + ", '" + revision
                    + "', 'provisional', 0, 'r0')";
            HttpRequest request = HttpRequest.newBuilder(URI.create("http://clickhouse:8123/?user=rt_local"))
                    .timeout(Duration.ofSeconds(5))
                    .POST(HttpRequest.BodyPublishers.ofString(sql))
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IllegalStateException("ClickHouse returned " + response.statusCode() + ": " + response.body());
            }
            System.out.println("R0_CLICKHOUSE=" + table + "/" + fields[0]);
        }
    }
}
