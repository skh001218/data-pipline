package elp.realtime;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.OutputTag;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static elp.realtime.RealtimeJob.JSON;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class WindowEligibilityTest {
    private static final long BASE = 1_800_000;

    @Test
    void restoresPeakAndEmitsItsWatermarkOnTheFirstFullyLateRecord() throws Exception {
        var peakRecord = new StreamRecord<>(JSON.createObjectNode().put("event_ts", BASE + 210_000).toString());
        try (var before = classifierHarness(); var after = classifierHarness()) {
            before.open();
            before.processElement(peakRecord);
            after.initializeState(before.snapshot(1L, 0L));
            after.open();

            after.processElement(new StreamRecord<>(JSON.createObjectNode().put("event_ts", BASE - 1).toString()));
            after.processElement(new StreamRecord<>(JSON.createObjectNode().put("event_ts", BASE).toString()));
            List<String> records = after.extractOutputValues();
            assertEquals(2, records.size());
            JsonNode first = JSON.readTree(records.get(0));
            assertFlags(first, true, true);
            assertFlags(JSON.readTree(records.get(1)), true, false);
            assertEquals(BASE + 210_000, first.get("_peak_event_ts").longValue());

            var watermarks = new RealtimeJob.EventWatermarks();
            var emitted = new ArrayList<Long>();
            watermarks.onEvent(records.get(0), BASE - 1, new WatermarkOutput() {
                @Override public void emitWatermark(Watermark watermark) { emitted.add(watermark.getTimestamp()); }
                @Override public void markIdle() {}
                @Override public void markActive() {}
            });
            assertEquals(List.of(BASE + 179_999), emitted);
        }
    }

    @Test
    void avroEncoderStripsInternalFields() throws Exception {
        String probeSchema = """
                {"type":"record","name":"Probe","fields":[
                  {"name":"event_id","type":"string"},
                  {"name":"late_1m","type":["null","boolean"],"default":null},
                  {"name":"late_5m","type":["null","boolean"],"default":null},
                  {"name":"_peak_event_ts","type":["null","long"],"default":null}
                ]}
                """;
        String classified = JSON.createObjectNode().put("event_id", id(7))
                .put("late_1m", true).put("late_5m", false).put("_peak_event_ts", BASE).toString();
        JsonNode envelope = JSON.readTree(new RealtimeJob.EncodeEvent(probeSchema, 17).map(classified));
        GenericRecord decoded = decodeAvro(envelope, new GenericDatumReader<>(new Schema.Parser().parse(probeSchema)));
        assertEquals(id(7), decoded.get("event_id").toString());
        assertNull(decoded.get("late_1m"));
        assertNull(decoded.get("late_5m"));
        assertNull(decoded.get("_peak_event_ts"));
    }

    @Test
    void routesIndependentWindowVerdictsAndRecoversExactlyOnceBronze(@TempDir Path directory) throws Exception {
        List<String> input = List.of(
                raw(0, 0, 10_000, "purchase", 20), raw(1, 1, 11_000, "purchase", 10),
                raw(2, 2, 12_000, "purchase", 30), raw(3, 3, 13_000, "view", 1),
                raw(4, 4, 209_999, "view", 1), raw(5, 5, 14_000, "purchase", 20),
                raw(6, 6, 210_000, "view", 1), raw(7, 7, 15_000, "purchase", 30),
                raw(8, 8, 449_999, "view", 1), raw(9, 9, 16_000, "view", 1),
                raw(10, 10, 450_000, "view", 1), raw(11, 11, 17_000, "purchase", 1),
                raw(7, 12, 450_000, "purchase", 30), raw(13, 13, 800_001, "view", 1),
                rawEnvelope(14, new byte[0]));
        var env = StreamExecutionEnvironment.createLocalEnvironment(1);
        env.enableCheckpointing(200, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(directory.resolve("checkpoints").toUri().toString());
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(1, 0));
        var checked = env.addSource(new RestartingSource(input)).process(new RealtimeJob.ValidateRaw());
        var distinct = checked.keyBy(value -> JSON.readTree(value).get("event_id").textValue())
                .process(new RealtimeJob.Dedup());
        var classified = distinct.keyBy(value -> 0).process(new RealtimeJob.ClassifyLate());
        var timed = RealtimeJob.withEventTime(classified);
        var audits = checked.getSideOutput(RealtimeJob.AUDIT).union(distinct.getSideOutput(RealtimeJob.AUDIT),
                classified.getSideOutput(RealtimeJob.AUDIT));
        String schemaText = Files.readString(Path.of("../events.avsc"));
        var schema = new Schema.Parser().parse(schemaText);
        var reader = new GenericDatumReader<GenericRecord>(schema);

        String warehouse = directory.resolve("warehouse").toUri().toString();
        DlqArchive.attach(checked.getSideOutput(new OutputTag<String>("dlq") {}), warehouse);
        BronzeArchive.attach(classified, warehouse);

        var auditByOffset = new HashMap<Integer, JsonNode>();
        var avroIds = new HashSet<String>();
        var marts = new HashMap<String, JsonNode>();
        try (var results = WindowPipeline.build(timed).union(audits,
                RealtimeJob.avroEvents(timed, schemaText, 17)).executeAndCollect()) {
            while (results.hasNext()) {
                JsonNode row = JSON.readTree(results.next());
                switch (row.path("topic").asText()) {
                    case RealtimeJob.CLASSIFIED -> {
                        JsonNode audit = JSON.readTree(body(row));
                        assertNull(auditByOffset.put(audit.get("offset").intValue(), audit));
                    }
                    case RealtimeJob.EVENTS -> {
                        GenericRecord decoded = decodeAvro(row, reader);
                        assertTrue(avroIds.add(decoded.get("event_id").toString()));
                    }
                    default -> {
                        if (row.get("window_start").longValue() == BASE) {
                            String key = row.get("metric").asText() + "/" + row.get("dimension").asText();
                            marts.merge(key, row, (old, next) -> old.get("revision").longValue()
                                    > next.get("revision").longValue() ? old : next);
                        }
                    }
                }
            }
        }

        assertEquals(input.size(), auditByOffset.size());
        var expectedAvroIds = new HashSet<String>();
        for (int offset = 0; offset <= 11; offset++) {
            JsonNode audit = auditByOffset.get(offset);
            boolean late1m = Set.of(7, 9, 11).contains(offset);
            boolean late5m = offset == 11;
            assertEquals(late1m ? "late" : "accepted", audit.get("classification").textValue());
            assertEquals(id(offset), audit.get("event_id").textValue());
            assertFlags(audit, late1m, late5m);
            if (!late5m) expectedAvroIds.add(id(offset));
        }
        assertEquals(expectedAvroIds, avroIds);
        for (var rejection : Map.of(12, "duplicate", 13, "future", 14, "malformed").entrySet()) {
            JsonNode audit = auditByOffset.get(rejection.getKey());
            assertEquals(rejection.getValue(), audit.get("classification").textValue());
            assertFalse(audit.has("late_1m"));
            assertFalse(audit.has("late_5m"));
        }

        assertEquals(JSON.readTree("{\"count\":4}"), result(marts, "events_1m/purchase"));
        assertEquals(JSON.readTree("{\"purchase_count\":4,\"revenue\":\"4.00\"}"), result(marts, "revenue_1m/home"));
        assertEquals(9, result(marts, "active_users_5m/").get("count").intValue());
        JsonNode products = result(marts, "top_products_5m/").get("products");
        assertEquals(3, products.size());
        assertProduct(products.get(0), 20, 2);
        assertProduct(products.get(1), 30, 2);
        assertProduct(products.get(2), 10, 1);

        var bronzeIds = new HashSet<String>();
        var config = new Configuration();
        config.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        try (var catalog = new HadoopCatalog(config, warehouse);
                var rows = IcebergGenerics.read(catalog.loadTable(TableIdentifier.of("bronze", "shop_events"))).build()) {
            for (var row : rows) {
                String id = row.getField("event_id").toString();
                int offset = Math.toIntExact((Long) row.getField("offset"));
                assertTrue(bronzeIds.add(id));
                assertEquals(id(offset), id);
                JsonNode audit = auditByOffset.get(offset);
                assertEquals(audit.get("classification").textValue(), row.getField("classification").toString());
                JsonNode normalized = JSON.readTree(row.getField("normalized_json").toString());
                assertFlags(normalized, audit.get("late_1m").booleanValue(), audit.get("late_5m").booleanValue());
                assertFalse(normalized.has("_peak_event_ts"));
                assertFalse(normalized.has(BronzeArchive.SOURCE));
            }
        }
        expectedAvroIds.add(id(11));
        assertEquals(expectedAvroIds, bronzeIds);
    }

    private static KeyedOneInputStreamOperatorTestHarness<Integer, String, String> classifierHarness() throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new RealtimeJob.ClassifyLate()), value -> 0, Types.INT);
    }

    private static final class RestartingSource implements SourceFunction<String>, CheckpointedFunction, CheckpointListener {
        private static final int CHECKPOINT_CURSOR = 7;
        private final List<String> input;
        private transient ListState<Integer> savedCursor;
        private transient CountDownLatch checkpointComplete;
        private volatile long populatedCheckpoint = Long.MAX_VALUE;
        private volatile boolean running = true;
        private int cursor;

        RestartingSource(List<String> input) {
            this.input = input;
        }

        @Override public void initializeState(FunctionInitializationContext context) throws Exception {
            savedCursor = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("cursor", Types.INT));
            checkpointComplete = new CountDownLatch(1);
            for (int offset : savedCursor.get()) cursor = offset;
        }

        @Override public void snapshotState(FunctionSnapshotContext context) throws Exception {
            savedCursor.update(List.of(cursor));
            if (cursor == CHECKPOINT_CURSOR) populatedCheckpoint = Math.min(populatedCheckpoint, context.getCheckpointId());
        }

        @Override public void notifyCheckpointComplete(long checkpointId) {
            if (checkpointId >= populatedCheckpoint) checkpointComplete.countDown();
        }

        @Override public void run(SourceContext<String> context) throws Exception {
            if (cursor == 0) {
                synchronized (context.getCheckpointLock()) {
                    emitUntil(context, CHECKPOINT_CURSOR);
                }
                if (!checkpointComplete.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("checkpoint timed out");
                if (!running) return;
                synchronized (context.getCheckpointLock()) {
                    emitUntil(context, 10);
                    throw new IllegalStateException("fixture failure after checkpoint with uncommitted events in flight");
                }
            }
            synchronized (context.getCheckpointLock()) {
                emitUntil(context, input.size());
            }
        }

        private void emitUntil(SourceContext<String> context, int end) {
            while (running && cursor < end) context.collect(input.get(cursor++));
        }

        @Override public void cancel() {
            running = false;
            checkpointComplete.countDown();
        }
    }

    private static void assertFlags(JsonNode row, boolean late1m, boolean late5m) {
        assertTrue(row.path("late_1m").isBoolean());
        assertTrue(row.path("late_5m").isBoolean());
        assertEquals(late1m, row.get("late_1m").booleanValue());
        assertEquals(late5m, row.get("late_5m").booleanValue());
    }

    private static JsonNode result(Map<String, JsonNode> marts, String key) throws Exception {
        assertTrue(marts.containsKey(key), key);
        return JSON.readTree(marts.get(key).get("result").textValue());
    }

    private static void assertProduct(JsonNode row, long productId, long purchaseCount) {
        assertEquals(productId, row.get("product_id").longValue());
        assertEquals(purchaseCount, row.get("purchase_count").longValue());
    }

    private static byte[] body(JsonNode envelope) {
        return Base64.getDecoder().decode(envelope.get("body").textValue());
    }

    private static GenericRecord decodeAvro(JsonNode envelope, GenericDatumReader<GenericRecord> reader) throws Exception {
        byte[] bytes = body(envelope);
        assertEquals(0, bytes[0]);
        assertEquals(17, ByteBuffer.wrap(bytes, 1, 4).getInt());
        var decoder = DecoderFactory.get().binaryDecoder(bytes, 5, bytes.length - 5, null);
        GenericRecord record = reader.read(null, decoder);
        assertTrue(decoder.isEnd());
        return record;
    }

    private static String id(int fixtureId) {
        return "%064x".formatted(fixtureId);
    }

    private static String raw(int fixtureId, int offset, long relativeTime, String type, long productId) throws Exception {
        return rawEnvelope(offset, JSON.writeValueAsBytes(JSON.createObjectNode()
                .put("event_id", id(fixtureId)).put("event_ts", BASE + relativeTime).put("original_event_ts", BASE + relativeTime)
                .put("event_type", type).put("user_id", "user-" + fixtureId).put("user_session", "session-" + fixtureId)
                .put("product_id", productId).put("category_id", 1).put("category_code", "home.kitchen")
                .put("price", "1.00").put("data_origin", "replay")));
    }

    private static String rawEnvelope(int offset, byte[] raw) {
        return JSON.createObjectNode().put("topic", RealtimeJob.RAW).put("partition", 0).put("offset", offset)
                .put("received_at", BASE + 500_000).put("raw", Base64.getEncoder().encodeToString(raw)).toString();
    }
}
