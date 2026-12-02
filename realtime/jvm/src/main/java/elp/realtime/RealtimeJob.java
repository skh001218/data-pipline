package elp.realtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

/** Streaming validation, provisional marts, and checkpointed bronze publication. */
public final class RealtimeJob {
    static final ObjectMapper JSON = new ObjectMapper();
    static final String RAW = "shop.events.raw";
    static final String EVENTS = "shop.events";
    static final String CLASSIFIED = "shop.events.classified";
    static final String DLQ = "shop.events.dlq";
    static final String DEFAULT_WAREHOUSE = "file:///opt/flink/rt-state/warehouse";
    static final long OUT_OF_ORDER_MS = 30_000;
    static final long ALLOWED_LATENESS_MS = 120_000;
    static final long MAX_FUTURE_MS = 300_000;
    static final String LATE_1M = "late_1m";
    static final String LATE_5M = "late_5m";
    static final OutputTag<String> AUDIT = new OutputTag<String>("audit") {};
    private static final OutputTag<String> REJECTED = new OutputTag<String>("dlq") {};

    private RealtimeJob() {}

    public static void main(String[] args) throws Exception {
        ParameterTool options = ParameterTool.fromArgs(args);
        String broker = options.get("broker", "kafka:9092");
        String group = options.get("group", "elp-rt-v1");
        String outputSuffix = options.get("probe-output-suffix", "");
        if (!outputSuffix.isEmpty() && !outputSuffix.matches("probe-[0-9a-f]{12}")) {
            throw new IllegalArgumentException("invalid test topic suffix");
        }
        String schema = Files.readString(Path.of(options.get("schema", "/jobs-config/events.avsc")));
        int schemaId = registerSchema(options.get("registry", "http://registry:8081"), schema);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // The single raw partition gives Kafka offsets a replay-stable revision order.
        env.setParallelism(1);
        env.enableCheckpointing(options.getLong("checkpoint-ms", 60_000), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(options.get(
                "checkpoint-path", "file:///opt/flink/rt-state/checkpoints"));
        env.getCheckpointConfig().setCheckpointTimeout(120_000);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 2_000L));
        env.getConfig().setAutoWatermarkInterval(1_000L);

        OffsetsInitializer start = options.has("start-offset")
                ? OffsetsInitializer.offsets(Map.of(new TopicPartition(RAW, 0), options.getLong("start-offset")))
                : OffsetsInitializer.earliest();
        KafkaSource<String> source = KafkaSource.<String>builder().setBootstrapServers(broker)
                .setTopics(RAW).setGroupId(group).setStartingOffsets(start)
                .setProperty("isolation.level", "read_committed")
                .setDeserializer(new RawRecord()).build();
        SingleOutputStreamOperator<String> checked = env.fromSource(source, WatermarkStrategy.noWatermarks(), RAW)
                .uid("raw-kafka-v1").process(new ValidateRaw()).name("validate and protect identifiers").uid("validate-v1");
        SingleOutputStreamOperator<String> distinct = checked.keyBy(s -> JSON.readTree(s).path("event_id").asText())
                .process(new Dedup()).name("24h event ID dedup").uid("dedup-v1");
        SingleOutputStreamOperator<String> classified = distinct.keyBy(event -> 0)
                .process(new ClassifyLate()).name("classify window eligibility").uid("late-v1");
        SingleOutputStreamOperator<String> timed = withEventTime(classified);
        String warehouse = options.get("warehouse", DEFAULT_WAREHOUSE);
        DlqArchive.attach(checked.getSideOutput(REJECTED), warehouse);
        BronzeArchive.attach(classified, warehouse);
        DataStream<String> kafkaRecords = checked.getSideOutput(AUDIT).union(distinct.getSideOutput(AUDIT),
                classified.getSideOutput(AUDIT), checked.getSideOutput(REJECTED),
                avroEvents(timed, schema, schemaId));
        kafkaRecords.sinkTo(KafkaSink.<String>builder().setBootstrapServers(broker)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).setTransactionalIdPrefix(group + "-out")
                .setProperty("transaction.timeout.ms", "600000")
                .setProperty("max.request.size", "2097152")
                .setRecordSerializer((item, ctx, timestamp) -> {
                    try {
                        JsonNode msg = JSON.readTree(item);
                        String topic = msg.path("topic").asText();
                        return new ProducerRecord<>(outputSuffix.isEmpty() ? topic : topic + "." + outputSuffix,
                                msg.path("key").asText().getBytes(StandardCharsets.UTF_8),
                                Base64.getDecoder().decode(msg.path("body").asText()));
                    } catch (IOException err) {
                        throw new IllegalStateException("invalid internal Kafka record", err);
                    }
                }).build()).name("checkpointed Kafka outputs").uid("out-kafka-v1");
        RichSinkFunction<String> mart = new MartSink(options.get("clickhouse", "http://clickhouse:8123"),
                options.get("clickhouse-user", "rt_local"), options.get("redis", "redis"),
                options.getInt("redis-port", 6379));
        if (options.has("fault-mode")) {
            mart = new RecoveryProbeSink(mart, options.get("fault-mode"), options.getRequired("probe-run"));
        }
        WindowPipeline.build(timed).addSink(mart).name("ClickHouse and Redis").uid("mart-v1");
        env.execute("elp realtime events");
    }

    static SingleOutputStreamOperator<String> withEventTime(DataStream<String> classified) {
        WatermarkStrategy<String> strategy = WatermarkStrategy.<String>forGenerator(ctx -> new EventWatermarks())
                .withTimestampAssigner((event, prior) -> eventTime(event))
                .withIdleness(Duration.ofSeconds(60));
        return classified.assignTimestampsAndWatermarks(strategy).name("bounded event time").uid("watermark-v1");
    }

    static DataStream<String> avroEvents(DataStream<String> classified, String schema, int schemaId) {
        return classified.filter(value -> {
            JsonNode row = JSON.readTree(value);
            return !row.get(LATE_1M).booleanValue() || !row.get(LATE_5M).booleanValue();
        }).name("accept in either window").map(new EncodeEvent(schema, schemaId)).name("Avro encode").uid("avro-v1");
    }

    static final class RawRecord implements KafkaRecordDeserializationSchema<String> {
        @Override public TypeInformation<String> getProducedType() { return TypeInformation.of(String.class); }
        @Override public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<String> out) {
            // Kafka LogAppendTime is stable across retries and keeps future classification reproducible.
            if (record.timestampType() != org.apache.kafka.common.record.TimestampType.LOG_APPEND_TIME) {
                throw new IllegalStateException("raw topic must use Kafka LogAppendTime");
            }
            if (record.partition() != 0) {
                throw new IllegalStateException("R0–R4 require one partition for ordered mart revisions");
            }
            ObjectNode item = JSON.createObjectNode().put("topic", record.topic()).put("partition", record.partition())
                    .put("offset", record.offset()).put("received_at", record.timestamp());
            item.put("raw", Base64.getEncoder().encodeToString(record.value() == null ? new byte[0] : record.value()));
            out.collect(item.toString());
        }
    }

    static final class ValidateRaw extends ProcessFunction<String, String> {
        @Override public void processElement(String record, Context ctx, Collector<String> out) throws Exception {
            JsonNode item = JSON.readTree(record);
            byte[] raw = Base64.getDecoder().decode(item.path("raw").asText());
            ObjectNode parsed;
            try {
                parsed = (ObjectNode) EventCodec.parse(raw);
            } catch (IllegalArgumentException bad) {
                reject(ctx, item, raw, null, "malformed", bad.getMessage());
                return;
            }
            String id = parsed.path("event_id").asText();
            long receivedAt = item.path("received_at").longValue();
            if (parsed.path("event_ts").longValue() > receivedAt + MAX_FUTURE_MS) {
                reject(ctx, item, raw, id, "future", "event_ts exceeds Kafka append time by more than five minutes");
                return;
            }
            String category = parsed.path("category_code").asText("").split("\\.", 2)[0];
            if (category.isEmpty()) parsed.putNull("category_top");
            else parsed.put("category_top", category);
            java.math.BigDecimal price = new java.math.BigDecimal(parsed.path("price").asText());
            parsed.put("price_band", price.signum() < 0 ? "negative" : price.compareTo(java.math.BigDecimal.valueOf(100)) < 0
                    ? "under_100" : price.compareTo(java.math.BigDecimal.valueOf(500)) < 0 ? "100_to_499" : "500_plus");
            parsed.putObject(BronzeArchive.SOURCE).put("raw_b64", item.path("raw").textValue())
                    .put("topic", item.path("topic").textValue()).put("partition", item.path("partition").intValue());
            parsed.put("user_key", hash("user", parsed.remove("user_id").asText()));
            parsed.put("session_key", hash("session", parsed.remove("user_session").asText()));
            parsed.remove("category_code");
            parsed.put("received_at", receivedAt);
            parsed.put("offset", item.path("offset").longValue());
            out.collect(parsed.toString());
        }

        private void reject(Context ctx, JsonNode item, byte[] raw, String id, String label, String reason) {
            long offset = item.path("offset").longValue();
            ctx.output(REJECTED, envelope(DLQ, RAW + ":0:" + offset, EventCodec.dlq(raw, RAW, 0, offset,
                    item.path("received_at").longValue(), label, reason == null ? label : reason)));
            ctx.output(AUDIT, audit(id, offset, label));
        }
    }

    static final class Dedup extends KeyedProcessFunction<String, String, String> {
        private transient ValueState<Boolean> seen;
        @Override public void open(Configuration config) {
            ValueStateDescriptor<Boolean> desc = new ValueStateDescriptor<>("seen", Boolean.class);
            desc.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofHours(24))
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired).build());
            seen = getRuntimeContext().getState(desc);
        }
        @Override public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
            if (seen.value() != null) {
                JsonNode row = JSON.readTree(value);
                ctx.output(AUDIT, audit(ctx.getCurrentKey(), row.path("offset").longValue(), "duplicate"));
            } else {
                seen.update(Boolean.TRUE);
                out.collect(value);
            }
        }
    }

    static final class EventWatermarks implements WatermarkGenerator<String> {
        @Override public void onEvent(String event, long timestamp, WatermarkOutput out) {
            try {
                long peak = JSON.readTree(event).get("_peak_event_ts").longValue();
                // Punctuate the single partition using the replay-stable, checkpointed peak.
                out.emitWatermark(new Watermark(peak - OUT_OF_ORDER_MS - 1L));
            } catch (IOException err) {
                throw new IllegalStateException("invalid internal watermark basis", err);
            }
        }
        @Override public void onPeriodicEmit(WatermarkOutput out) { /* idleness wrapper still uses its timer */ }
    }

    static final class ClassifyLate extends KeyedProcessFunction<Integer, String, String> {
        private transient ValueState<Long> peakTime;

        @Override public void open(Configuration config) {
            peakTime = getRuntimeContext().getState(new ValueStateDescriptor<>("peak-event-time", Long.class));
        }

        @Override public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
            ObjectNode row = (ObjectNode) JSON.readTree(value);
            long time = row.path("event_ts").longValue();
            Long peak = peakTime.value();
            long watermark = peak == null ? Long.MIN_VALUE : peak - OUT_OF_ORDER_MS - 1L;
            boolean late1m = isLate(time, watermark, WindowPipeline.ONE_MINUTE.toMillis());
            boolean late5m = isLate(time, watermark, WindowPipeline.FIVE_MINUTES.toMillis());
            long nextPeak = peak == null ? time : Math.max(time, peak);
            if (peak == null || nextPeak > peak) peakTime.update(nextPeak);

            String id = row.path("event_id").asText();
            long offset = row.path("offset").longValue();
            ObjectNode audit = auditRow(id, offset, legacyClassification(late1m))
                    .put(LATE_1M, late1m).put(LATE_5M, late5m);
            ctx.output(AUDIT, auditEnvelope(offset, audit));
            out.collect(row.put(LATE_1M, late1m).put(LATE_5M, late5m).put("_peak_event_ts", nextPeak).toString());
        }

        private static boolean isLate(long timestamp, long watermark, long windowMs) {
            long start = timestamp - timestamp % windowMs;
            // Flink removes the window at its max timestamp plus allowed lateness.
            return watermark >= start && watermark - start >= windowMs - 1L + ALLOWED_LATENESS_MS;
        }
    }

    static final class EncodeEvent implements MapFunction<String, String> {
        private final String text;
        private final int id;
        private transient Schema schema;
        EncodeEvent(String text, int id) { this.text = text; this.id = id; }
        @Override public String map(String value) throws Exception {
            if (schema == null) schema = new Schema.Parser().parse(text);
            ObjectNode row = (ObjectNode) JSON.readTree(value);
            row.remove(List.of(BronzeArchive.SOURCE, "offset", "_peak_event_ts", LATE_1M, LATE_5M));
            return envelope(EVENTS, row.path("user_key").asText(), EventCodec.avro(row, schema, id));
        }
    }

    private static long eventTime(String value) {
        try { return JSON.readTree(value).path("event_ts").longValue(); }
        catch (IOException err) { throw new IllegalStateException("invalid internal event", err); }
    }

    private static String hash(String kind, String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest((kind + "\0" + value).getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException err) { throw new IllegalStateException(err); }
    }

    private static String audit(String id, long offset, String label) {
        return auditEnvelope(offset, auditRow(id, offset, label));
    }

    private static ObjectNode auditRow(String id, long offset, String label) {
        return JSON.createObjectNode().put("offset", offset).put("classification", label).put("event_id", id);
    }

    private static String auditEnvelope(long offset, ObjectNode row) {
        return envelope(CLASSIFIED, RAW + ":0:" + offset, row.toString().getBytes(StandardCharsets.UTF_8));
    }

    static String legacyClassification(boolean late1m) {
        return late1m ? "late" : "accepted";
    }

    private static String envelope(String topic, String key, byte[] bytes) {
        return JSON.createObjectNode().put("topic", topic).put("key", key)
                .put("body", Base64.getEncoder().encodeToString(bytes)).toString();
    }

    static int registerSchema(String registry, String schema) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(registry + "/subjects/" + EVENTS + "-value/versions"))
                .timeout(Duration.ofSeconds(15)).header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.createObjectNode().put("schema", schema).toString())).build();
        var response = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
                .send(request, HttpResponse.BodyHandlers.ofString());
        JsonNode body = JSON.readTree(response.body());
        if (response.statusCode() != 200 || !body.path("id").canConvertToInt()) {
            throw new IOException("schema registry rejected event schema: HTTP " + response.statusCode());
        }
        return body.path("id").intValue();
    }
}
