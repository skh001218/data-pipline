package elp.realtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;

public final class WindowPipeline {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String JOB_VERSION = "r3-v1";
    static final Duration ONE_MINUTE = Duration.ofMinutes(1);
    static final Duration FIVE_MINUTES = Duration.ofMinutes(5);
    private static final Duration ALLOWED_LATENESS = Duration.ofMillis(RealtimeJob.ALLOWED_LATENESS_MS);
    private static final TypeInformation<Tuple3<Long, Long, String>> RESULT_TYPE =
            Types.TUPLE(Types.LONG, Types.LONG, Types.STRING);

    private WindowPipeline() {
    }

    /**
     * Builds the four provisional marts from classified JSON records with Flink timestamps
     * and watermarks already assigned. The upstream classifier checks admission for both window
     * sizes. Each window emits provisional updates while retaining its event-time firing and
     * allowed-lateness behavior.
     */
    public static DataStream<String> build(DataStream<String> classified) {
        DataStream<Event> events = classified.map(WindowPipeline::parseEvent).returns(Event.class);
        DataStream<Event> oneMinute = events.filter(event -> !event.late1m);
        DataStream<Event> fiveMinutes = events.filter(event -> !event.late5m);
        DataStream<Event> oneMinutePurchases = oneMinute.filter(event -> "purchase".equals(event.eventType));
        DataStream<Event> fiveMinutePurchases = fiveMinutes.filter(event -> "purchase".equals(event.eventType));

        return window(oneMinute, event -> event.eventType, ONE_MINUTE, "events_1m", new EventCount(), Types.LONG)
                .union(
                        window(oneMinutePurchases, event -> event.categoryTop, ONE_MINUTE,
                                "revenue_1m", new Revenue(), Types.TUPLE(Types.LONG, Types.BIG_DEC)),
                        window(fiveMinutes, event -> "", FIVE_MINUTES,
                                "active_users_5m", new ActiveUsers(), Types.MAP(Types.STRING, Types.BOOLEAN)),
                        window(fiveMinutePurchases, event -> "", FIVE_MINUTES,
                                "top_products_5m", new TopProducts(), Types.MAP(Types.LONG, Types.LONG)));
    }

    private static <T> DataStream<String> window(
            DataStream<Event> events, KeySelector<Event, String> dimension, Duration size, String metric,
            Metric<T> aggregate, TypeInformation<T> valueType) {
        return events.keyBy(dimension)
                .window(TumblingEventTimeWindows.of(size))
                .allowedLateness(ALLOWED_LATENESS)
                .trigger(new ProvisionalTrigger())
                .aggregate(aggregate, new WriteRow(metric), Types.TUPLE(Types.LONG, Types.LONG, valueType),
                        RESULT_TYPE, Types.STRING)
                .name(metric);
    }

    private static Event parseEvent(String classified) throws IOException {
        JsonNode json = JSON.readTree(classified);
        Event event = new Event();
        event.late1m = json.get(RealtimeJob.LATE_1M).booleanValue();
        event.late5m = json.get(RealtimeJob.LATE_5M).booleanValue();
        event.eventType = json.get("event_type").textValue();
        event.userKey = json.get("user_key").textValue();
        event.productId = json.get("product_id").longValue();
        event.categoryTop = json.path("category_top").asText("");
        event.price = new BigDecimal(json.get("price").textValue());
        event.receivedAt = json.get("received_at").longValue();
        event.offset = json.get("offset").longValue();
        return event;
    }

    /** Flink POJO for the fields used by the aggregate operators. */
    public static final class Event {
        public boolean late1m;
        public boolean late5m;
        public String eventType;
        public String userKey;
        public long productId;
        public String categoryTop;
        public BigDecimal price;
        public long receivedAt;
        public long offset;
    }

    private abstract static class Metric<T>
            implements AggregateFunction<Event, Tuple3<Long, Long, T>, Tuple3<Long, Long, String>> {
        abstract T empty();

        abstract T accumulate(T value, Event event);

        abstract T combine(T left, T right);

        abstract ObjectNode result(T value);

        @Override
        public Tuple3<Long, Long, T> createAccumulator() {
            return Tuple3.of(Long.MIN_VALUE, Long.MIN_VALUE, empty());
        }

        @Override
        public Tuple3<Long, Long, T> add(Event event, Tuple3<Long, Long, T> accumulator) {
            accumulator.f0 = Math.max(accumulator.f0, event.offset);
            accumulator.f1 = Math.max(accumulator.f1, event.receivedAt);
            accumulator.f2 = accumulate(accumulator.f2, event);
            return accumulator;
        }

        @Override
        public Tuple3<Long, Long, T> merge(Tuple3<Long, Long, T> left, Tuple3<Long, Long, T> right) {
            return Tuple3.of(Math.max(left.f0, right.f0), Math.max(left.f1, right.f1),
                    combine(left.f2, right.f2));
        }

        @Override
        public Tuple3<Long, Long, String> getResult(Tuple3<Long, Long, T> accumulator) {
            return Tuple3.of(accumulator.f0, accumulator.f1, result(accumulator.f2).toString());
        }
    }

    private static final class EventCount extends Metric<Long> {
        @Override
        Long empty() {
            return 0L;
        }

        @Override
        Long accumulate(Long value, Event event) {
            return value + 1;
        }

        @Override
        Long combine(Long left, Long right) {
            return left + right;
        }

        @Override
        ObjectNode result(Long value) {
            return JSON.createObjectNode().put("count", value);
        }
    }

    private static final class Revenue extends Metric<Tuple2<Long, BigDecimal>> {
        @Override
        Tuple2<Long, BigDecimal> empty() {
            return Tuple2.of(0L, new BigDecimal("0.00"));
        }

        @Override
        Tuple2<Long, BigDecimal> accumulate(
                Tuple2<Long, BigDecimal> value, Event event) {
            value.f0++;
            value.f1 = value.f1.add(event.price);
            return value;
        }

        @Override
        Tuple2<Long, BigDecimal> combine(
                Tuple2<Long, BigDecimal> left,
                Tuple2<Long, BigDecimal> right) {
            return Tuple2.of(left.f0 + right.f0, left.f1.add(right.f1));
        }

        @Override
        ObjectNode result(Tuple2<Long, BigDecimal> value) {
            return JSON.createObjectNode().put("purchase_count", value.f0).put("revenue", value.f1.toPlainString());
        }
    }

    private static final class ActiveUsers extends Metric<Map<String, Boolean>> {
        @Override
        Map<String, Boolean> empty() {
            return new HashMap<>();
        }

        @Override
        Map<String, Boolean> accumulate(Map<String, Boolean> users, Event event) {
            users.put(event.userKey, true);
            return users;
        }

        @Override
        Map<String, Boolean> combine(Map<String, Boolean> left, Map<String, Boolean> right) {
            left.putAll(right);
            return left;
        }

        @Override
        ObjectNode result(Map<String, Boolean> users) {
            return JSON.createObjectNode().put("count", users.size());
        }
    }

    private static final class TopProducts extends Metric<Map<Long, Long>> {
        @Override
        Map<Long, Long> empty() {
            return new HashMap<>();
        }

        @Override
        Map<Long, Long> accumulate(Map<Long, Long> products, Event event) {
            products.merge(event.productId, 1L, Long::sum);
            return products;
        }

        @Override
        Map<Long, Long> combine(Map<Long, Long> left, Map<Long, Long> right) {
            right.forEach((id, count) -> left.merge(id, count, Long::sum));
            return left;
        }

        @Override
        ObjectNode result(Map<Long, Long> products) {
            ObjectNode result = JSON.createObjectNode();
            ArrayNode top = result.putArray("products");
            products.entrySet().stream()
                    .sorted(Comparator.<Map.Entry<Long, Long>>comparingLong(Map.Entry::getValue).reversed()
                            .thenComparingLong(Map.Entry::getKey))
                    .limit(10)
                    .forEach(entry -> top.addObject()
                            .put("product_id", entry.getKey())
                            .put("purchase_count", entry.getValue()));
            return result;
        }
    }

    private static final class WriteRow
            extends ProcessWindowFunction<Tuple3<Long, Long, String>, String, String, TimeWindow> {
        private final String metric;

        private WriteRow(String metric) {
            this.metric = metric;
        }

        @Override
        public void process(String dimension, Context context, Iterable<Tuple3<Long, Long, String>> values,
                            Collector<String> out) {
            Tuple3<Long, Long, String> value = values.iterator().next();
            out.collect(JSON.createObjectNode()
                    .put("metric", metric)
                    .put("window_start", context.window().getStart())
                    .put("window_end", context.window().getEnd())
                    .put("dimension", dimension)
                    .put("revision", value.f0)
                    .put("result", value.f2)
                    .put("status", "provisional")
                    .put("updated_at", value.f1)
                    .put("job_version", JOB_VERSION)
                    .toString());
        }
    }
}
