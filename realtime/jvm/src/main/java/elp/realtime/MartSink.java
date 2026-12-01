package elp.realtime;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;

/** Synchronous writes let a failed sink record fail the Flink task. */
public class MartSink extends RichSinkFunction<String> {
    private static final long serialVersionUID = 1L;
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String TOP_PRODUCTS = "top_products_5m";
    private static final String INSERT = """
            INSERT INTO rt.window_revisions
            (metric, window_start, window_end, dimension, revision, result, status, updated_at, job_version)
            SETTINGS async_insert = 0 FORMAT JSONEachRow
            """;
    // Compare canonical decimal strings to retain precision above Lua's 2^53 limit.
    // The same script can hydrate this hash from a ClickHouse FINAL row.
    private static final String UPDATE_LATEST = """
            local function greater(a, b)
                return #a > #b or (#a == #b and a > b)
            end
            local current = redis.call('HMGET', KEYS[1], 'window_start', 'revision')
            if not current[1] or greater(ARGV[1], current[1])
                or (ARGV[1] == current[1] and greater(ARGV[2], current[2])) then
                redis.call('HSET', KEYS[1], 'window_start', ARGV[1], 'revision', ARGV[2], 'row', ARGV[3])
                return 1
            end
            return 0
            """;

    private final String clickhouseUrl;
    private final String clickhouseUser;
    private final String redisHost;
    private final int redisPort;
    private transient ObjectMapper mapper;
    private transient HttpClient clickhouse;
    private transient Jedis redis;

    public MartSink(String clickhouseUrl, String clickhouseUser, String redisHost, int redisPort) {
        this.clickhouseUrl = clickhouseUrl;
        this.clickhouseUser = clickhouseUser;
        this.redisHost = redisHost;
        this.redisPort = redisPort;
    }

    @Override
    public void open(OpenContext context) {
        mapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        clickhouse = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
    }

    @Override
    public void invoke(String value, Context context) throws Exception {
        JsonNode row = mapper.readTree(value);
        String metric = requiredText(row, "metric");
        switch (metric) {
            case "events_1m", "revenue_1m", "active_users_5m", TOP_PRODUCTS -> { }
            default -> throw new IllegalArgumentException("Unknown mart metric");
        }
        long windowStart = requiredUnsignedLong(row, "window_start");
        if (requiredUnsignedLong(row, "window_end") <= windowStart) {
            throw new IllegalArgumentException("window_end must be after window_start");
        }
        long revision = requiredUnsignedLong(row, "revision");
        requiredUnsignedLong(row, "updated_at");
        String dimension = requiredText(row, "dimension");
        if (mapper.readTree(requiredText(row, "result")).isMissingNode()) {
            throw new IllegalArgumentException("result must contain JSON");
        }
        String status = requiredText(row, "status");
        if (!status.equals("provisional") && !status.equals("final")) {
            throw new IllegalArgumentException("Invalid mart status");
        }
        requiredText(row, "job_version");

        String json = mapper.writeValueAsString(row);
        HttpRequest request = HttpRequest.newBuilder(URI.create(clickhouseUrl))
                .timeout(TIMEOUT)
                .header("X-ClickHouse-User", clickhouseUser)
                .POST(HttpRequest.BodyPublishers.ofString(INSERT + json + "\n"))
                .build();
        HttpResponse<String> response = clickhouse.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200 || !response.body().isBlank()) {
            throw new IllegalStateException("ClickHouse INSERT failed (HTTP " + response.statusCode() + ")");
        }

        // Redis is derived from ClickHouse. If the cache write fails, Flink can
        // replay this ClickHouse revision and retry the Redis update.
        if (redis == null) {
            redis = new Jedis(redisHost, redisPort, Math.toIntExact(TIMEOUT.toMillis()));
        }
        String key = "rt:latest:" + metric;
        if (!dimension.isEmpty()) key += ":" + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(dimension.getBytes(StandardCharsets.UTF_8));
        redis.eval(UPDATE_LATEST, 1, key, Long.toString(windowStart), Long.toString(revision), json);
    }

    @Override
    public void close() {
        if (redis != null) {
            redis.close();
            redis = null;
        }
    }

    private static String requiredText(JsonNode row, String name) {
        JsonNode node = row.path(name);
        if (!node.isTextual()) {
            throw new IllegalArgumentException(name + " must be a string");
        }
        return node.textValue();
    }

    private static long requiredUnsignedLong(JsonNode row, String name) {
        JsonNode node = row.path(name);
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0) {
            throw new IllegalArgumentException(name + " must be a non-negative long");
        }
        return node.longValue();
    }
}
