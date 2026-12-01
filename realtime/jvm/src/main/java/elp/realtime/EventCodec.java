package elp.realtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.io.EncoderFactory;

public class EventCodec {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    private static final Pattern EVENT_ID = Pattern.compile("[0-9a-fA-F]{64}");
    private static final Pattern RAW_PRICE = Pattern.compile("[+-]?[0-9]{1,10}(?:\\.[0-9]{1,2})?");
    private static final Set<String> EVENT_TYPES = Set.of("view", "cart", "remove_from_cart", "purchase");

    private EventCodec() {}

    public static JsonNode parse(byte[] raw) throws IllegalArgumentException {
        if (raw == null) {
            throw new IllegalArgumentException("missing event bytes");
        }
        JsonNode event;
        try {
            String json = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(raw)).toString();
            event = JSON.readTree(json);
        } catch (CharacterCodingException | JsonProcessingException e) {
            throw new IllegalArgumentException("invalid UTF-8 JSON event", e);
        }
        if (event == null || !event.isObject()) {
            throw new IllegalArgumentException("event must be a JSON object");
        }
        if (!EVENT_ID.matcher(requiredText(event, "event_id")).matches()) {
            throw new IllegalArgumentException("event_id must be 64 hexadecimal characters");
        }
        for (String field : List.of("event_ts", "original_event_ts")) {
            if (requireLong(event.get(field), field) < 0) {
                throw new IllegalArgumentException(field + " must be a nonnegative epoch in milliseconds");
            }
        }
        if (!EVENT_TYPES.contains(requiredText(event, "event_type"))) {
            throw new IllegalArgumentException("unknown event_type");
        }
        requiredText(event, "user_id");
        requiredText(event, "user_session");
        for (String field : List.of("product_id", "category_id")) {
            if (requireLong(event.get(field), field) < 0) {
                throw new IllegalArgumentException(field + " must be nonnegative");
            }
        }
        for (String field : List.of("category_code", "brand")) {
            JsonNode value = event.get(field);
            if (value != null && !value.isNull() && !value.isTextual()) {
                throw new IllegalArgumentException(field + " must be a string or null");
            }
        }
        if (!RAW_PRICE.matcher(requiredText(event, "price")).matches()) {
            throw new IllegalArgumentException("price must be a decimal(12,2) string");
        }
        if (!"replay".equals(requiredText(event, "data_origin"))) {
            throw new IllegalArgumentException("data_origin must be replay");
        }
        return event;
    }

    public static byte[] avro(JsonNode normalized, Schema schema, int schemaId) {
        if (normalized == null || !normalized.isObject()) {
            throw new IllegalArgumentException("normalized event must be a JSON object");
        }
        GenericRecordBuilder record = new GenericRecordBuilder(schema);
        for (Schema.Field field : schema.getFields()) {
            JsonNode value = normalized.get(field.name());
            if (value != null) {
                record.set(field, avroValue(value, field.schema(), field.name()));
            }
        }
        try {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            output.write(ByteBuffer.allocate(5).put((byte) 0).putInt(schemaId).array());
            var encoder = EncoderFactory.get().directBinaryEncoder(output, null);
            new GenericDatumWriter<GenericRecord>(schema).write(record.build(), encoder);
            encoder.flush();
            return output.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("could not encode Avro event", e);
        }
    }

    public static byte[] dlq(
            byte[] raw, String topic, int partition, long offset, long receivedAt, String classification, String reason) {
        ObjectNode envelope = JSON.createObjectNode();
        envelope.put("raw_b64", Base64.getEncoder().encodeToString(raw));
        envelope.put("topic", topic);
        envelope.put("partition", partition);
        envelope.put("offset", offset);
        envelope.put("received_at", receivedAt);
        envelope.put("classification", classification);
        envelope.put("reason", reason);
        try {
            return JSON.writeValueAsBytes(envelope);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("could not encode DLQ event", e);
        }
    }

    private static String requiredText(JsonNode event, String field) {
        JsonNode value = event.get(field);
        if (value == null || !value.isTextual() || value.textValue().isEmpty()) {
            throw new IllegalArgumentException(field + " must be a nonempty string");
        }
        return value.textValue();
    }

    private static long requireLong(JsonNode value, String field) {
        if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException(field + " must be a 64-bit integer");
        }
        return value.longValue();
    }

    private static Object avroValue(JsonNode value, Schema schema, String field) {
        if (value.isNull()) {
            return null;
        }
        if (schema.getType() == Schema.Type.UNION && schema.getTypes().size() == 2
                && schema.getTypes().get(0).getType() == Schema.Type.NULL) {
            return avroValue(value, schema.getTypes().get(1), field);
        }
        return switch (schema.getType()) {
            case LONG -> requireLong(value, field);
            case STRING -> {
                if (!value.isTextual()) {
                    throw new IllegalArgumentException(field + " must be a string");
                }
                yield value.textValue();
            }
            case ENUM -> {
                if (!value.isTextual() || !schema.hasEnumSymbol(value.textValue())) {
                    throw new IllegalArgumentException(field + " is not a valid enum symbol");
                }
                yield new GenericData.EnumSymbol(schema, value.textValue());
            }
            case BYTES -> {
                if (!(schema.getLogicalType() instanceof LogicalTypes.Decimal decimal)
                        || (!value.isNumber() && !value.isTextual())) {
                    throw new IllegalArgumentException(field + " must be a decimal");
                }
                BigDecimal amount = new BigDecimal(value.asText()).stripTrailingZeros();
                if (amount.scale() > decimal.getScale()
                        || (long) amount.precision() - amount.scale() > decimal.getPrecision() - decimal.getScale()) {
                    throw new IllegalArgumentException(field + " exceeds schema decimal precision or scale");
                }
                yield new Conversions.DecimalConversion().toBytes(amount, schema, decimal);
            }
            default -> throw new IllegalArgumentException("unsupported supplied Avro field: " + field);
        };
    }
}
