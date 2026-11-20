package dev.hopwake.energy.measurements;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.yaml.snakeyaml.Yaml;

/**
 * How to build the time-series record from a decoded measurement (record-map.yaml): the record's
 * Protobuf type, its topic, and where each field comes from.
 */
public final class RecordMap {
    /** A record field: a dotted path in the measurement, or $system / $seconds; numbers times scale (0 keeps them). */
    public record Field(String from, double scale) {
    }

    private final String type;
    private final String topic;
    private final Map<String, Field> fields;

    RecordMap(String type, String topic, Map<String, Field> fields) {
        this.type = type;
        this.topic = topic;
        this.fields = fields;
    }

    public static RecordMap load(Path path) throws IOException {
        try (Reader r = Files.newBufferedReader(path)) {
            Map<String, Object> raw = new Yaml().load(r);
            if (raw == null) {
                raw = Map.of();
            }
            Map<String, Field> fields = new LinkedHashMap<>();
            if (raw.get("fields") instanceof Map<?, ?> fs) {
                for (Map.Entry<?, ?> e : fs.entrySet()) {
                    Map<?, ?> f = e.getValue() instanceof Map<?, ?> m ? m : Map.of();
                    Object from = f.get("from");
                    double scale = f.get("scale") instanceof Number n ? n.doubleValue() : 0;
                    fields.put(String.valueOf(e.getKey()), new Field(from == null ? "" : from.toString(), scale));
                }
            }
            return new RecordMap(str(raw.get("type")), str(raw.get("topic")), fields);
        }
    }

    private static String str(Object o) {
        return o == null ? "" : o.toString();
    }

    public String type() { return type; }
    public String topic() { return topic; }
    public Map<String, Field> fields() { return fields; }

    /** The record as JSON, for the record type's parser. Fails only on a system ID that is not a uint32. */
    public JsonObject build(JsonElement doc, String system, Instant at) {
        JsonObject out = new JsonObject();
        for (Map.Entry<String, Field> e : fields.entrySet()) {
            Field f = e.getValue();
            JsonElement v;
            switch (f.from()) {
                case "$system" -> v = new JsonPrimitive(parseUint32(system));
                case "$seconds" -> v = new JsonPrimitive(at.getEpochSecond());
                default -> {
                    JsonElement x = JsonPaths.lookup(doc, f.from());
                    if (x == null) {
                        continue;
                    }
                    // Only JSON numbers are scaled; int64 values arrive as strings and are kept.
                    if (x.isJsonPrimitive() && x.getAsJsonPrimitive().isNumber() && f.scale() != 0) {
                        x = new JsonPrimitive(round6(x.getAsDouble() * f.scale()));
                    }
                    v = x;
                }
            }
            out.add(e.getKey(), v);
        }
        return out;
    }

    /** Go's math.Round(v*1e6) / 1e6: halves away from zero. */
    static double round6(double v) {
        double x = v * 1e6;
        if (Double.isNaN(x) || Double.isInfinite(x)) {
            throw new IllegalArgumentException("json: unsupported value: " + x);
        }
        return new BigDecimal(x).setScale(0, RoundingMode.HALF_UP).doubleValue() / 1e6;
    }

    /** As strconv.ParseUint(s, 10, 32). */
    static long parseUint32(String s) {
        if (s.isEmpty() || !s.chars().allMatch(c -> c >= '0' && c <= '9')) {
            throw new IllegalArgumentException("strconv.ParseUint: parsing \"" + s + "\": invalid syntax");
        }
        BigDecimal n = new BigDecimal(s);
        if (n.compareTo(BigDecimal.valueOf(0xFFFFFFFFL)) > 0) {
            throw new IllegalArgumentException("strconv.ParseUint: parsing \"" + s + "\": value out of range");
        }
        return n.longValueExact();
    }
}
