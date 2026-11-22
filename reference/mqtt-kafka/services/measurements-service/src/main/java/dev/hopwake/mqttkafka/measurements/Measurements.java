package dev.hopwake.mqttkafka.measurements;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.google.protobuf.DynamicMessage;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/** Decodes measurements as they arrive on Kafka: type from a header, time from the payload. */
@Component
public class Measurements {
    /** A decoded measurement: its JSON as stored, the same parsed, and the reading's own time. */
    public record Decoded(String type, String json, JsonElement doc, Instant at) {
    }

    private static final Instant ZERO = Instant.parse("0001-01-01T00:00:00Z");

    private final Protos protos;
    private final String typeHeader;
    private final List<String> timeFields;

    @Autowired
    Measurements(Settings s) throws IOException {
        this(Protos.load(s.protos()), s.typeHeader(), s.timeFields());
    }

    Measurements(Protos protos, String typeHeader, List<String> timeFields) {
        this.protos = protos;
        this.typeHeader = typeHeader;
        this.timeFields = timeFields;
    }

    /** The message type a record names; the last header wins, none is "". */
    public String type(Headers headers) {
        Header h = headers == null ? null : headers.lastHeader(typeHeader);
        return h == null || h.value() == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** The measurement, or null when it does not decode or carries no time. */
    public Decoded decode(String type, byte[] payload) {
        String json;
        try {
            DynamicMessage m = protos.decode(type, payload);
            json = protos.toJson(m);
        } catch (Exception e) {
            return null;
        }
        JsonElement doc = JsonParser.parseString(json);
        Instant at = timeOf(doc);
        return at == null ? null : new Decoded(type, json, doc, at);
    }

    /** The first time field present decides; a value that is not an RFC 3339 string means no time. */
    Instant timeOf(JsonElement doc) {
        for (String f : timeFields) {
            JsonElement v = JsonPaths.lookup(doc, f);
            if (v == null) {
                continue;
            }
            if (v.isJsonPrimitive() && v.getAsJsonPrimitive().isString()) {
                try {
                    Instant at = OffsetDateTime.parse(v.getAsString(), DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
                    return at.equals(ZERO) ? null : at;
                } catch (DateTimeParseException e) {
                    return null;
                }
            }
            return null;
        }
        return null;
    }
}
