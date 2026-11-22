package dev.hopwake.mqttkafka.measurements;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.gson.JsonParser;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Decoding and record building against the scenario's own protos and record map, checked against
 * what the Go stand-in gives for the same payloads (go-decoder.properties).
 *
 * <p>Needs the descriptor set: -Dprotos.desc=..., or target/protos.desc (skipped without it).
 */
class RecordMappingTest {
    static final String MEASUREMENT = "telemetry.measurements.Measurement";
    static final String RECORD = "telemetry.series.SeriesPoint";

    static Protos protos;
    static RecordMap map;
    static Records records;
    static Measurements measurements;
    static Properties go = new Properties();

    @BeforeAll
    static void load() throws Exception {
        String set = System.getProperty("protos.desc");
        Path desc = Path.of(set != null ? set : "target/protos.desc");
        if (set == null) {
            assumeTrue(Files.exists(desc), "no descriptor set at target/protos.desc; see README.md");
        }
        protos = Protos.load(desc);
        map = RecordMap.load(Path.of(System.getProperty("record.map", "../../record-map.yaml")));
        records = new Records(map, protos);
        measurements = new Measurements(protos, "MessageType", List.of("measured_at"));
        try (InputStream in = RecordMappingTest.class.getResourceAsStream("/go-decoder.properties")) {
            go.load(in);
        }
    }

    static byte[] hex(String key) {
        return HexFormat.of().parseHex(go.getProperty(key));
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "basic", "int64", "status"})
    void decodesToTheSameJsonAsGo(String name) throws Exception {
        String type = go.getProperty(name + ".type", MEASUREMENT);
        DynamicMessage m = protos.decode(type, hex(name + ".payload"));
        assertEquals(go.getProperty(name + ".json"), protos.toJson(m));
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "basic"})
    void buildsTheSameRecordAsGo(String name) throws Exception {
        Measurements.Decoded m = measurements.decode(MEASUREMENT, hex(name + ".payload"));
        assertNotNull(m);
        Descriptor rec = protos.descriptor(RECORD);
        DynamicMessage ours = DynamicMessage.parseFrom(rec, records.build(m.doc(), "100020", m.at()));
        DynamicMessage theirs = DynamicMessage.parseFrom(rec, hex(name + ".record"));
        assertEquals(theirs, ours);
    }

    @Test
    void recordFieldsAreMappedAndScaled() throws Exception {
        Measurements.Decoded m = measurements.decode(MEASUREMENT, hex("full.payload"));
        assertEquals(Instant.parse("2026-11-18T10:15:30.123456789Z"), m.at());
        DynamicMessage r = DynamicMessage.parseFrom(protos.descriptor(RECORD), records.build(m.doc(), "100020", m.at()));
        Map<String, Object> f = new java.util.HashMap<>();
        r.getAllFields().forEach((k, v) -> f.put(k.getName(), v));
        assertEquals(100020, f.get("asset_id"));
        assertEquals(Instant.parse("2026-11-18T10:15:30Z").getEpochSecond(), f.get("time"));
        assertEquals(4, f.get("mode"));
        assertEquals(1234.567891f, (float) f.get("house_kwh"));
        assertEquals(12.345f, (float) f.get("pv_kwh"));
        assertEquals(1e19f, (float) f.get("battery_charge_kwh"));
        assertEquals(0f, (float) f.get("battery_discharge_kwh"));  // 1.2e-10 kWh rounds to 0
        assertEquals(-3.27f, (float) f.get("battery_current_a"));   // no scale: kept as decoded
        assertEquals(87f, (float) f.get("soc_percent"));
        assertEquals(0.1f, (float) f.get("case_temp_c"));
    }

    @Test
    void stringsAreNotScaled() throws Exception {
        RecordMap m = new RecordMap(RECORD, "t", Map.of(
                "asset_id", new RecordMap.Field("$asset", 0),
                "time", new RecordMap.Field("$seconds", 0),
                "grid_export_kwh", new RecordMap.Field("a", 0.001),
                "grid_import_kwh", new RecordMap.Field("b", 0.001)));
        var doc = JsonParser.parseString("{\"a\":\"123\",\"b\":123}");
        DynamicMessage r = DynamicMessage.parseFrom(protos.descriptor(RECORD),
                new Records(m, protos).build(doc, "7", Instant.ofEpochSecond(5)));
        Descriptor d = r.getDescriptorForType();
        assertEquals(123f, r.getField(d.findFieldByName("grid_export_kwh")));
        assertEquals(0.123f, r.getField(d.findFieldByName("grid_import_kwh")));
    }

    @Test
    void assetIdMustBeUint32() {
        assertThrows(IllegalArgumentException.class, () -> RecordMap.parseUint32("4294967296"));
        assertThrows(IllegalArgumentException.class, () -> RecordMap.parseUint32("+1"));
        assertEquals(4294967295L, RecordMap.parseUint32("4294967295"));
    }

    @Test
    void missingRequiredFieldOrUnknownTypeIsUndecodable() {
        assertNull(measurements.decode(MEASUREMENT, hex("missing.payload")));
        assertNull(measurements.decode("telemetry.measurements.MeasurementV2", hex("full.payload")));
        assertNull(measurements.decode("", hex("full.payload")));
    }

    @Test
    void timeComesFromTheFirstFieldPresent() {
        Measurements byTimestamp = new Measurements(protos, "MessageType", List.of("measured_at", "timestamp"));
        Measurements.Decoded m = byTimestamp.decode(go.getProperty("status.type"), hex("status.payload"));
        assertEquals(Instant.parse("2026-11-18T10:15:30.120Z"), m.at());
        // a series point has neither time field
        assertNull(byTimestamp.decode(go.getProperty("int64.type"), hex("int64.payload")));
        // a time field that is there but not a string: no time, even if a later one would do
        Measurements bySeconds = new Measurements(protos, "MessageType", List.of("seconds", "timestamp"));
        assertNull(bySeconds.timeOf(JsonParser.parseString("{\"seconds\":5,\"timestamp\":\"2026-11-18T10:15:30Z\"}")));
    }

    @Test
    void numbersAreWrittenAsGoWritesThem() {
        assertEquals("12345", GoJson.number("12345.0"));
        assertEquals("1e+22", GoJson.number("1.0E22"));
        assertEquals("1.2e-7", GoJson.number("1.2E-7"));
        assertEquals("0.000001", GoJson.number("1.0E-6"));
        assertEquals("-0", GoJson.number("-0.0"));
        assertEquals("0", GoJson.number("0.0"));
        assertEquals("-3.27", GoJson.number("-3.27"));
    }

    @Test
    void postgresUrlBecomesJdbc() {
        PostgresUrl u = PostgresUrl.parse("postgres://series:s%40cret@stores:5432/series?sslmode=disable");
        assertEquals("jdbc:postgresql://stores:5432/series?sslmode=disable", u.jdbcUrl());
        assertEquals("series", u.user());
        assertEquals("s@cret", u.password());
        PostgresUrl bare = PostgresUrl.parse("postgres://localhost/latest");
        assertEquals("jdbc:postgresql://localhost:5432/latest", bare.jdbcUrl());
        assertNull(bare.user());
    }
}
