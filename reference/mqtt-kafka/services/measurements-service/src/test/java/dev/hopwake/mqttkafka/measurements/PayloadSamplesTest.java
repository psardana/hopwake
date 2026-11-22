package dev.hopwake.mqttkafka.measurements;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import dev.hopwake.hook.Op;
import dev.hopwake.hook.spring.Hooks;
import dev.hopwake.hook.spring.kafka.KafkaReadingResolver;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * While Hopwake watches a device, both hops hand it what they hold of the reading: the decoded
 * measurement when it is received, the last-values row when it is stored. Hopwake is a stand-in
 * that serves a capture list and keeps the marks.
 */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.datasource.url=jdbc:postgresql://localhost:1/none",
        "hopwake.tenant=test",
        "svc.record-map=../../record-map.yaml",
        "svc.master=../../assets.csv"})
class PayloadSamplesTest {
    static final String RECEIVED = "hook:measurements-service.received";
    static final String STORED = "hook:latest.stored";
    static final String TYPE = "telemetry.measurements.Measurement";
    static final String REDACTED = "‹redacted›";

    static final List<String> bodies = new CopyOnWriteArrayList<>();
    static HttpServer hopwake;

    @MockitoBean
    LatestReadings latestReadings;
    @MockitoBean
    KafkaTemplate<String, byte[]> kafka;

    @Autowired
    KafkaReadingResolver resolver;
    @Autowired
    MeasurementsConsumer consumer;
    @Autowired
    Hooks hooks;

    @BeforeAll
    static void needsDescriptors() {
        assumeTrue(Files.exists(Path.of(System.getProperty("protos.desc", "target/protos.desc"))), "no descriptor set; see README.md");
    }

    @DynamicPropertySource
    static void hopwake(DynamicPropertyRegistry r) throws Exception {
        hopwake = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        hopwake.createContext("/v1/traces", ex -> {
            bodies.add(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        // SN00000020 is watched; the project redacts the PV counter, as received and as stored.
        hopwake.createContext("/api/capture", ex -> {
            byte[] b = ("{\"redact\":[\"counters.pv_wh\",\"data.counters.pv_wh\"],"
                    + "\"watches\":[{\"device\":\"SN00000020\",\"until\":\"2099-01-01T00:00:00Z\"}]}").getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, b.length);
            ex.getResponseBody().write(b);
            ex.close();
        });
        hopwake.start();
        String url = "http://127.0.0.1:" + hopwake.getAddress().getPort();
        r.add("hopwake.endpoint", () -> url);
        r.add("hopwake.api", () -> url);
        r.add("svc.protos", () -> Path.of(System.getProperty("protos.desc", "target/protos.desc")).toString());
    }

    @AfterAll
    static void stop() {
        if (hopwake != null) {
            hopwake.stop(0);
        }
    }

    @Test
    void watchedDevicesHandOverTheMeasurementAndTheRow() throws Exception {
        Properties go = new Properties();
        try (InputStream in = getClass().getResourceAsStream("/go-decoder.properties")) {
            go.load(in);
        }
        byte[] payload = HexFormat.of().parseHex(go.getProperty("full.payload"));
        JsonObject measurement = JsonParser.parseString(go.getProperty("full.json")).getAsJsonObject();
        assertTrue(measurement.getAsJsonObject("counters").has("pv_wh"));
        JsonObject redacted = measurement.deepCopy();
        redacted.getAsJsonObject("counters").addProperty("pv_wh", REDACTED);

        long deadline = System.currentTimeMillis() + 15_000;
        while (!(hooks.hook(RECEIVED).watching("SN00000020") && hooks.hook(STORED).watching("SN00000020"))) {
            assertTrue(System.currentTimeMillis() < deadline, "the capture list never arrived");
            Thread.sleep(50);
        }
        when(latestReadings.store(anyString(), anyString(), any(), anyString())).thenReturn(true);

        for (String serial : List.of("SN00000020", "SN00000021")) {
            RecordHeaders headers = new RecordHeaders();
            headers.add("MessageType", TYPE.getBytes(StandardCharsets.UTF_8));
            // What the starter does with a record the listener handled ...
            assertTrue(hooks.mark(RECEIVED, Op.RECEIVE, resolver.resolve("device.measurements", serial, payload, headers)));
            // ... and the listener itself.
            ConsumerRecord<String, byte[]> rec = new ConsumerRecord<>("device.measurements", 0, 0, serial, payload);
            rec.headers().add("MessageType", TYPE.getBytes(StandardCharsets.UTF_8));
            consumer.consume(List.of(rec));
        }
        hooks.hook(RECEIVED).flush();
        hooks.hook(STORED).flush();

        Map<String, Map<String, String>> spans = spans();
        assertEquals(redacted, JsonParser.parseString(spans.get(RECEIVED + " SN00000020").get("hopwake.payload")),
                "received: the decoded measurement, redacted");

        JsonObject row = JsonParser.parseString(spans.get(STORED + " SN00000020").get("hopwake.payload")).getAsJsonObject();
        assertEquals("SN00000020", row.get("serial").getAsString());
        assertEquals(TYPE, row.get("message_type").getAsString());
        assertEquals("2026-11-18T10:15:30.123456Z", row.get("measurement_time").getAsString(), "cut to microseconds, as stored");
        assertEquals(redacted, row.get("data"), "stored: the row's data, redacted");
        assertEquals("assetId:100020", spans.get(STORED + " SN00000020").get("hopwake.device.alias"));

        assertFalse(spans.get(RECEIVED + " SN00000021").containsKey("hopwake.payload"), "SN00000021 is not watched");
        assertFalse(spans.get(STORED + " SN00000021").containsKey("hopwake.payload"), "SN00000021 is not watched");
    }

    /** Each span's attributes, by hop and device. */
    private static Map<String, Map<String, String>> spans() {
        Map<String, Map<String, String>> out = new HashMap<>();
        for (String body : bodies) {
            for (JsonElement rs : JsonParser.parseString(body).getAsJsonObject().getAsJsonArray("resourceSpans")) {
                for (JsonElement ss : rs.getAsJsonObject().getAsJsonArray("scopeSpans")) {
                    for (JsonElement span : ss.getAsJsonObject().getAsJsonArray("spans")) {
                        Map<String, String> attrs = new HashMap<>();
                        for (JsonElement a : span.getAsJsonObject().getAsJsonArray("attributes")) {
                            JsonObject v = a.getAsJsonObject().getAsJsonObject("value");
                            JsonElement x = v.has("stringValue") ? v.get("stringValue") : v.get("intValue");
                            attrs.put(a.getAsJsonObject().get("key").getAsString(), x.getAsString());
                        }
                        out.put(attrs.get("hopwake.hop") + " " + attrs.get("hopwake.device.id"), attrs);
                    }
                }
            }
        }
        return out;
    }
}
