package dev.hopwake.mqttkafka.measurements;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.hopwake.hook.Reading;
import dev.hopwake.hook.spring.kafka.KafkaReadingResolver;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Properties;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/** The application context starts, with no broker or database, and the starter uses our resolver. */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.datasource.url=jdbc:postgresql://localhost:1/none",
        "hopwake.tenant=test",
        "svc.record-map=../../record-map.yaml",
        "svc.master=../../assets.csv"})
class WiringTest {
    static Path desc;

    @MockitoBean
    LatestReadings latestReadings;

    @Autowired
    KafkaReadingResolver resolver;

    @BeforeAll
    static void needsDescriptors() {
        desc = Path.of(System.getProperty("protos.desc", "target/protos.desc"));
        assumeTrue(Files.exists(desc), "no descriptor set; see README.md");
    }

    @DynamicPropertySource
    static void protos(DynamicPropertyRegistry r) {
        r.add("svc.protos", () -> Path.of(System.getProperty("protos.desc", "target/protos.desc")).toString());
    }

    @Test
    void resolvesConsumedMeasurements() throws Exception {
        Properties go = new Properties();
        try (InputStream in = getClass().getResourceAsStream("/go-decoder.properties")) {
            go.load(in);
        }
        byte[] payload = HexFormat.of().parseHex(go.getProperty("full.payload"));
        RecordHeaders headers = new RecordHeaders();
        headers.add("MessageType", "telemetry.measurements.Measurement".getBytes(StandardCharsets.UTF_8));
        Reading r = resolver.resolve("device.measurements", "SN00000020", payload, headers);
        assertEquals("SN00000020 telemetry.measurements.Measurement at 2026-11-18T10:15:30.123456789Z", r.toString());
        assertNull(resolver.resolve("device.measurements", "SN00000020", payload, new RecordHeaders()));
    }
}
