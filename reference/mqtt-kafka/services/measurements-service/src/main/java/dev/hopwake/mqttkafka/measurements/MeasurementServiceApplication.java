package dev.hopwake.mqttkafka.measurements;

import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Consumes Protobuf measurements from Kafka, the way a measurement service behind a fleet of devices
 * does: it keeps each device's latest readings by serial, and writes a time-series record keyed by
 * the asset ID from the asset registry. Without an asset ID the record is dropped, with only a counter.
 */
@SpringBootApplication
public class MeasurementServiceApplication {
    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(MeasurementServiceApplication.class);
        app.setDefaultProperties(defaults(System.getenv()));
        app.run(args);
    }

    /** Settings that are derived from the environment rather than read as they are. */
    static Map<String, Object> defaults(Map<String, String> env) {
        Map<String, Object> p = new HashMap<>();
        PostgresUrl db = PostgresUrl.parse(env.getOrDefault("SVC_DB", "postgres://localhost:5432/latest"));
        p.put("spring.datasource.url", db.jdbcUrl());
        if (db.user() != null) {
            p.put("spring.datasource.username", db.user());
        }
        if (db.password() != null) {
            p.put("spring.datasource.password", db.password());
        }
        p.put("spring.datasource.hikari.connection-timeout", "5000");
        // Marks are sent only when there is somewhere to send them.
        String endpoint = env.get("HOPWAKE_OTLP_ENDPOINT");
        p.put("hopwake.enabled", Boolean.toString(endpoint != null && !endpoint.isBlank()));
        return p;
    }
}
