package dev.hopwake.mqttkafka.measurements;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Each device's latest readings, by serial and message type (stands in for the latest readings cache). */
@Component
public class LatestReadings {
    private static final Logger log = LoggerFactory.getLogger(LatestReadings.class);

    static final String SCHEMA = """
            CREATE TABLE IF NOT EXISTS latest_readings (
            	serial text NOT NULL,
            	message_type text NOT NULL,
            	measurement_time timestamptz NOT NULL,
            	data jsonb NOT NULL,
            	server_time timestamptz NOT NULL DEFAULT now(),
            	PRIMARY KEY (serial, message_type)
            )""";

    static final String UPSERT = """
            INSERT INTO latest_readings (serial, message_type, measurement_time, data, server_time)
            VALUES (?, ?, ?, CAST(? AS jsonb), now()) ON CONFLICT (serial, message_type) DO UPDATE
            SET measurement_time = EXCLUDED.measurement_time, data = EXCLUDED.data, server_time = now()""";

    private final JdbcTemplate jdbc;

    /** Waits for the database (30 tries, 2 s apart), then makes the table. */
    LatestReadings(JdbcTemplate jdbc) throws InterruptedException {
        this.jdbc = jdbc;
        DataAccessException last = null;
        for (int i = 0; i < 30; i++) {
            try {
                jdbc.execute("SELECT 1");
                last = null;
                break;
            } catch (DataAccessException e) {
                last = e;
                Thread.sleep(2000);
            }
        }
        if (last != null) {
            throw last;
        }
        jdbc.execute(SCHEMA);
    }

    /** Stores one reading; false (and logged) when the database refused it. */
    public boolean store(String serial, String type, Instant at, String json) {
        try {
            jdbc.update(UPSERT, serial, type, storedTime(at), json);
            return true;
        } catch (DataAccessException e) {
            log.info("latest readings: {}", e.getMostSpecificCause().getMessage());
            return false;
        }
    }

    /** The measurement time as stored: Postgres keeps microseconds; cut, as the Go driver does, rather than round. */
    static OffsetDateTime storedTime(Instant at) {
        return OffsetDateTime.ofInstant(at.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
    }

    /**
     * The row {@link #store} writes, as a JSON object with the table's column names: what this hop
     * holds of the reading. server_time is left out; the database sets it.
     */
    static String row(String serial, String type, Instant at, JsonElement data) {
        JsonObject row = new JsonObject();
        row.addProperty("serial", serial);
        row.addProperty("message_type", type);
        row.addProperty("measurement_time", storedTime(at).toInstant().toString());
        row.add("data", data);
        return row.toString();
    }
}
