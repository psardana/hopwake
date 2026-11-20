package dev.hopwake.energy.measurements;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Each device's last values, by serial and message type (stands in for the last values cache). */
@Component
public class LastValues {
    private static final Logger log = LoggerFactory.getLogger(LastValues.class);

    static final String SCHEMA = """
            CREATE TABLE IF NOT EXISTS last_values (
            	serial text NOT NULL,
            	message_type text NOT NULL,
            	measurement_time timestamptz NOT NULL,
            	data jsonb NOT NULL,
            	server_time timestamptz NOT NULL DEFAULT now(),
            	PRIMARY KEY (serial, message_type)
            )""";

    static final String UPSERT = """
            INSERT INTO last_values (serial, message_type, measurement_time, data, server_time)
            VALUES (?, ?, ?, CAST(? AS jsonb), now()) ON CONFLICT (serial, message_type) DO UPDATE
            SET measurement_time = EXCLUDED.measurement_time, data = EXCLUDED.data, server_time = now()""";

    private final JdbcTemplate jdbc;

    /** Waits for the database (30 tries, 2 s apart), then makes the table. */
    LastValues(JdbcTemplate jdbc) throws InterruptedException {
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
            // Postgres keeps microseconds; cut, as the Go driver does, rather than round.
            OffsetDateTime t = OffsetDateTime.ofInstant(at.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
            jdbc.update(UPSERT, serial, type, t, json);
            return true;
        } catch (DataAccessException e) {
            log.info("last values: {}", e.getMostSpecificCause().getMessage());
            return false;
        }
    }
}
