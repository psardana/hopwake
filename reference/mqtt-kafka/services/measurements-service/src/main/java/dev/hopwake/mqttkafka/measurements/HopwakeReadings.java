package dev.hopwake.mqttkafka.measurements;

import dev.hopwake.hook.Reading;
import dev.hopwake.hook.spring.kafka.KafkaReadingResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Tells the starter which reading a consumed record carries, for hopwake.kafka.marks, with the
 * decoded measurement as its payload: Hopwake receives it only while someone watches the device.
 */
@Configuration
class HopwakeReadings {
    @Bean
    KafkaReadingResolver measurementReadings(Measurements measurements) {
        return (topic, key, value, headers) -> {
            if (!(value instanceof byte[] payload)) {
                return null;
            }
            String type = measurements.type(headers);
            Measurements.Decoded m = measurements.decode(type, payload);
            return m == null ? null : Reading.time(key == null ? "" : key.toString(), type, m.at()).payload(m::json);
        };
    }
}
