package dev.hopwake.energy.measurements;

import dev.hopwake.hook.Op;
import dev.hopwake.hook.Reading;
import dev.hopwake.hook.spring.Hooks;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * For each measurement: 1. last values, by serial; 2. the time-series record, by system ID, or
 * none without one. Last values stored are marked through a Hopwake hook that teaches the serial
 * and system ID pair, so hops that only know the system ID can still be placed on the journey; the
 * mark hands over the row stored, which Hopwake receives while someone watches the device.
 */
@Service
public class MeasurementsConsumer {
    private static final Logger log = LoggerFactory.getLogger(MeasurementsConsumer.class);

    private final Measurements measurements;
    private final Records records;
    private final MasterData master;
    private final LastValues lastValues;
    private final KafkaTemplate<String, byte[]> kafka;
    private final Hooks hooks;
    private final String storedHop;

    // Only the listener thread touches these.
    private long undecodable;
    private long noSystem;
    private long recorded;
    private long stored;
    private long report = System.nanoTime();

    MeasurementsConsumer(Settings s, Measurements measurements, Records records, LastValues lastValues,
                         KafkaTemplate<String, byte[]> kafka, Hooks hooks) throws IOException {
        this.measurements = measurements;
        this.records = records;
        this.master = MasterData.load(s.master());
        this.lastValues = lastValues;
        this.kafka = kafka;
        this.hooks = hooks;
        this.storedHop = s.storedHop();
        log.info("consuming {}; records to {}", String.join(",", s.topics()), records.topic());
    }

    @KafkaListener(id = "measurements", topics = "#{@settings.topics()}", groupId = "#{@settings.group()}", batch = "true")
    public void consume(List<ConsumerRecord<String, byte[]>> batch) {
        for (ConsumerRecord<String, byte[]> r : batch) {
            try {
                handle(r);
            } catch (RuntimeException e) {
                log.info("{}: {}", r.key(), e.toString());
            }
        }
        if (System.nanoTime() - report >= 10_000_000_000L) {
            log.info("{} last values stored, {} records written, {} without a system ID, {} undecodable", stored, recorded, noSystem, undecodable);
            report = System.nanoTime();
        }
    }

    private void handle(ConsumerRecord<String, byte[]> r) {
        String type = measurements.type(r.headers());
        String serial = r.key() == null ? "" : r.key();
        Measurements.Decoded m = measurements.decode(type, r.value());
        if (m == null) {
            undecodable++;
            return;
        }
        if (!lastValues.store(serial, type, m.at(), m.json())) {
            return;
        }
        stored++;
        Optional<String> system = master.system(serial);
        // The row as stored, built only while someone watches the device.
        Reading reading = Reading.time(serial, type, m.at()).payload(() -> LastValues.row(serial, type, m.at(), m.doc()));
        hooks.mark(storedHop, Op.STORE, system.map(id -> reading.teach("systemId", id)).orElse(reading));
        if (system.isEmpty()) {
            noSystem++;
            return;
        }
        byte[] body;
        try {
            body = records.build(m.doc(), system.get(), m.at());
        } catch (Exception e) {
            log.info("{}: record: {}", serial, e.getMessage());
            return;
        }
        kafka.send(records.topic(), system.get(), body);
        recorded++;
    }
}
