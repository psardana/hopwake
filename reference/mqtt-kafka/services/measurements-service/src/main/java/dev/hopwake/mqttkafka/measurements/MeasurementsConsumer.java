package dev.hopwake.mqttkafka.measurements;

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
 * For each measurement: 1. latest readings, by serial; 2. the time-series record, by asset ID, or
 * none without one. Latest readings stored are marked through a Hopwake hook that teaches the serial
 * and asset ID pair, so hops that only know the asset ID can still be placed on the journey; the
 * mark hands over the row stored, which Hopwake receives while someone watches the device.
 */
@Service
public class MeasurementsConsumer {
    private static final Logger log = LoggerFactory.getLogger(MeasurementsConsumer.class);

    private final Measurements measurements;
    private final Records records;
    private final AssetRegistry master;
    private final LatestReadings latestReadings;
    private final KafkaTemplate<String, byte[]> kafka;
    private final Hooks hooks;
    private final String storedHop;

    // Only the listener thread touches these.
    private long undecodable;
    private long noAsset;
    private long recorded;
    private long stored;
    private long report = System.nanoTime();

    MeasurementsConsumer(Settings s, Measurements measurements, Records records, LatestReadings latestReadings,
                         KafkaTemplate<String, byte[]> kafka, Hooks hooks) throws IOException {
        this.measurements = measurements;
        this.records = records;
        this.master = AssetRegistry.load(s.master());
        this.latestReadings = latestReadings;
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
            log.info("{} latest readings stored, {} records written, {} without an asset ID, {} undecodable", stored, recorded, noAsset, undecodable);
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
        if (!latestReadings.store(serial, type, m.at(), m.json())) {
            return;
        }
        stored++;
        Optional<String> asset = master.asset(serial);
        // The row as stored, built only while someone watches the device.
        Reading reading = Reading.time(serial, type, m.at()).payload(() -> LatestReadings.row(serial, type, m.at(), m.doc()));
        hooks.mark(storedHop, Op.STORE, asset.map(id -> reading.teach("assetId", id)).orElse(reading));
        if (asset.isEmpty()) {
            noAsset++;
            return;
        }
        byte[] body;
        try {
            body = records.build(m.doc(), asset.get(), m.at());
        } catch (Exception e) {
            log.info("{}: record: {}", serial, e.getMessage());
            return;
        }
        kafka.send(records.topic(), asset.get(), body);
        recorded++;
    }
}
