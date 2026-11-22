package dev.hopwake.mqttkafka.measurements;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** The service's own settings (svc.* in application.yaml, from SVC_* in the environment). */
@Component("settings")
public class Settings {
    private final String topics;
    private final String group;
    private final Path protos;
    private final Path recordProtos;
    private final Path recordMap;
    private final Path master;
    private final String typeHeader;
    private final List<String> timeFields;
    private final String storedHop;

    Settings(@Value("${svc.topics}") String topics,
             @Value("${svc.group}") String group,
             @Value("${svc.protos}") String protos,
             @Value("${svc.record-protos}") String recordProtos,
             @Value("${svc.record-map}") String recordMap,
             @Value("${svc.master}") String master,
             @Value("${svc.type-header}") String typeHeader,
             @Value("${svc.time-fields}") String timeFields,
             @Value("${svc.stored-hop}") String storedHop) {
        this.topics = topics;
        this.group = group;
        this.protos = Path.of(protos);
        this.recordProtos = Path.of(recordProtos);
        this.recordMap = Path.of(recordMap);
        this.master = Path.of(master);
        this.typeHeader = typeHeader;
        this.timeFields = Arrays.stream(timeFields.split(",")).map(String::trim).toList();
        this.storedHop = storedHop;
    }

    /** For @KafkaListener: split on commas, as the Go stand-in does. */
    public String[] topics() {
        return topics.split(",");
    }

    public String group() { return group; }
    public Path protos() { return protos; }
    public Path recordProtos() { return recordProtos; }
    public Path recordMap() { return recordMap; }
    public Path master() { return master; }
    public String typeHeader() { return typeHeader; }
    public List<String> timeFields() { return timeFields; }
    public String storedHop() { return storedHop; }
}
