package dev.hopwake.mqttkafka.measurements;

import com.google.gson.JsonElement;
import java.io.IOException;
import java.time.Instant;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/** Builds the time-series record (record-map.yaml) and encodes it as its Protobuf type. */
@Component
public class Records {
    private final RecordMap map;
    private final Protos protos;

    @Autowired
    Records(Settings s) throws IOException {
        this(RecordMap.load(s.recordMap()), Protos.load(s.recordProtos()));
    }

    Records(RecordMap map, Protos protos) {
        this.map = map;
        this.protos = protos;
    }

    public String topic() {
        return map.topic();
    }

    public byte[] build(JsonElement doc, String asset, Instant at) throws Exception {
        return protos.encode(map.type(), GoJson.GSON.toJson(map.build(doc, asset, at)));
    }
}
