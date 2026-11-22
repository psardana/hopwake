package dev.hopwake.mqttkafka.measurements;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** Which asset each device belongs to: "serial,assetId" per line; # starts a comment. */
public final class AssetRegistry {
    private final Map<String, String> bySerial = new HashMap<>();

    public static AssetRegistry load(Path path) throws IOException {
        AssetRegistry m = new AssetRegistry();
        for (String raw : Files.readAllLines(path)) {
            String line = raw.strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int comma = line.indexOf(',');
            if (comma < 0) {
                continue;
            }
            m.bySerial.put(line.substring(0, comma).strip(), line.substring(comma + 1).strip());
        }
        return m;
    }

    public Optional<String> asset(String serial) {
        return Optional.ofNullable(bySerial.get(serial));
    }
}
