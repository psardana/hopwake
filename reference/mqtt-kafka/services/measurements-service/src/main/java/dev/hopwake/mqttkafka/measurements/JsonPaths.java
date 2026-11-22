package dev.hopwake.mqttkafka.measurements;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

/** Dotted paths into decoded JSON, such as "basic.current_state" or "items[0].value". */
final class JsonPaths {
    private JsonPaths() {
    }

    /** The value at the path, or null when there is none. A JSON null that is there is JsonNull. */
    static JsonElement lookup(JsonElement doc, String path) {
        JsonElement cur = doc;
        for (String part : path.split("\\.", -1)) {
            String name = part;
            int idx = -1;
            int open = part.indexOf('[');
            if (open >= 0 && part.endsWith("]")) {
                try {
                    idx = Integer.parseInt(part.substring(open + 1, part.length() - 1));
                } catch (NumberFormatException e) {
                    return null;
                }
                if (idx < 0) {
                    return null;
                }
                name = part.substring(0, open);
            }
            if (!name.isEmpty()) {
                if (!(cur instanceof JsonObject o) || !o.has(name)) {
                    return null;
                }
                cur = o.get(name);
            }
            if (idx >= 0) {
                if (!(cur instanceof JsonArray a) || idx >= a.size()) {
                    return null;
                }
                cur = a.get(idx);
            }
        }
        return cur;
    }
}
