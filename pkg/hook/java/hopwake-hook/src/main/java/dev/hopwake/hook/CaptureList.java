package dev.hopwake.hook;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The hook's copy of the capture list (docs/hooks.md, "Payload samples"): the project's redact
 * list and the devices watched now, refreshed every 5 s. Until the first list arrives nothing is
 * watched, so a hook that cannot reach Hopwake sends no payloads.
 */
final class CaptureList {
    /** Payloads larger than this once redacted, in UTF-8, are not sent. */
    static final int MAX_BYTES = 16 * 1024;
    /** What a redacted field's value becomes. */
    static final String REDACTED = "‹redacted›";

    /** One copy of the list; replaced whole, never changed. */
    record Snapshot(List<String> redact, Map<String, Instant> until) {
        boolean watching(String device, Instant now) {
            Instant t = device == null ? null : until.get(device);
            return t != null && now.isBefore(t);
        }
    }

    private final URI uri;
    private final String token;
    private final HttpClient http;
    private volatile Snapshot list; // null until the first good list

    CaptureList(String base, String token, HttpClient http, ScheduledExecutorService timer) {
        String b = base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
        this.uri = URI.create(b + "/api/capture");
        this.token = token;
        this.http = http;
        timer.scheduleWithFixedDelay(this::refresh, 0, 5, TimeUnit.SECONDS);
    }

    /** The list as it is now, or null before the first one arrived. */
    Snapshot snapshot() {
        return list;
    }

    boolean watching(String device, Instant now) {
        Snapshot s = list;
        return s != null && s.watching(device, now);
    }

    private void refresh() {
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3)).GET();
            if (token != null && !token.isEmpty()) {
                b.header("Authorization", "Bearer " + token);
            }
            HttpResponse<byte[]> resp = http.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
            if (resp.statusCode() != 200) {
                return;
            }
            Snapshot s = read(new String(resp.body(), StandardCharsets.UTF_8));
            if (s != null) {
                list = s;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // Keep the list we have.
        }
    }

    /**
     * Reads a capture list, {@code {"redact": [...], "watches": [{"device", "until"}]}}, or null when
     * it is not one (as the Go hook, a list without a redact array is not taken).
     */
    @SuppressWarnings("unchecked")
    static Snapshot read(String body) {
        Object doc;
        try {
            doc = Json.parse(body);
        } catch (RuntimeException e) {
            return null;
        }
        if (!(doc instanceof Map)) {
            return null;
        }
        Map<String, Object> m = (Map<String, Object>) doc;
        if (!(m.get("redact") instanceof List)) {
            return null;
        }
        List<String> redact = new ArrayList<>();
        for (Object r : (List<Object>) m.get("redact")) {
            if (!(r instanceof String)) {
                return null;
            }
            redact.add((String) r);
        }
        Map<String, Instant> until = new HashMap<>();
        Object watches = m.get("watches");
        if (watches instanceof List) {
            for (Object w : (List<Object>) watches) {
                if (!(w instanceof Map)) {
                    return null;
                }
                Map<String, Object> wm = (Map<String, Object>) w;
                Object device = wm.get("device"), at = wm.get("until");
                if ((device != null && !(device instanceof String)) || (at != null && !(at instanceof String))) {
                    return null;
                }
                if (device == null) {
                    continue;
                }
                Instant t = Instant.MIN; // no time: not watched
                if (at != null) {
                    try {
                        t = OffsetDateTime.parse((String) at, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
                    } catch (RuntimeException e) {
                        return null;
                    }
                }
                until.put((String) device, t);
            }
        } else if (watches != null) {
            return null;
        }
        return new Snapshot(List.copyOf(redact), Map.copyOf(until));
    }

    /**
     * A payload as a hook sends it: parsed, only when it is a JSON object, with every field the
     * redact list names replaced by {@link #REDACTED}, written as compact JSON; null when it is not
     * an object or larger than {@link #MAX_BYTES} in UTF-8. Never throws.
     */
    @SuppressWarnings("unchecked")
    static String prepare(String payload, List<String> redact) {
        if (payload == null) {
            return null;
        }
        try {
            Object doc = Json.parse(payload);
            if (!(doc instanceof Map)) {
                return null;
            }
            for (String r : redact) {
                redactPath((Map<String, Object>) doc, r.split("\\.", -1), 0);
            }
            String out = Json.compact(doc);
            return utf8Length(out) > MAX_BYTES ? null : out;
        } catch (RuntimeException | StackOverflowError e) {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private static void redactPath(Map<String, Object> m, String[] path, int i) {
        if (!m.containsKey(path[i])) {
            return;
        }
        if (i == path.length - 1) {
            m.put(path[i], REDACTED);
            return;
        }
        Object v = m.get(path[i]);
        if (v instanceof Map) {
            redactPath((Map<String, Object>) v, path, i + 1);
        } else if (v instanceof List) {
            for (Object e : (List<Object>) v) {
                if (e instanceof Map) {
                    redactPath((Map<String, Object>) e, path, i + 1);
                }
            }
        }
    }

    private static int utf8Length(String s) {
        int n = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                n++;
            } else if (c < 0x800) {
                n += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
                n += 4;
                i++;
            } else {
                n += 3;
            }
        }
        return n;
    }
}
