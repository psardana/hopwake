package dev.hopwake.hook;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Lets a service say that it took in, stored, served or dropped a reading, for hops no tap can
 * watch from outside, such as an ingest endpoint, a database write or an HTTP response.
 *
 * <pre>
 * Hook stored = Hook.create(HookConfig.forHop("hook:latest.stored").tenant("fleet"));
 * stored.markTime(Op.STORE, serial, "telemetry.measurements.Measurement", measurementTime);
 * </pre>
 *
 * <p>Marks are hop events, sent as OTLP/JSON spans with the journey ID a tap derives for the same
 * reading. They are queued and sent once a second from a background thread; when Hopwake cannot be
 * reached they are dropped. A mark never blocks or throws. A reading is marked served only the
 * first time. One hook is safe to use from many threads.
 *
 * <p>While someone watches a device in Hopwake, a mark can carry the reading as the service holds
 * it at this hop (docs/hooks.md, "Payload samples"):
 *
 * <pre>
 * stored.mark(Op.STORE, Reading.time(serial, type, at).payload(() -&gt; rowJson(row)));
 * </pre>
 *
 * <p>A drop mark can say why the reading was dropped:
 *
 * <pre>
 * ingest.mark(Op.DROP, Reading.seq(device, seq).reason("humidity_percent 140 is outside 0 to 100"));
 * </pre>
 */
public final class Hook implements AutoCloseable {
    private static final int SERVED_LIMIT = 100_000;

    private final HookConfig cfg;
    private final HttpClient http;
    private final URI traces;
    private final BlockingQueue<Mark> queue;
    private final ScheduledExecutorService timer;
    private final AliasList aliases;
    private final CaptureList capture;
    private final Set<String> served = new HashSet<>();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong sent = new AtomicLong();
    private final String resource;

    private Hook(HookConfig cfg) {
        this.cfg = cfg;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        this.traces = URI.create(cfg.endpoint + "/v1/traces");
        this.queue = new ArrayBlockingQueue<>(cfg.queueSize);
        this.timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "hopwake-hook " + cfg.hop);
            t.setDaemon(true);
            return t;
        });
        StringBuilder b = new StringBuilder("{\"resourceSpans\":[{\"resource\":{\"attributes\":[{\"key\":\"service.name\",\"value\":{\"stringValue\":");
        Json.string(b, cfg.service);
        b.append("}}]},\"scopeSpans\":[{\"scope\":{\"name\":\"hopwake/hook\"},\"spans\":[");
        this.resource = b.toString();
        this.aliases = cfg.aliases == null ? null : new AliasList(cfg.aliases, cfg.token, http, timer);
        this.capture = cfg.aliases == null ? null : new CaptureList(cfg.aliases, cfg.token, http, timer);
        timer.scheduleWithFixedDelay(this::flushQuietly, 1, 1, TimeUnit.SECONDS);
    }

    /** Starts a hook. It does not contact Hopwake until there are marks to send. */
    public static Hook create(HookConfig config) {
        return new Hook(config.resolve(System.getenv()));
    }

    /** The hop this hook marks. */
    public String hop() {
        return cfg.hop;
    }

    /** The tenant this hook marks for. */
    public String tenant() {
        return cfg.tenant;
    }

    /** Marks one reading with a sequence number, now. */
    public void mark(Op op, String device, long seq) {
        markBoot(op, device, "", seq, null);
    }

    /** {@link #mark(Op, String, long)} with the reading's payload; see {@link Reading#payload(Supplier)}. */
    public void mark(Op op, String device, long seq, Supplier<String> payload) {
        markBoot(op, device, "", seq, payload);
    }

    /** {@link #mark} for sources that name a boot field. */
    public void markBoot(Op op, String device, String boot, long seq) {
        markBoot(op, device, boot, seq, null);
    }

    /** {@link #markBoot(Op, String, String, long)} with the reading's payload; see {@link Reading#payload(Supplier)}. */
    public void markBoot(Op op, String device, String boot, long seq, Supplier<String> payload) {
        markBoot(op, device, boot, seq, payload, "");
    }

    private void markBoot(Op op, String device, String boot, long seq, Supplier<String> payload, String reason) {
        String id = JourneyIds.seq(cfg.tenant, device, boot, seq);
        enqueue(op, id, device, seq, null, null, payload, reason);
    }

    /**
     * Marks a reading that carries no sequence number. It is known by its device, message type and
     * the time the device gave it, exactly as a tap derives its journey ID.
     */
    public void markTime(Op op, String device, String messageType, Instant at) {
        markTime(op, device, messageType, at, null);
    }

    /** {@link #markTime(Op, String, String, Instant)} with the reading's payload; see {@link Reading#payload(Supplier)}. */
    public void markTime(Op op, String device, String messageType, Instant at, Supplier<String> payload) {
        enqueue(op, timeId(device, messageType, at), device, 0, messageType, null, payload, "");
    }

    /**
     * {@link #markTime} at a hop that knows both the device and another name it goes by further
     * down, such as the asset ID a store keys it by. Hopwake learns the pair from this mark.
     */
    public void markTimeTeach(Op op, String device, String aliasKind, String aliasValue, String messageType, Instant at) {
        markTimeTeach(op, device, aliasKind, aliasValue, messageType, at, null);
    }

    /** {@link #markTimeTeach(Op, String, String, String, String, Instant)} with the reading's payload. */
    public void markTimeTeach(Op op, String device, String aliasKind, String aliasValue, String messageType, Instant at,
                              Supplier<String> payload) {
        enqueue(op, timeId(device, messageType, at), device, 0, messageType, Aliases.format(aliasKind, aliasValue), payload, "");
    }

    /**
     * {@link #markTime} for a hop that knows the device only by an alias. Returns false, and sends
     * nothing, while Hopwake has not learned which device the alias stands for.
     */
    public boolean markTimeAlias(Op op, String aliasKind, String aliasValue, String messageType, Instant at) {
        return markTimeAlias(op, aliasKind, aliasValue, messageType, at, null);
    }

    /**
     * {@link #markTimeAlias(Op, String, String, String, Instant)} with the reading's payload, sent
     * while the device the alias stands for is watched.
     */
    public boolean markTimeAlias(Op op, String aliasKind, String aliasValue, String messageType, Instant at,
                                 Supplier<String> payload) {
        return markTimeAlias(op, aliasKind, aliasValue, messageType, at, payload, "");
    }

    private boolean markTimeAlias(Op op, String aliasKind, String aliasValue, String messageType, Instant at,
                                  Supplier<String> payload, String reason) {
        String device = aliases == null ? null : aliases.device(aliasKind, aliasValue);
        if (device == null) {
            return false;
        }
        enqueue(op, timeId(device, messageType, at), device, 0, messageType, Aliases.format(aliasKind, aliasValue), payload, reason);
        return true;
    }

    /**
     * Marks one reading, however it is known, with its payload if it has one, and for a drop mark
     * its reason. Returns false, and sends nothing, only for a reading known by an alias Hopwake has
     * not learned yet.
     */
    public boolean mark(Op op, Reading r) {
        switch (r.kind) {
            case SEQ:
                markBoot(op, r.device, r.boot, r.seq, r.payload, r.reason);
                return true;
            case TIME:
                enqueue(op, timeId(r.device, r.type, r.time), r.device, 0, r.type, null, r.payload, r.reason);
                return true;
            case TEACH:
                enqueue(op, timeId(r.device, r.type, r.time), r.device, 0, r.type, Aliases.format(r.aliasKind, r.aliasValue), r.payload, r.reason);
                return true;
            default:
                return markTimeAlias(op, r.aliasKind, r.aliasValue, r.type, r.time, r.payload, r.reason);
        }
    }

    /**
     * Whether a mark for the device would carry its payload now: someone watches it in Hopwake.
     * Always false without the journey service's URL ({@code HOPWAKE_API}) and before the hook has
     * read the capture list.
     */
    public boolean watching(String device) {
        return capture != null && capture.watching(device, Instant.now());
    }

    /** The device an alias stands for, or null while it is not known. */
    public String deviceOf(String aliasKind, String aliasValue) {
        return aliases == null ? null : aliases.device(aliasKind, aliasValue);
    }

    /**
     * Says the job produced one aggregated output, and what went in. Mark a window again when late
     * readings change it: the newest mark counts.
     */
    public void markWindow(Window w) {
        Instant now = Instant.now();
        if (!queue.offer(new Mark(w, now.getEpochSecond() * 1_000_000_000L + now.getNano()))) {
            dropped.incrementAndGet();
        }
    }

    /** Marks dropped because the queue was full or Hopwake could not be reached. */
    public long dropped() {
        return dropped.get();
    }

    /** Marks Hopwake accepted. */
    public long sent() {
        return sent.get();
    }

    private String timeId(String device, String messageType, Instant at) {
        return JourneyIds.time(cfg.tenant, device, messageType, HopTimes.format(at, cfg.timePrecision));
    }

    private void enqueue(Op op, String id, String device, long seq, String messageType, String alias, Supplier<String> payload,
                         String reason) {
        if (op == Op.SERVE) {
            synchronized (served) {
                if (!served.add(id)) {
                    return;
                }
                if (served.size() > SERVED_LIMIT) {
                    served.clear();
                    served.add(id);
                }
            }
        }
        Instant now = Instant.now();
        String sample = sample(device, payload, now);
        // Only the facts are queued; the sender thread writes the JSON.
        String why = op == Op.DROP && reason != null && !reason.isEmpty() ? reason : null;
        if (!queue.offer(new Mark(op, id, device, seq, messageType, alias, sample, why, now.getEpochSecond() * 1_000_000_000L + now.getNano()))) {
            dropped.incrementAndGet();
        }
    }

    /**
     * The payload to send with a mark of the device: prepared here, so only what will be sent (at
     * most 16 KB) waits in the queue. Null when there is none to send.
     */
    private String sample(String device, Supplier<String> payload, Instant now) {
        if (payload == null || capture == null) {
            return null;
        }
        CaptureList.Snapshot list = capture.snapshot();
        if (list == null || !list.watching(device, now)) {
            return null;
        }
        String json;
        try {
            json = payload.get();
        } catch (Exception e) {
            return null; // the service's payload failed; the mark goes without it
        }
        return CaptureList.prepare(json, list.redact());
    }

    private static final class Mark {
        final Op op;
        final String id, device, messageType, alias, payload;
        final String reason; // drop marks only; null: none
        final long seq, unixNanos;
        final Window window; // an aggregated output's mark, instead of a reading's

        Mark(Op op, String id, String device, long seq, String messageType, String alias, String payload, String reason, long unixNanos) {
            this.op = op;
            this.id = id;
            this.device = device;
            this.seq = seq;
            this.messageType = messageType;
            this.alias = alias;
            this.payload = payload;
            this.reason = reason;
            this.unixNanos = unixNanos;
            this.window = null;
        }

        Mark(Window window, long unixNanos) {
            this.op = null;
            this.id = this.device = this.messageType = this.alias = this.payload = this.reason = null;
            this.seq = 0;
            this.unixNanos = unixNanos;
            this.window = window;
        }
    }

    /** An aggregated output's mark: a trace of its own, as the Go hook writes it. */
    private void windowSpan(StringBuilder b, Mark m) {
        Window w = m.window;
        String ns = Long.toString(m.unixNanos);
        byte[] traceId = new byte[16], spanId = new byte[8];
        do {
            ThreadLocalRandom.current().nextBytes(traceId);
        } while (allZero(traceId));
        do {
            ThreadLocalRandom.current().nextBytes(spanId);
        } while (allZero(spanId));
        b.append("{\"traceId\":\"").append(Hex.of(traceId)).append("\",\"spanId\":\"").append(Hex.of(spanId)).append("\",\"name\":");
        Json.string(b, "window " + cfg.hop);
        b.append(",\"kind\":5,\"startTimeUnixNano\":\"").append(ns).append("\",\"endTimeUnixNano\":\"").append(ns).append("\",\"attributes\":[");
        attr(b, "hopwake.schema", "window/v1").append(',');
        attr(b, "hopwake.tenant", cfg.tenant).append(',');
        attr(b, "hopwake.hop", cfg.hop).append(',');
        attr(b, "hopwake.op", "aggregate").append(',');
        attr(b, "hopwake.window.op", w.op).append(',');
        attr(b, "hopwake.window.key", w.key).append(',');
        attr(b, "hopwake.window.start", w.start.toString()).append(',');
        attr(b, "hopwake.window.end", w.end.toString()).append(',');
        attr(b, "hopwake.window.input_hop", w.inputHop).append(',');
        b.append("{\"key\":\"hopwake.window.inputs\",\"value\":{\"intValue\":\"").append(w.inputs).append("\"}},");
        b.append("{\"key\":\"hopwake.window.device_count\",\"value\":{\"intValue\":\"").append(w.devices.size()).append("\"}},");
        attr(b, "hopwake.window.devices", String.join(",", w.devices)).append(',');
        attr(b, "hopwake.window.device_digest", "").append(',');
        attr(b, "hopwake.window.output", cut(w.output, Window.MAX_OUTPUT));
        b.append("]}");
    }

    /** The first max bytes of s in UTF-8, never splitting a character. */
    static String cut(String s, int max) {
        byte[] u = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (u.length <= max) {
            return s;
        }
        int n = max;
        while (n > 0 && (u[n] & 0xC0) == 0x80) {
            n--;
        }
        return new String(u, 0, n, java.nio.charset.StandardCharsets.UTF_8);
    }

    private void span(StringBuilder b, Mark m) {
        if (m.window != null) {
            windowSpan(b, m);
            return;
        }
        Op op = m.op;
        String id = m.id, device = m.device, messageType = m.messageType, alias = m.alias;
        long seq = m.seq;
        String ns = Long.toString(m.unixNanos);
        byte[] spanId = new byte[8];
        do {
            ThreadLocalRandom.current().nextBytes(spanId);
        } while (allZero(spanId));
        b.append("{\"traceId\":\"").append(id).append("\",\"spanId\":\"").append(Hex.of(spanId)).append("\",\"name\":");
        Json.string(b, "hop " + cfg.hop);
        b.append(",\"kind\":5,\"startTimeUnixNano\":\"").append(ns).append("\",\"endTimeUnixNano\":\"").append(ns).append("\",\"attributes\":[");
        attr(b, "hopwake.schema", "hop/v1").append(',');
        attr(b, "hopwake.tenant", cfg.tenant).append(',');
        attr(b, "hopwake.device.id", device).append(',');
        b.append("{\"key\":\"hopwake.seq\",\"value\":{\"intValue\":\"").append(Long.toUnsignedString(seq)).append("\"}},");
        attr(b, "hopwake.journey.id", id).append(',');
        attr(b, "hopwake.hop", cfg.hop).append(',');
        attr(b, "hopwake.op", op.wire()).append(',');
        attr(b, "hopwake.correlation", "derived").append(',');
        b.append("{\"key\":\"hopwake.payload.bytes\",\"value\":{\"intValue\":\"0\"}},");
        attr(b, "messaging.system", "hook");
        if (messageType != null && !messageType.isEmpty()) {
            attr(b.append(','), "hopwake.message.type", messageType);
        }
        if (alias != null) {
            attr(b.append(','), "hopwake.device.alias", alias);
        }
        if (m.reason != null) {
            attr(b.append(','), "hopwake.reason", m.reason);
        }
        if (m.payload != null) {
            attr(b.append(','), "hopwake.payload", m.payload);
        }
        b.append("]}");
    }

    private static StringBuilder attr(StringBuilder b, String key, String value) {
        b.append("{\"key\":\"").append(key).append("\",\"value\":{\"stringValue\":");
        Json.string(b, value == null ? "" : value);
        return b.append("}}");
    }

    private static boolean allZero(byte[] b) {
        for (byte x : b) {
            if (x != 0) {
                return false;
            }
        }
        return true;
    }

    private void flushQuietly() {
        try {
            flush();
        } catch (RuntimeException e) {
            // A hook never takes the service down.
        }
    }

    /** Sends what is queued, waiting at most about 3 seconds per batch. */
    public void flush() {
        List<Mark> batch = new ArrayList<>();
        while (queue.drainTo(batch, 4096) > 0) {
            StringBuilder body = new StringBuilder(resource.length() + batch.size() * 640);
            body.append(resource);
            for (int i = 0; i < batch.size(); i++) {
                if (i > 0) {
                    body.append(',');
                }
                span(body, batch.get(i));
            }
            body.append("]}]}]}");
            try {
                HttpRequest.Builder b = HttpRequest.newBuilder(traces)
                        .timeout(Duration.ofSeconds(3))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body.toString()));
                if (cfg.token != null && !cfg.token.isEmpty()) {
                    b.header("Authorization", "Bearer " + cfg.token);
                }
                HttpRequest req = b.build();
                HttpResponse<Void> resp = http.send(req, HttpResponse.BodyHandlers.discarding());
                if (resp.statusCode() / 100 == 2) {
                    sent.addAndGet(batch.size());
                } else {
                    dropped.addAndGet(batch.size());
                }
            } catch (InterruptedException e) {
                dropped.addAndGet(batch.size());
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // Hopwake is not reachable: these marks are lost, the service carries on.
                dropped.addAndGet(batch.size());
            }
            batch.clear();
        }
    }

    /** Sends what is queued and stops the hook. */
    @Override
    public void close() {
        timer.shutdown();
        try {
            timer.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        flushQuietly();
    }
}
