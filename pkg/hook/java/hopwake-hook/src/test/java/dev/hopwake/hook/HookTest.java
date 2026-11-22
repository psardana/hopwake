package dev.hopwake.hook;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

class HookTest {
    /** A stand-in for Hopwake that keeps what it receives. */
    static final class Collector implements AutoCloseable {
        final HttpServer server;
        final List<String> bodies = new CopyOnWriteArrayList<>();
        final List<String> traceAuth = new CopyOnWriteArrayList<>();
        final List<String> captureAuth = new CopyOnWriteArrayList<>();
        /** The capture list served; with captureStatus other than 200 it is not. */
        volatile String capture = "{\"redact\":[\"owner.email\",\"readings.gps\"],\"watches\":["
                + "{\"device\":\"SN00000042\",\"until\":\"2099-01-01T00:00:00Z\"},"
                + "{\"device\":\"SN00000044\",\"until\":\"2020-01-01T00:00:00Z\"}]}";
        volatile int captureStatus = 200;

        Collector() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/v1/traces", ex -> {
                bodies.add(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                traceAuth.add(String.valueOf(ex.getRequestHeaders().getFirst("Authorization")));
                ex.sendResponseHeaders(200, -1);
                ex.close();
            });
            server.createContext("/api/capture", ex -> {
                captureAuth.add(String.valueOf(ex.getRequestHeaders().getFirst("Authorization")));
                if (captureStatus != 200) {
                    ex.sendResponseHeaders(captureStatus, -1);
                    ex.close();
                    return;
                }
                byte[] b = capture.getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(200, b.length);
                ex.getResponseBody().write(b);
                ex.close();
            });
            server.createContext("/api/aliases", ex -> {
                byte[] b = "[{\"kind\":\"assetId\",\"value\":\"100042\",\"device\":\"SN00000042\",\"seen\":3}]".getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(200, b.length);
                ex.getResponseBody().write(b);
                ex.close();
            });
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        int spans() {
            int n = 0;
            for (String b : bodies) {
                n += b.split("\"traceId\"", -1).length - 1;
            }
            return n;
        }

        /** Every hop span received, as its attributes. */
        @SuppressWarnings("unchecked")
        List<Map<String, String>> attributes() {
            List<Map<String, String>> out = new ArrayList<>();
            for (String body : bodies) {
                Map<String, Object> doc = (Map<String, Object>) TestJson.parse(body);
                for (Object rs : (List<Object>) doc.get("resourceSpans")) {
                    for (Object ss : (List<Object>) ((Map<String, Object>) rs).get("scopeSpans")) {
                        for (Object span : (List<Object>) ((Map<String, Object>) ss).get("spans")) {
                            Map<String, String> attrs = new HashMap<>();
                            for (Object a : (List<Object>) ((Map<String, Object>) span).get("attributes")) {
                                Map<String, Object> am = (Map<String, Object>) a;
                                Map<String, Object> v = (Map<String, Object>) am.get("value");
                                Object x = v.containsKey("stringValue") ? v.get("stringValue") : v.get("intValue");
                                attrs.put((String) am.get("key"), String.valueOf(x));
                            }
                            out.add(attrs);
                        }
                    }
                }
            }
            return out;
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    static void await(BooleanSupplier ready, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!ready.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    static final String PAYLOAD = "{\"device_id\":\"SN00000042\",\"owner\":{\"email\":\"ops@example.org\",\"site\":\"north\"},"
            + "\"readings\":[{\"gps\":\"52.5,13.4\",\"w\":1200},{\"gps\":\"52.6,13.5\",\"w\":800}],\"power_w\":2000}";

    @Test
    void payloadsOnlyForWatchedDevices() throws Exception {
        try (Collector c = new Collector();
             Hook h = Hook.create(HookConfig.forHop("hook:latest.stored").tenant("t").endpoint(c.url()).aliases(c.url()).token("s3cret"))) {
            await(() -> h.watching("SN00000042"), "the capture list");
            await(() -> h.deviceOf("assetId", "100042") != null, "the alias list");
            assertFalse(h.watching("SN00000043"), "not on the list");
            assertFalse(h.watching("SN00000044"), "its watch has ended");
            assertTrue(c.captureAuth.contains("Bearer s3cret"), c.captureAuth.toString());

            AtomicInteger built = new AtomicInteger();
            Instant at = Instant.parse("2026-11-18T10:00:01.250Z");
            h.mark(Op.STORE, Reading.time("SN00000042", "m", at).payload(PAYLOAD));
            h.markTime(Op.STORE, "SN00000043", "m", at, () -> {
                built.incrementAndGet();
                return PAYLOAD;
            });
            h.mark(Op.STORE, "SN00000044", 1, () -> {
                built.incrementAndGet();
                return PAYLOAD;
            });
            h.mark(Op.STORE, Reading.seq("SN00000042", 2).payload(() -> {
                throw new IllegalStateException("the service's own bug");
            }));
            h.mark(Op.STORE, "SN00000042", 3, () -> "[1,2]");
            assertTrue(h.markTimeAlias(Op.SERVE, "assetId", "100042", "m", at, () -> "{\"seq\":4}"));
            assertTrue(h.mark(Op.STORE, Reading.time("SN00000042", "m", at).teach("assetId", "100042").payload(() -> "{\"seq\":5}")));
            assertEquals(0, built.get(), "a payload was built for a device nobody watches");
            h.flush();

            List<Map<String, String>> spans = c.attributes();
            assertEquals(7, spans.size());
            assertEquals(Map.of("device_id", "SN00000042",
                            "owner", Map.of("email", "\u2039redacted\u203a", "site", "north"),
                            "readings", List.of(Map.of("gps", "\u2039redacted\u203a", "w", 1200.0), Map.of("gps", "\u2039redacted\u203a", "w", 800.0)),
                            "power_w", 2000.0),
                    TestJson.parse(spans.get(0).get("hopwake.payload")));
            assertFalse(spans.get(1).containsKey("hopwake.payload"), "SN00000043 is not watched");
            assertFalse(spans.get(2).containsKey("hopwake.payload"), "SN00000044's watch has ended");
            assertFalse(spans.get(3).containsKey("hopwake.payload"), "the payload threw");
            assertFalse(spans.get(4).containsKey("hopwake.payload"), "not a JSON object");
            assertEquals("SN00000042", spans.get(5).get("hopwake.device.id"));
            assertEquals("{\"seq\":4}", spans.get(5).get("hopwake.payload"), "an alias mark: the device it resolved to is watched");
            assertEquals("{\"seq\":5}", spans.get(6).get("hopwake.payload"), "teaching keeps the payload");
            assertTrue(c.traceAuth.stream().allMatch("Bearer s3cret"::equals), c.traceAuth.toString());
        }
    }

    @Test
    void nothingWatchedWithoutTheCaptureList() throws Exception {
        try (Collector c = new Collector()) {
            c.captureStatus = 503;
            AtomicInteger built = new AtomicInteger();
            try (Hook h = Hook.create(HookConfig.forHop("hook:latest.stored").tenant("t").endpoint(c.url()).aliases(c.url()))) {
                await(() -> !c.captureAuth.isEmpty(), "a capture list request");
                Thread.sleep(100);
                assertFalse(h.watching("SN00000042"), "the list never arrived");
                h.markTime(Op.STORE, "SN00000042", "m", Instant.now(), () -> {
                    built.incrementAndGet();
                    return PAYLOAD;
                });
                h.flush();
                assertEquals(1, c.spans());
                assertFalse(c.attributes().get(0).containsKey("hopwake.payload"));
            }
            try (Hook h = Hook.create(HookConfig.forHop("hook:latest.stored").tenant("t").endpoint(c.url()))) {
                assertFalse(h.watching("SN00000042"), "no HOPWAKE_API");
                h.markTime(Op.STORE, "SN00000042", "m", Instant.now(), () -> {
                    built.incrementAndGet();
                    return PAYLOAD;
                });
            }
            assertEquals(0, built.get());
        }
    }

    @Test
    void aFailedFetchKeepsTheList() throws Exception {
        try (Collector c = new Collector();
             Hook h = Hook.create(HookConfig.forHop("hook:latest.stored").tenant("t").endpoint(c.url()).aliases(c.url()))) {
            await(() -> h.watching("SN00000042"), "the capture list");
            int asked = c.captureAuth.size();
            c.captureStatus = 500;
            long deadline = System.currentTimeMillis() + 8_000;
            while (c.captureAuth.size() == asked && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            assertTrue(c.captureAuth.size() > asked, "the list is followed every 5 s");
            Thread.sleep(100);
            assertTrue(h.watching("SN00000042"));

            c.capture = "{\"redact\":[],\"watches\":[]}";
            c.captureStatus = 200;
            await(() -> !h.watching("SN00000042"), "the new list");
        }
    }

    @Test
    void captureListsThatAreNotTaken() {
        assertNull(CaptureList.read("{\"watches\":[]}"), "no redact list");
        assertNull(CaptureList.read("{\"redact\":null,\"watches\":[]}"));
        assertNull(CaptureList.read("{\"redact\":[1],\"watches\":[]}"));
        assertNull(CaptureList.read("{\"redact\":[],\"watches\":[{\"device\":\"a\",\"until\":\"soon\"}]}"));
        assertNull(CaptureList.read("not json"));
        CaptureList.Snapshot s = CaptureList.read("{\"redact\":[\"a.b\"],\"watches\":[{\"device\":\"a\",\"until\":\"2026-11-20T15:00:00.5+01:00\"}]}");
        assertEquals(List.of("a.b"), s.redact());
        assertTrue(s.watching("a", Instant.parse("2026-11-20T14:00:00Z")));
        assertFalse(s.watching("a", Instant.parse("2026-11-20T14:00:00.5Z")), "until is not included");
    }

    @Test
    void payloadNumbersAndTextKeepTheirValue() {
        String in = "{\"big\":12345678901234567890123,\"f\":1.50e+3,\"s\":\"<a & b>\\u2028\\ud800\\ud83d\\ude00\",\"n\":null,\"t\":true}";
        assertEquals("{\"big\":12345678901234567890123,\"f\":1.50e+3,\"s\":\"\\u003ca \\u0026 b\\u003e\\u2028\ufffd\ud83d\ude00\",\"n\":null,\"t\":true}",
                CaptureList.prepare(in, List.of("n.x")));
        assertEquals("{\"n\":\"\u2039redacted\u203a\"}", CaptureList.prepare("{\"n\":null}", List.of("n")));
        for (String bad : new String[] {"{\"a\":01}", "{\"a\":1,}", "{\"a\":1} x", "{'a':1}", "{\"a\":\"\t\"}", "{\"a\":-}", "{\"a\":tru}", "[".repeat(20_000)}) {
            assertNull(CaptureList.prepare(bad, List.of()), bad.length() > 40 ? "deep" : bad);
        }
    }

    @Test
    void aReasonGoesOnlyWithADrop() throws Exception {
        try (Collector c = new Collector();
             Hook h = Hook.create(HookConfig.forHop("hook:ingest.http").tenant("t").endpoint(c.url()).aliases(c.url()))) {
            await(() -> h.deviceOf("assetId", "100042") != null, "the alias list");
            Instant at = Instant.parse("2026-11-18T10:00:01.250Z");
            h.mark(Op.RECEIVE, Reading.seq("dev-1", 1).reason("not sent: receive"));
            h.mark(Op.DROP, Reading.seq("dev-1", 2).reason("humidity_percent 140 is outside 0 to 100"));
            h.mark(Op.DROP, "dev-1", 3);
            h.mark(Op.DROP, Reading.seq("dev-1", 4).reason(""));
            h.mark(Op.DROP, Reading.seq("dev-1", "7", 5).reason("boot"));
            h.mark(Op.DROP, Reading.time("SN00000042", "m", at).reason("time"));
            h.mark(Op.DROP, Reading.time("SN00000042", "m", at).reason("teach").teach("assetId", "100042"));
            assertTrue(h.mark(Op.DROP, Reading.byAlias("assetId", "100042", "m", at).reason("alias")));
            h.mark(Op.STORE, Reading.seq("dev-1", 6).reason("not sent: store"));
            h.mark(Op.SERVE, Reading.seq("dev-1", 7).reason("not sent: serve"));
            h.mark(Op.ROUTE, Reading.seq("dev-1", 9).reason("not sent: route"));
            h.flush();

            List<String> got = new ArrayList<>();
            for (Map<String, String> a : c.attributes()) {
                got.add(a.get("hopwake.op") + " " + a.get("hopwake.seq") + " " + a.getOrDefault("hopwake.device.alias", "-") + " "
                        + a.getOrDefault("hopwake.reason", "(none)"));
            }
            assertEquals(List.of(
                    "receive 1 - (none)",
                    "drop 2 - humidity_percent 140 is outside 0 to 100",
                    "drop 3 - (none)",
                    "drop 4 - (none)",
                    "drop 5 - boot",
                    "drop 0 - time",
                    "drop 0 assetId:100042 teach",
                    "drop 0 assetId:100042 alias",
                    "store 6 - (none)",
                    "serve 7 - (none)",
                    "route 9 - (none)"), got);
        }
    }

    @Test
    void servesOnceStoresAlways() throws Exception {
        try (Collector c = new Collector();
             Hook h = Hook.create(HookConfig.forHop("hook:api.served").tenant("t").endpoint(c.url()))) {
            h.mark(Op.SERVE, "dev-1", 7);
            h.mark(Op.SERVE, "dev-1", 7);
            h.mark(Op.STORE, "dev-1", 7);
            h.mark(Op.STORE, "dev-1", 7);
            h.flush();
            assertEquals(3, c.spans());
            assertTrue(c.bodies.get(0).contains("\"hopwake.journey.id\",\"value\":{\"stringValue\":\"" + JourneyIds.seq("t", "dev-1", 7)));
        }
    }

    @Test
    void unknownAliasSendsNothing() throws Exception {
        try (Collector c = new Collector();
             Hook h = Hook.create(HookConfig.forHop("hook:api.served").tenant("t").endpoint(c.url()).aliases(c.url()))) {
            long deadline = System.currentTimeMillis() + 5000;
            while (h.deviceOf("assetId", "100042") == null && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertEquals("SN00000042", h.deviceOf("assetId", "100042"));
            assertFalse(h.markTimeAlias(Op.SERVE, "assetId", "999", "x", Instant.now()));
            h.flush();
            assertEquals(0, c.spans());
            assertTrue(h.markTimeAlias(Op.SERVE, "assetId", "100042", "x", Instant.now()));
            h.flush();
            assertEquals(1, c.spans());
            assertTrue(c.bodies.get(0).contains("assetId:100042"));
        }
    }

    @Test
    void noAliasListMeansUnknown() {
        try (Hook h = Hook.create(HookConfig.forHop("hook:x").tenant("t").endpoint("http://127.0.0.1:1"))) {
            assertFalse(h.markTimeAlias(Op.SERVE, "assetId", "1", "x", Instant.now()));
        }
    }

    @Test
    void neverBlocksWhenHopwakeIsAway() {
        // Port 1 refuses connections; the queue fills and drops rather than wait.
        try (Hook h = Hook.create(HookConfig.forHop("hook:x").tenant("t").endpoint("http://127.0.0.1:1"))) {
            long start = System.nanoTime();
            for (int i = 0; i < 200_000; i++) {
                h.mark(Op.STORE, "dev", i);
            }
            long ms = (System.nanoTime() - start) / 1_000_000;
            assertTrue(ms < 3000, "200,000 marks took " + ms + " ms");
            assertTrue(h.dropped() > 0);
        }
    }

    @Test
    void tenantAndHopAreRequired() {
        assertThrows(IllegalArgumentException.class, () -> HookConfig.forHop("").tenant("t").resolve(java.util.Map.of()));
        assertThrows(IllegalArgumentException.class, () -> HookConfig.forHop("hook:x").resolve(java.util.Map.of()));
    }

    @Test
    void windowOutputIsCutWithoutSplittingACharacter() {
        String s = "a".repeat(2047) + "é";
        assertEquals("a".repeat(2047), Hook.cut(s, 2048));
        assertEquals("short", Hook.cut("short", 2048));
    }
}
