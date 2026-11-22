package dev.hopwake.hook.conformance;

import dev.hopwake.hook.Hook;
import dev.hopwake.hook.HookConfig;
import dev.hopwake.hook.Op;
import dev.hopwake.hook.Reading;
import dev.hopwake.hook.Window;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/** The hook conformance script (docs/hooks.md), run under cmd/hookcheck. */
public final class Main {
    public static void main(String[] args) throws Exception {
        Instant at = Instant.parse("2026-11-18T10:00:00.750Z");
        String type = "telemetry.measurements.Measurement";
        try (Hook h = Hook.create(HookConfig.forHop(System.getenv("HOPWAKE_HOP")).service("conformance-java"))) {
            h.mark(Op.STORE, "dev-00042", 1683);
            h.markBoot(Op.STORE, "dev-00042", "7", 12);
            h.mark(Op.SERVE, "dev-00042", 1683);
            h.mark(Op.SERVE, "dev-00042", 1683); // the same reading served again: not sent
            h.markTime(Op.STORE, "SN00000042", type, at);
            h.markTimeTeach(Op.STORE, "SN00000042", "assetId", "100042", type, at);
            long deadline = System.currentTimeMillis() + 15_000;
            while (!h.markTimeAlias(Op.SERVE, "assetId", "100042", type, at)) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("the alias list never arrived");
                }
                Thread.sleep(100);
            }
            if (h.markTimeAlias(Op.SERVE, "assetId", "999999", type, at)) {
                throw new IllegalStateException("an unknown alias was marked");
            }
            deadline = System.currentTimeMillis() + 15_000;
            while (!h.watching("SN00000042")) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("the capture list never arrived");
                }
                Thread.sleep(100);
            }
            if (h.watching("SN00000043")) {
                throw new IllegalStateException("SN00000043 is watched, but the capture list does not name it");
            }
            Instant sampled = Instant.parse("2026-11-18T10:00:01.250Z");
            String payload = "{\"device_id\":\"SN00000042\",\"owner\":{\"email\":\"ops@example.org\",\"site\":\"north\"},"
                    + "\"readings\":[{\"gps\":\"52.5,13.4\",\"w\":1200},{\"gps\":\"52.6,13.5\",\"w\":800}],\"power_w\":2000}";
            h.mark(Op.STORE, Reading.time("SN00000042", type, sampled).payload(payload));
            AtomicBoolean called = new AtomicBoolean();
            h.markTime(Op.STORE, "SN00000043", type, sampled, () -> {
                called.set(true);
                return payload;
            });
            if (called.get()) {
                throw new IllegalStateException("the payload of a device nobody watches was built");
            }
            // A reason goes only with a drop mark.
            h.mark(Op.RECEIVE, Reading.seq("dev-00042", 1684).reason("not sent"));
            h.mark(Op.DROP, Reading.seq("dev-00042", 1685).reason("humidity_percent 140 is outside 0 to 100"));
            h.mark(Op.ROUTE, "dev-00042", 1686);
            Instant day = Instant.parse("2026-11-18T00:00:00Z");
            h.markWindow(Window.of("delta", "100042", day, day.plusSeconds(86_400))
                    .inputHop("hook:series.stored").inputs(276).devices(List.of("assetId:100042"))
                    .output("{\"total_kwh\":4.2}"));
        }
    }
}
