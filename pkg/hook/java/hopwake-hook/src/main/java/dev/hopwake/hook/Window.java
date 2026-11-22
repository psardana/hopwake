package dev.hopwake.hook;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * One aggregated output a job made, and what it was built from: an hourly or daily total, a median
 * per site.
 *
 * <pre>
 * hook.markWindow(Window.of("delta", "100046", dayStart, dayEnd)
 *         .inputHop("hook:series.stored").inputs(276).devices(List.of("assetId:100046"))
 *         .output("{\"total_kwh\":4.2}"));
 * </pre>
 *
 * <p>Devices may be named by an alias the job knows them by ({@code assetId:100046}); Hopwake
 * resolves it. Mark a window again when late readings change it: the newest mark counts.
 */
public final class Window {
    /** Outputs longer than this are cut, as in every hook. */
    public static final int MAX_OUTPUT = 2048;

    final String op;
    final String key;
    final Instant start;
    final Instant end;
    final String inputHop;
    final long inputs;
    final List<String> devices;
    final String output;

    private Window(String op, String key, Instant start, Instant end, String inputHop, long inputs, List<String> devices, String output) {
        this.op = op;
        this.key = key;
        this.start = start;
        this.end = end;
        this.inputHop = inputHop;
        this.inputs = inputs;
        this.devices = devices;
        this.output = output;
    }

    /** An output of {@code op} (sum, delta, avg, median, ...) for {@code key} over [start, end). */
    public static Window of(String op, String key, Instant start, Instant end) {
        return new Window(op == null ? "" : op, Objects.requireNonNull(key), Objects.requireNonNull(start), Objects.requireNonNull(end), "", 0, List.of(), "");
    }

    /** The hop its inputs were read at, such as {@code hook:series.stored}. */
    public Window inputHop(String hop) {
        return new Window(op, key, start, end, hop == null ? "" : hop, inputs, devices, output);
    }

    /** How many readings went in. */
    public Window inputs(long n) {
        return new Window(op, key, start, end, inputHop, n, devices, output);
    }

    /** The devices whose readings went in, by ID or by alias. */
    public Window devices(List<String> ids) {
        return new Window(op, key, start, end, inputHop, inputs, List.copyOf(ids), output);
    }

    /** The output itself, short; cut at {@link #MAX_OUTPUT} bytes. */
    public Window output(String out) {
        return new Window(op, key, start, end, inputHop, inputs, devices, out == null ? "" : out);
    }
}
