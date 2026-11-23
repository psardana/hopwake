package dev.hopwake.reference.dataflow;

import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.InsertAllRequest;
import com.google.cloud.bigquery.InsertAllResponse;
import com.google.cloud.bigquery.TableId;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import dev.hopwake.hook.Hook;
import dev.hopwake.hook.HookConfig;
import dev.hopwake.hook.Op;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessageWithAttributesCoder;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubOptions;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/**
 * The readings job of the Pub/Sub, Dataflow and BigQuery pipeline (reference/dataflow). It reads
 * readings from the subscription telemetry-dataflow, keeps those from the sites it knows, marks
 * each with the Hopwake hook as parsed, and writes it to the BigQuery table telemetry.readings
 * with a streaming insert. A reading that is not JSON, or that BigQuery refuses, goes to the
 * topic readings-dead with the reason in its reason attribute.
 *
 * <p>The same code runs on Dataflow and, locally, on the direct runner against the Pub/Sub and
 * BigQuery emulators. It writes with the BigQuery client rather than BigQueryIO so that it can,
 * and so that each refused row comes back with BigQuery's own reason.
 */
public final class ReadingsJob {

    /** The job's options, besides Beam's own. */
    public interface Options extends GcpOptions, PubsubOptions, StreamingOptions {
        @Description("Subscription the job reads, by name")
        @Default.String("telemetry-dataflow")
        String getSubscription();

        void setSubscription(String v);

        @Description("Topic refused readings go to, by name")
        @Default.String("readings-dead")
        String getDeadTopic();

        void setDeadTopic(String v);

        @Description("BigQuery table, dataset.table")
        @Default.String("telemetry.readings")
        String getTable();

        void setTable(String v);

        @Description("Sites the job knows; readings from other sites are left out")
        @Default.String("s1,s2,s3")
        String getKnownSites();

        void setKnownSites(String v);

        @Description("BigQuery emulator, such as http://bigquery:9050; empty for BigQuery itself")
        @Default.String("")
        String getBigQueryHost();

        void setBigQueryHost(String v);

        @Description("Fill the arrived column in the job, for a BigQuery that ignores column defaults (the emulator)")
        @Default.Boolean(false)
        boolean getFillArrived();

        void setFillArrived(boolean v);

        @Description("Hopwake's OTLP/HTTP endpoint for the hook's marks; empty: no marks")
        @Default.String("")
        String getHopwakeEndpoint();

        void setHopwakeEndpoint(String v);

        @Description("Hopwake project (tenant)")
        @Default.String("dataflow")
        String getHopwakeTenant();

        void setHopwakeTenant(String v);

        @Description("Hopwake's journey service, for the capture list that says which devices' payloads the hook sends; empty: none")
        @Default.String("")
        String getHopwakeApi();

        void setHopwakeApi(String v);

        @Description("Hopwake machine token for the hook")
        @Default.String("")
        String getHopwakeToken();

        void setHopwakeToken(String v);
    }

    /** One reading on its way to BigQuery: its row and the message it came in. */
    static final class Reading implements Serializable {
        final String device;
        final long seq;
        final Map<String, Object> row;
        final byte[] data;

        Reading(String device, long seq, Map<String, Object> row, byte[] data) {
            this.device = device;
            this.seq = seq;
            this.row = row;
            this.data = data;
        }

        // Beam compares elements by value; without these it warns for every one.
        @Override
        public boolean equals(Object o) {
            return o instanceof Reading r && seq == r.seq && java.util.Objects.equals(device, r.device)
                    && row.equals(r.row) && Arrays.equals(data, r.data);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(device, seq, Arrays.hashCode(data));
        }
    }

    static final TupleTag<Reading> ROWS = new TupleTag<>() {};
    static final TupleTag<PubsubMessage> DEAD = new TupleTag<>() {};

    static PubsubMessage dead(byte[] data, String device, String reason) {
        Map<String, String> attrs = new HashMap<>();
        if (device != null) {
            attrs.put("device", device);
        }
        attrs.put("reason", reason);
        return new PubsubMessage(data, attrs);
    }

    /** Parses a reading, leaves out sites the job does not know, and marks the rest as parsed. */
    static final class Parse extends DoFn<PubsubMessage, Reading> {
        private final Set<String> sites;
        private final String endpoint, tenant, token, api;
        private transient Hook hook;
        private final Counter unknownSite = Metrics.counter(Parse.class, "unknown-site");

        Parse(Options o) {
            this.sites = Arrays.stream(o.getKnownSites().split(",")).map(String::trim).collect(Collectors.toSet());
            this.endpoint = o.getHopwakeEndpoint();
            this.tenant = o.getHopwakeTenant();
            this.token = o.getHopwakeToken();
            this.api = o.getHopwakeApi();
        }

        @Setup
        public void setup() {
            if (!endpoint.isEmpty()) {
                hook = Hook.create(HookConfig.forHop("hook:dataflow.parsed").service("readings-job")
                        .tenant(tenant).endpoint(endpoint).token(token.isEmpty() ? null : token)
                        .aliases(api.isEmpty() ? null : api));
            }
        }

        @ProcessElement
        public void process(@Element PubsubMessage m, MultiOutputReceiver out) {
            byte[] data = m.getPayload();
            String device = m.getAttribute("device");
            JsonObject j;
            try {
                j = JsonParser.parseString(new String(data, StandardCharsets.UTF_8)).getAsJsonObject();
            } catch (RuntimeException e) {
                out.get(DEAD).output(dead(data, device, "not a JSON object"));
                return;
            }
            if (device == null && j.has("device")) {
                device = j.get("device").getAsString();
            }
            String site = j.has("site") ? j.get("site").getAsString() : "";
            if (!sites.contains(site)) {
                // Readings from sites the job does not know are left out, as its
                // configuration says; nothing else records them.
                unknownSite.inc();
                return;
            }
            long seq = j.has("seq") ? j.get("seq").getAsLong() : 0;
            Map<String, Object> row = new HashMap<>();
            for (String k : List.of("device", "seq", "site", "time", "temperature_c", "humidity_percent")) {
                JsonElement v = j.get(k);
                if (v != null && !v.isJsonNull()) {
                    row.put(k, value(v));
                }
            }
            if (hook != null && device != null) {
                // For a watched device the hook also sends the row as parsed.
                hook.mark(Op.RECEIVE, device, seq, () -> new com.google.gson.Gson().toJson(row));
            }
            out.get(ROWS).output(new Reading(device, seq, row, data));
        }

        @Teardown
        public void teardown() {
            if (hook != null) {
                hook.close();
            }
        }
    }

    /** A JSON value as BigQuery's client sends it: whole numbers as longs, other numbers as doubles. */
    static Object value(JsonElement v) {
        if (v.isJsonPrimitive() && v.getAsJsonPrimitive().isNumber()) {
            String n = v.getAsNumber().toString();
            return n.contains(".") || n.contains("e") || n.contains("E") ? Double.parseDouble(n) : Long.parseLong(n);
        }
        return v.getAsString();
    }

    /** Writes each reading to BigQuery; a refused one goes on to the dead-letter topic with why. */
    static final class Write extends DoFn<Reading, PubsubMessage> {
        private final String project, table, host;
        private final boolean fillArrived;
        private transient BigQuery bq;
        private transient TableId tableId;

        Write(Options o) {
            this.project = o.getProject();
            this.table = o.getTable();
            this.host = o.getBigQueryHost();
            this.fillArrived = o.getFillArrived();
        }

        @Setup
        public void setup() {
            BigQueryOptions.Builder b = BigQueryOptions.newBuilder().setProjectId(project);
            if (!host.isEmpty()) {
                b.setHost(host).setCredentials(NoCredentials.getInstance());
            }
            bq = b.build().getService();
            String[] t = table.split("\\.", 2);
            tableId = TableId.of(project, t[0], t[1]);
        }

        @ProcessElement
        public void process(@Element Reading r, OutputReceiver<PubsubMessage> dead) {
            Map<String, Object> row = r.row;
            if (fillArrived) {
                row = new HashMap<>(row);
                row.put("arrived", Instant.now().toString());
            }
            String why;
            try {
                InsertAllResponse res = bq.insertAll(InsertAllRequest.newBuilder(tableId).addRow(row).build());
                if (!res.hasErrors()) {
                    return;
                }
                why = res.getInsertErrors().values().stream().flatMap(List::stream)
                        .map(BigQueryError::getMessage).findFirst().orElse("refused");
            } catch (BigQueryException e) {
                // A request BigQuery refuses as invalid is this reading's fault; the
                // emulator answers a bad value with a 500. Anything else is BigQuery's,
                // and the reading is tried again.
                if (e.getCode() != 400 && !(host.startsWith("http://") && e.getCode() == 500)) {
                    throw e;
                }
                why = e.getMessage();
            }
            dead.output(dead(r.data, r.device, "BigQuery refused it: " + why));
        }
    }

    public static void main(String[] args) {
        Options o = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
        o.setStreaming(true);
        Pipeline p = Pipeline.create(o);
        String project = o.getProject();
        PCollectionTuple parsed = p
                .apply("Read telemetry", PubsubIO.readMessagesWithAttributes()
                        .fromSubscription("projects/" + project + "/subscriptions/" + o.getSubscription()))
                .apply("Parse", ParDo.of(new Parse(o)).withOutputTags(ROWS, TupleTagList.of(DEAD)));
        parsed.get(ROWS).setCoder(SerializableCoder.of(Reading.class));
        PCollection<PubsubMessage> refused = parsed.get(ROWS)
                .apply("Write to BigQuery", ParDo.of(new Write(o)))
                .setCoder(PubsubMessageWithAttributesCoder.of());
        PCollectionList.of(parsed.get(DEAD).setCoder(PubsubMessageWithAttributesCoder.of())).and(refused)
                .apply("Dead letters", Flatten.pCollections())
                .apply("Write dead letters", PubsubIO.writeMessages().to("projects/" + project + "/topics/" + o.getDeadTopic()));
        PipelineResult result = p.run();
        // On the direct runner the job runs here, so wait for it; on Dataflow it
        // runs on Dataflow's workers, and launching it is all this does.
        if (o.getRunner().getSimpleName().equals("DirectRunner")) {
            result.waitUntilFinish();
        }
    }
}
