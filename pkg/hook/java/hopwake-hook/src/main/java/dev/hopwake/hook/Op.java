package dev.hopwake.hook;

/** What a service did with a reading. */
public enum Op {
    /** The service kept the reading, for example in a database. */
    STORE("store"),
    /** The service handed the reading to someone, for example in an API response. */
    SERVE("serve"),
    /**
     * The service took the reading in, for example an ingest service that accepted a device's
     * request, or a consumer of a Kafka topic.
     */
    RECEIVE("receive"),
    /**
     * The service passed the reading on, and where it went acknowledged it, for example a worker
     * whose publish a stream confirmed, or a record sent to another topic.
     */
    ROUTE("route"),
    /** The service refused or lost the reading; say why with {@link Reading#reason(String)}. */
    DROP("drop");

    private final String wire;

    Op(String wire) {
        this.wire = wire;
    }

    /** The op as it travels on hop events. */
    public String wire() {
        return wire;
    }
}
