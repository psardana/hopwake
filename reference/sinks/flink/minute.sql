-- Minute averages per device: Flink reads the readings topic as consumer
-- group flink-minute and commits its offsets to Kafka at each checkpoint.
SET 'execution.checkpointing.interval' = '10s';
SET 'pipeline.name' = 'minute-averages';

CREATE TABLE readings (
  payload ROW<device STRING, seq BIGINT, `time` STRING, temperature_c DOUBLE, humidity_percent DOUBLE>,
  pt AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'readings',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'flink-minute',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'latest',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE minute_averages (
  device STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  readings BIGINT,
  temperature_c DOUBLE,
  humidity_percent DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'readings.minute',
  'properties.bootstrap.servers' = 'kafka:29092',
  'format' = 'json'
);

INSERT INTO minute_averages
SELECT payload.device, window_start, window_end, COUNT(*), AVG(payload.temperature_c), AVG(payload.humidity_percent)
FROM TABLE(TUMBLE(TABLE readings, DESCRIPTOR(pt), INTERVAL '1' MINUTE))
GROUP BY payload.device, window_start, window_end;
