# Flink with the Kafka SQL connector, for the minute-averages job.
FROM flink:1.20.1-java17
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/
COPY --chmod=644 minute.sql /opt/flink/minute.sql
