# Kafka Connect with the JDBC sink (Postgres) and the S3 sink, from Confluent
# Hub at build time.
FROM confluentinc/cp-kafka-connect:7.9.0
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.8.0 \
 && confluent-hub install --no-prompt confluentinc/kafka-connect-s3:10.5.23
