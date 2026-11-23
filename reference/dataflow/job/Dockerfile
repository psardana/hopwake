# syntax=docker/dockerfile:1
# The readings job of the Pub/Sub, Dataflow and BigQuery pipeline, an Apache
# Beam job in Java. Build from the repo root:
#   docker build -f reference/dataflow/job/Dockerfile -t hopwake-dataflow-job .
# Locally it runs on Beam's direct runner against the emulators; the same
# image launches it on Dataflow (--runner=DataflowRunner), where Dataflow's
# workers run it.
FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
COPY pkg/hook/java pkg/hook/java
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -f pkg/hook/java/pom.xml -DskipTests install
COPY reference/dataflow/job/pom.xml reference/dataflow/job/
COPY reference/dataflow/job/src reference/dataflow/job/src
WORKDIR /src/reference/dataflow/job
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/out/lib \
 && cp target/readings-job.jar /out/

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /out /app
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-cp", "/app/readings-job.jar:/app/lib/*", "dev.hopwake.reference.dataflow.ReadingsJob"]
