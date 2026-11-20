# syntax=docker/dockerfile:1
# The energy-storage measurements service in Java / Spring Boot. Build from the repo root:
#   docker build -f reference/energy-storage/services/measurements-service/Dockerfile -t hopwake-measurements-service-java .
FROM maven:3.9.11-eclipse-temurin-21 AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src

# The Hopwake hook and Spring Boot starter, into the local repository.
COPY pkg/hook/java pkg/hook/java
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -f pkg/hook/java/pom.xml -DskipTests install

# The descriptor set, file by file so one .proto that does not compile does not hide the others
# (as the Go stand-in loads them). Concatenated sets are one set.
COPY reference/energy-storage/protos reference/energy-storage/protos
RUN mkdir -p /out/sets \
 && cd reference/energy-storage/protos \
 && for f in $(find . -name '*.proto' | sed 's|^\./||' | sort); do \
      protoc -I . -I /usr/include --include_imports --descriptor_set_out="/out/sets/$(echo "$f" | tr / _).desc" "$f" \
        || echo "skipped $f"; \
    done \
 && cat /out/sets/*.desc > /out/protos.desc

# The service; its tests run against the descriptor set and the scenario's record map.
COPY reference/energy-storage/record-map.yaml reference/energy-storage/master-data.csv reference/energy-storage/
COPY reference/energy-storage/services/measurements-service/pom.xml reference/energy-storage/services/measurements-service/
COPY reference/energy-storage/services/measurements-service/src reference/energy-storage/services/measurements-service/src
WORKDIR /src/reference/energy-storage/services/measurements-service
RUN --mount=type=cache,target=/root/.m2 mvn -B -Dprotos.desc=/out/protos.desc package \
 && cp target/measurements-service.jar /out/app.jar

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /out/protos.desc /app/protos.desc
COPY --from=build /out/app.jar /app/app.jar
ENV SVC_PROTOS=/app/protos.desc
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
