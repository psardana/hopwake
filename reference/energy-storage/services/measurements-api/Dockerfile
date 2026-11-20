# syntax=docker/dockerfile:1
# Build from the repository root:
#   docker build -f reference/energy-storage/services/measurements-api/Dockerfile -t hopwake-energy-storage-measurements-api-rs .
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY pkg/hook/rust pkg/hook/rust
COPY reference/energy-storage/services/measurements-api reference/energy-storage/services/measurements-api
WORKDIR /src/reference/energy-storage/services/measurements-api
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/reference/energy-storage/services/measurements-api/target \
    cargo build --release --locked && cp target/release/measurements-api /measurements-api

FROM alpine:3.22
COPY --from=build /measurements-api /usr/local/bin/measurements-api
USER nobody
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/measurements-api"]
