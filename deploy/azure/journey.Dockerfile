# The journey service for the Azure deployment (ADR 0033), with both projects'
# rules, fleets, protos and profiles inside. Container Apps runs linux/amd64;
# Go cross-compiles, so this builds quickly on any machine:
#   docker buildx build --platform linux/amd64 -f deploy/azure/journey.Dockerfile .
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o /out/journey ./cmd/journey

FROM alpine:3.22
COPY --from=build /out/journey /usr/local/bin/journey
COPY deploy/azure/projects/projects.yaml /etc/hopwake/projects/
COPY reference/azure/cloud-rules.yaml reference/azure/fleet.txt /etc/hopwake/projects/azure/
COPY deploy/azure/projects/azure-builtin.yaml /etc/hopwake/projects/azure-builtin/rules.yaml
COPY deploy/azure/projects/azure-builtin-fleet.txt /etc/hopwake/projects/azure-builtin/fleet.txt
COPY reference/energy-storage/rules.yaml reference/energy-storage/fleet.txt /etc/hopwake/projects/energy-storage/
COPY reference/energy-storage/protos /etc/hopwake/projects/energy-storage/protos
COPY reference/energy-storage/profiles /etc/hopwake/projects/energy-storage/profiles
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/journey"]
