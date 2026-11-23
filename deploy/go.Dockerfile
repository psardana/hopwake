# Builds one Hopwake command: --build-arg CMD=tap or CMD=journey
# Go cross-compiles on the machine that builds, so an image for another
# architecture (--platform linux/amd64 on an Arm machine) builds as fast.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG CMD
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/app ./cmd/${CMD}

FROM alpine:3.22
COPY --from=build /out/app /usr/local/bin/app
ENTRYPOINT ["/usr/local/bin/app"]
