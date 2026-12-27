# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY internal ./internal
COPY cmd ./cmd

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG VERSION=dev

RUN mkdir -p /tmp/hub-data && chown 65532:65532 /tmp/hub-data

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/bus-bridge ./cmd/bridge && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/sim ./cmd/sim && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/nervebus ./cmd/nervebus

FROM scratch AS bridge
COPY --from=builder /out/bus-bridge /bus-bridge
# Pre-created directory for hub ledger and checkpoint (writable by UID 65532)
COPY --from=builder --chown=65532:65532 /tmp/hub-data /data/hub
USER 65532:65532
EXPOSE 8081
ENTRYPOINT ["/bus-bridge"]

FROM scratch AS sim
COPY --from=builder /out/sim /sim
USER 65532:65532
ENTRYPOINT ["/sim"]

FROM scratch AS nervebus
COPY --from=builder /out/nervebus /nervebus
USER 65532:65532
ENTRYPOINT ["/nervebus"]
