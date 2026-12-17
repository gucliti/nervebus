# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY internal ./internal
COPY cmd ./cmd

ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/bus-bridge ./cmd/bridge && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/sim ./cmd/sim && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/bus-runner ./cmd/runner

FROM scratch AS bridge
COPY --from=builder /out/bus-bridge /bus-bridge
USER 65532:65532
EXPOSE 8081
ENTRYPOINT ["/bus-bridge"]

FROM scratch AS sim
COPY --from=builder /out/sim /sim
USER 65532:65532
ENTRYPOINT ["/sim"]

FROM scratch AS runner
COPY --from=builder /out/bus-runner /bus-runner
USER 65532:65532
ENTRYPOINT ["/bus-runner"]
