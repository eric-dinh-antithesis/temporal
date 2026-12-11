# Driver and client images for the Antithesis harness. Build context: antithesis/temporal.
FROM golang:1-trixie AS build
ARG ANTITHESIS_SDK_VERSION=v0.9.0
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@${ANTITHESIS_SDK_VERSION}
WORKDIR /src
COPY workload/go.mod workload/go.sum ./
RUN go mod download
COPY workload/ .
ENV CGO_ENABLED=1
# The client is instrumented together with the Temporal Go SDK it runs, which
# holds the worker's protocol: polling, sticky queues, task completion, retries.
RUN ANTITHESIS_INSTRUMENT=temporal-antithesis/workload,go.temporal.io/sdk ANTITHESIS_SYMBOLS_DIR=/symbols-client \
      go build -toolexec=antithesis-go-toolexec -o /out/client ./cmd/client && \
    test "$(go tool nm /out/client | grep -c 'voidstarHandler).init_coverage')" -gt 0
RUN ANTITHESIS_INSTRUMENT=temporal-antithesis/workload ANTITHESIS_SYMBOLS_DIR=/symbols-driver \
      go build -toolexec=antithesis-go-toolexec -o /out/driver ./cmd/driver && \
    test "$(go tool nm /out/driver | grep -c 'voidstarHandler).init_coverage')" -gt 0

FROM debian:trixie-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl jq socat procps iproute2 && \
    rm -rf /var/lib/apt/lists/*

FROM runtime AS client
COPY --from=build /out/client /usr/local/bin/
COPY --from=build /symbols-client /symbols
CMD ["/usr/local/bin/client"]

FROM runtime AS driver
COPY --from=build /out/driver /usr/local/bin/
COPY --from=build /symbols-driver /symbols
COPY workload/first_start_workload workload/serial_driver_wait /opt/antithesis/test/v1/main/
RUN chmod 755 /opt/antithesis/test/v1/main/*
CMD ["/usr/local/bin/driver"]
