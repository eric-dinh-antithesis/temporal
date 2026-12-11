# Instrumented Temporal server for Antithesis. Build context: the repository root.
FROM golang:1-trixie AS build
ARG ANTITHESIS_SDK_VERSION=v0.9.0
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@${ANTITHESIS_SDK_VERSION}
WORKDIR /src
COPY go.mod go.sum ./
COPY common/testx/go.mod common/testx/go.sum* common/testx/
RUN go mod download
COPY . .
# The instrumented code imports the SDK, so the build's copy of go.mod needs it.
# This changes only the image's copy, not the repository.
RUN go get github.com/antithesishq/antithesis-sdk-go@${ANTITHESIS_SDK_VERSION}
# Tools used for setup and debugging; not instrumented.
RUN CGO_ENABLED=0 go build -o /out/temporal-sql-tool ./cmd/tools/sql && \
    CGO_ENABLED=0 go build -o /out/tdbg ./cmd/tools/tdbg
# The server, with coverage instrumentation and assertion cataloging.
RUN --mount=type=cache,target=/root/.cache/go-build,id=temporal-antithesis \
    CGO_ENABLED=1 go build -toolexec=antithesis-go-toolexec -o /out/temporal-server ./cmd/server
RUN test "$(go tool nm /out/temporal-server | grep -c 'voidstarHandler).init_coverage')" -gt 0

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl jq postgresql-client procps iproute2 netcat-openbsd && \
    rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY --from=build /symbols /symbols
COPY schema /etc/temporal/schema
COPY antithesis/temporal/server/temporal.yaml antithesis/temporal/server/dynamicconfig.yaml /etc/temporal/
COPY --chmod=755 antithesis/temporal/server/entrypoint.sh antithesis/temporal/server/setup.sh /usr/local/bin/
CMD ["/usr/local/bin/entrypoint.sh"]
