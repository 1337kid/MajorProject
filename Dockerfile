FROM golang:1.26-trixie AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    librocksdb-dev \
    libsnappy-dev \
    libzstd-dev \
    liblz4-dev \
    libbz2-dev \
    zlib1g-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

ENV CGO_ENABLED=1 \
    CGO_CFLAGS=-I/usr/include

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -o /bin/kv-server ./cmd/server

FROM debian:trixie-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    librocksdb9.10 \
    libsnappy1v5 \
    libzstd1 \
    liblz4-1 \
    libbz2-1.0 \
    zlib1g \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /bin/kv-server /app/kv-server

CMD ["/app/kv-server"]
