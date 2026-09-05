FROM golang:1.26-trixie AS builder

WORKDIR /app

# Install RocksDB
RUN apt-get update && apt-get install -y \
    librocksdb-dev \
    libsnappy-dev \
    libzstd-dev \
    liblz4-dev \
    libbz2-dev \
    zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

COPY go.mod go.sum ./

RUN go mod download

COPY . .

# Build server
RUN CGO_ENABLED=1 go build -o /bin/kv-server ./cmd/server

# Runtime image
FROM debian:trixie-slim

WORKDIR /app

RUN apt-get update && apt-get install -y \
    librocksdb9.10 \
    libsnappy1v5 \
    libzstd1 \
    liblz4-1 \
    libbz2-1.0 \
    zlib1g \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /bin/kv-server /app/kv-server

CMD ["/app/kv-server"]