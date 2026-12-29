# Distributed KV Database

The project is a single-shard Raft-backed key-value database. It exposes
`PUT /kv/{key}`, `GET /kv/{key}`, `DELETE /kv/{key}`, and `GET /status` over
HTTP/JSON; Raft messages use the internal TCP transport. SERs use RocksDB and
LORs persist the Raft log without applying key-value operations. Requests must
go to the current SER leader. Shard routing and a replicated Shard Map are not
implemented.

## Dev

Development uses the Docker container, which provides Go, CGO, and RocksDB.
From the repository root, start it once:

```bash
docker compose up -d --build
```

Open a shell in the container:

```bash
docker compose exec dev sh
```

Build the development executables in the mounted workspace:

```bash
mkdir -p bin
go build -o bin/server ./cmd/server
go build -o bin/client ./cmd/client
```

Run three SER nodes in separate container shells:

```bash
./bin/server --id 1 --role ser --raft-addr 127.0.0.1:9001 --http-addr 127.0.0.1:8081 --data-dir /data/node1 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003
./bin/server --id 2 --role ser --raft-addr 127.0.0.1:9002 --http-addr 127.0.0.1:8082 --data-dir /data/node2 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003
./bin/server --id 3 --role ser --raft-addr 127.0.0.1:9003 --http-addr 127.0.0.1:8083 --data-dir /data/node3 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003
```

For a mixed-role group, pass the same `--peer-roles 1=ser,2=ser,3=lor`
configuration to every node, and set each process's own `--role` accordingly.
Unspecified peers default to SER. Use separate data directories for each node.

Check status to find the elected leader, then use that node's HTTP port with
the client. Raft does not guarantee that node 1 is elected:

```bash
./bin/client --server http://127.0.0.1:8081 status
./bin/client --server http://127.0.0.1:8081 put greeting hello
./bin/client --server http://127.0.0.1:8081 get greeting
./bin/client --server http://127.0.0.1:8081 delete greeting
```

Replace port `8081` with the HTTP port for the reported leader. The client
reports the known leader when sent to a follower or LOR; it does not retry or
route requests automatically.

Run the five-node TCP lifecycle demo (three SERs and two LORs):

```bash
go run ./internal/cluster_demo
```

The demo uses temporary file-backed WALs and an in-memory SER applier, not
RocksDB. Run the tests from the development container:

```bash
go test ./...
cd raft && go test ./...
```

## Build

To create executables on the host without Docker, install Go 1.26, a C
toolchain, and the RocksDB development headers and library required by
`grocksdb`. The server is CGO-linked to RocksDB. The resulting binaries target
the host OS and architecture; the server also needs a compatible RocksDB shared
library at runtime.

From the repository root:

```bash
mkdir -p bin
CGO_ENABLED=1 go build -o bin/server ./cmd/server
CGO_ENABLED=1 go build -o bin/client ./cmd/client
```

Run the resulting host-native executables directly:

```bash
./bin/server --id 1 --role ser --raft-addr 127.0.0.1:9001 --http-addr 127.0.0.1:8081 --data-dir ./data/node1 --peers 1=127.0.0.1:9001
./bin/client --server http://127.0.0.1:8081 status
```

The single-node command is useful for a local smoke test; a multi-node group
requires every member's address in `--peers`, with consistent membership and
`--peer-roles` settings on every process. Docker remains the supported,
reproducible build environment when host RocksDB dependencies are unavailable.
