# Distributed KV Database

Development runs in Docker so Go, CGO, and Debian's RocksDB are already installed. The repo is mounted into the container, and the local `raft/` tree is the Raft library (`replace go.etcd.io/raft/v3 => ./raft` in `go.mod`).

## Setup

From the repository root:

```bash
docker compose up -d --build
```

The container stays running. Rebuild after changes to `Dockerfile.dev`. Source edits do not need a rebuild.

## Server

The server links RocksDB and Raft, prints a startup line, and then waits. It does not listen for clients yet. `raft: stopped` is the text of Raft's `ErrStopped` value, printed to show the library linked.

```bash
docker compose exec dev go run ./cmd/server
```

Stop it with Ctrl-C.

## Client

In a second terminal:

```bash
docker compose exec dev go run ./cmd/client
```

The client prints two lines and exits.

## Five-node ALO-Consensus lifecycle demo

Run a five-node TCP cluster with three SERs and two LORs:

```bash
docker compose exec dev go run ./internal/cluster_demo
```

The demo prints election, quorum, replication, SER application, LOR log progress,
and ReadIndex flow. It uses TCP between localhost nodes and temporary file-backed
WALs. SER state-machine application is demonstrated with an in-memory applier,
not RocksDB; the WAL files are removed when the demo exits.

## Raft tests

`raft/` is its own Go module, so run tests from that directory:

```bash
docker compose exec dev sh -c 'cd raft && go test ./...'
```
