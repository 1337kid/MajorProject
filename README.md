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

## Raft tests

`raft/` is its own Go module, so run tests from that directory:

```bash
docker compose exec dev sh -c 'cd raft && go test ./...'
```
