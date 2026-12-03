#!/bin/sh
set -eu

cd /app

if [ -f go.mod ]; then
  go mod download
fi

if [ "$#" -eq 0 ] || [ "$1" = "sleep" ]; then
  echo "Dev container ready."
  echo "  docker compose exec dev sh -c 'cd raft && go test ./...'"
  echo "  docker compose exec dev go run ./cmd/server"
fi

exec "$@"
