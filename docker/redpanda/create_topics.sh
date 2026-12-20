#!/bin/sh
set -eu
create() {
  docker compose exec -T redpanda rpk topic describe "$1" >/dev/null 2>&1 ||
    docker compose exec -T redpanda rpk topic create "$1" -p "$2"
}
create moderation.requests 3
create moderation.requests.dlq 1
