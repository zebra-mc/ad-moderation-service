#!/usr/bin/env sh
set -e

docker compose exec -T redpanda rpk topic create moderation.requests -p 3 || true
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1 || true
docker compose exec -T redpanda rpk topic list
