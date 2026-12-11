#!/bin/sh
set -eu
# rpk returns an error when the topic exists. Running this script again is safe.
docker compose exec -T redpanda rpk topic create moderation.requests -p 3 || true
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1 || true
