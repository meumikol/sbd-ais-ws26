#!/bin/sh
# Runs the orderservice container; DB connection settings come from debug.env.
set -e
cd "$(dirname "$0")/.."

docker rm -f orderservice >/dev/null 2>&1 || true

docker run -d \
  --name orderservice \
  --network host \
  --env-file debug.env \
  orderservice
