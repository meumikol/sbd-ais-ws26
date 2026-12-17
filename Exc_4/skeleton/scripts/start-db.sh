#!/bin/sh
# Starts the PostgreSQL database as a docker container.
# Data is stored in the named volume "orderdb-data" so it survives container restarts/removal.
set -e
cd "$(dirname "$0")/.."

docker volume create orderdb-data >/dev/null

# remove an old container with the same name (data stays in the volume)
docker rm -f orderdb >/dev/null 2>&1 || true

docker run -d \
  --name orderdb \
  --network host \
  --env-file debug.env \
  -v orderdb-data:/var/lib/postgresql/18/docker \
  postgres:18
