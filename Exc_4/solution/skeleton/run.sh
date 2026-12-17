#!/bin/sh
# Builds and starts everything: database + orderservice.
set -e
cd "$(dirname "$0")"

# docker build
./scripts/build-orderservice.sh

# docker run db
./scripts/start-db.sh

# wait until postgres accepts connections
echo "Waiting for database..."
until docker exec orderdb pg_isready -q; do sleep 1; done

# docker run orderservice
./scripts/run-orderservice.sh

echo "Orderservice running on http://localhost:3000  (OpenAPI: http://localhost:3000/openapi/index.html)"
echo "Logs: docker logs -f orderservice"
