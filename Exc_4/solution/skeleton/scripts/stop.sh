#!/bin/sh
# Stops and removes both containers (database data stays in the volume "orderdb-data").
docker rm -f orderservice orderdb
