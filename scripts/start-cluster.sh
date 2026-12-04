#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
docker compose build node-1
docker compose up -d --no-build --wait "$@"
