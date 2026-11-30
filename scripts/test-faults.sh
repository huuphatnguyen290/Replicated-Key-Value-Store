#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=quorumkv-faults QKV_TEST_PROJECT=quorumkv-faults QKV_SNAPSHOT_ENTRIES=32
export QKV_CLIENT_PORT_1=51051 QKV_CLIENT_PORT_2=51052 QKV_CLIENT_PORT_3=51053 QKV_CLIENT_PORT_4=51054 QKV_CLIENT_PORT_5=51055
export QKV_METRICS_PORT_1=9201 QKV_METRICS_PORT_2=9202 QKV_METRICS_PORT_3=9203 QKV_METRICS_PORT_4=9204 QKV_METRICS_PORT_5=9205
export QKV_PROXY_PORT=8574 QKV_PROXY_URL=http://127.0.0.1:8574
export QKV_ENDPOINTS=node-1=127.0.0.1:51051,node-2=127.0.0.1:51052,node-3=127.0.0.1:51053,node-4=127.0.0.1:51054,node-5=127.0.0.1:51055
trap 'docker compose down' EXIT
docker compose build node-1
docker compose up -d --no-build --wait
mvn -B -ntp -pl modules/tools -am -Dqkv.faults=true test "$@"
