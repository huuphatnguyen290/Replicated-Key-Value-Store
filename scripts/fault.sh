#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
proxy=${QKV_PROXY_URL:-http://127.0.0.1:8474}
case "$proxy" in http://127.0.0.1:*|http://localhost:*) ;; *) echo 'Use a loopback proxy endpoint' >&2; exit 2;; esac
node() { case "$1" in 1|2|3|4|5) ;; *) echo "Invalid node: $1" >&2; exit 2;; esac; }
post() { curl -fsS --max-time 5 -X POST -H 'Content-Type: application/json' -d "$2" "$proxy$1" >/dev/null; }
partition() {
  group=" $* "
  for source in 1 2 3 4 5; do
    for target in 1 2 3 4 5; do
      [ "$source" != "$target" ] || continue
      case "$group" in *" $source "*) from=1;; *) from=0;; esac
      case "$group" in *" $target "*) to=1;; *) to=0;; esac
      enabled=true
      [ "$from" = "$to" ] || enabled=false
      post "/proxies/n${source}-n${target}" "{\"enabled\":$enabled}"
    done
  done
}
action=${1:-help}
[ "$#" = 0 ] || shift
case "$action" in
  partition) [ "$#" -eq 2 ] && [ "$1" != "$2" ] || exit 2; node "$1"; node "$2"; partition "$@";;
  isolate) [ "$#" -eq 1 ] || exit 2; node "$1"; partition "$1";;
  heal) partition;;
  latency)
    [ "$#" -ge 3 ] && [ "$#" -le 4 ] || exit 2
    node "$1"; node "$2"
    latency=$3; jitter=${4:-0}
    case "$latency:$jitter" in *[!0-9:]*|:*|*:) exit 2;; esac
    post "/proxies/n$1-n$2/toxics" "{\"name\":\"latency\",\"type\":\"latency\",\"stream\":\"upstream\",\"attributes\":{\"latency\":$latency,\"jitter\":$jitter}}";;
  clear-latency)
    [ "$#" -eq 2 ] || exit 2; node "$1"; node "$2"
    curl -fsS --max-time 5 -X DELETE "$proxy/proxies/n$1-n$2/toxics/latency" >/dev/null;;
  restart-all) docker compose restart node-1 node-2 node-3 node-4 node-5;;
  restart-leader|kill-leader)
    leader=$(./scripts/kvctl.sh leader)
    id=${leader#node-}; node "$id"
    if [ "$action" = kill-leader ]; then docker compose kill -s SIGKILL "node-$id"; else docker compose restart "node-$id"; fi;;
  *) echo 'fault.sh partition N N | isolate N | heal | latency FROM TO MS [JITTER] | clear-latency FROM TO'
     echo '         restart-leader | kill-leader | restart-all';;
esac
