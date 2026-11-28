#!/bin/sh
set -eu
base=http://toxiproxy:8474
curl -fsS --retry 30 --retry-connrefused --retry-delay 1 "$base/version" >/dev/null
for source in 1 2 3 4 5; do
  for target in 1 2 3 4 5; do
    [ "$source" != "$target" ] || continue
    name="n${source}-n${target}"
    port=$((11000 + 10 * source + target))
    route=$(printf '{"name":"%s","listen":"0.0.0.0:%s","upstream":"node-%s:7001","enabled":true}' "$name" "$port" "$target")
    if ! curl -fsS "$base/proxies/$name" >/dev/null 2>&1; then
      curl -fsS -X POST -H 'Content-Type: application/json' -d "$route" "$base/proxies" >/dev/null
    fi
  done
done
