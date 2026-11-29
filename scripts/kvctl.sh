#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
jar="$root/modules/tools/target/tools-0.1.0-SNAPSHOT-all.jar"
[ -f "$jar" ] || { echo "Build the tools with mvn package first" >&2; exit 1; }
exec java -jar "$jar" "$@"
