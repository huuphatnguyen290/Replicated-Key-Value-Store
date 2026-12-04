#!/bin/sh
set -eu
exec "$(dirname "$0")/fault.sh" partition "${1:-4}" "${2:-5}"
