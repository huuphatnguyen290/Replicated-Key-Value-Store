#!/bin/sh
set -eu
exec "$(dirname "$0")/fault.sh" kill-leader
