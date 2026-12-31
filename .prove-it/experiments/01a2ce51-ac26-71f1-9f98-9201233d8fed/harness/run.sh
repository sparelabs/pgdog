#!/bin/sh
set -u
HERE="$(dirname "$0")"
exec python3 "$HERE/run.py"
