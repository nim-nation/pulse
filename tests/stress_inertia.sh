#!/bin/sh
# Multi-client gate for Inertia live props. One run is the normal test; a
# loop makes the startup hand-off race visible. Default 30; CI can use 5.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
nimony=${NIMONY:-nimony}
runs=${RUNS:-30}
cd "$root"
"$nimony" c -o:nimcache/tinertia_two tests/tinertia_two.nim
i=0
while [ "$i" -lt "$runs" ]; do
  ./nimcache/tinertia_two >/dev/null || {
    echo "inertia two-client stress: FAIL at run $((i + 1))"
    exit 1
  }
  i=$((i + 1))
done
echo "inertia two-client stress: ok ($runs runs)"