#!/bin/sh
# Release build for the build job: pulse has no examples/, so compile a
# few representative tests (t*.nim naming) in release.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
nimony=${NIMONY:-nimony}
out=${BUILD_OUT:-bin}
mkdir -p "$out"
cd "$root"
for f in tests/tauth.nim tests/tinertia_two.nim tests/tfanout.nim; do
  [ -f "$f" ] || continue
  echo "== $f"
  "$nimony" c -d:release -o:"$out/$(basename "$f" .nim)" "$f"
done
