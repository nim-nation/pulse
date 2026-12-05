#!/bin/sh
# The core must not know a framework or an HTTP server. Compile a probe that
# imports only pulse/ws and pulse/queue and read the compiler's dependency
# graph; a reach into stratus, vessel, jot or httpserver fails the check.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
nimony=${NIMONY:-nimony}
tmp=$(mktemp -d "${TMPDIR:-/tmp}/pulse-dep.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

cat > "$tmp/probe.nim" <<'EOF'
import pulse/ws
import pulse/queue
discard
EOF

cd "$root"
if ! "$nimony" c -p:"$root/src" --depfile:"$tmp/dep.nif" "$tmp/probe.nim" >/dev/null 2>&1; then
  echo "layering: FAIL (probe did not compile)"
  exit 1
fi

if grep -Eq 'stratus|siphon|breeze|vessel|jot|httpserver|pulse/(runtime|stratus|stdhttp)' "$tmp/dep.nif"; then
  echo "layering: FAIL (core depends on a framework/HTTP module)"
  grep -Eo '[^"]*(stratus|siphon|breeze|vessel|jot|httpserver)[^"]*' "$tmp/dep.nif" | sort -u
  exit 1
fi
echo "layering: ok"