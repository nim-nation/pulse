#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
"$root/ci/check_layering.sh"
# Tests live in run-tests.sh, a separate CI job (test stage).
# Stress: ci/integration.sh (integration job).