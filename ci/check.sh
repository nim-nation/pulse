#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
"$root/ci/check_layering.sh"
"$root/run-tests.sh"
RUNS=${PULSE_INERTIA_STRESS:-5} "$root/tests/stress_inertia.sh"