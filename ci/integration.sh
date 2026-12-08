#!/bin/sh
# Integration stage: multi-client Inertia stress (5 runs by default).
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
RUNS=${PULSE_INERTIA_STRESS:-5} "$root/tests/stress_inertia.sh"
