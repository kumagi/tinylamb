#!/usr/bin/env bash
set -euo pipefail

BUILD_DIR="${BUILD_DIR:-build}"
JOBS="${JOBS:-56}"

if [[ ! -f "${BUILD_DIR}/CMakeCache.txt" ]]; then
    echo "Info: ${BUILD_DIR}/CMakeCache.txt not found. Configuring ${BUILD_DIR} with Ninja..." >&2
    cmake -S . -B "${BUILD_DIR}" -G Ninja
fi

if ! grep -q '^CCACHE_PROGRAM:FILEPATH=.*ccache' "${BUILD_DIR}/CMakeCache.txt"; then
    echo "Warning: ${BUILD_DIR} was configured without ccache. Reconfiguring ${BUILD_DIR} to pick up ccache..." >&2
    cmake -S . -B "${BUILD_DIR}" -G Ninja
fi

export CCACHE_PREFIX="${CCACHE_PREFIX:-icecc}"
export ICECC_SCHEDULER_HOST="${ICECC_SCHEDULER_HOST:-100.74.234.44}"

exec cmake --build "${BUILD_DIR}" -j "${JOBS}" "$@"
