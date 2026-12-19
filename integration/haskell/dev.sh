#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )

pushd "${SCRIPT_DIR}"

has_required_version() {
    cabal list persistent-postgresql --simple-output |
        grep -Fqx 'persistent-postgresql 2.14.3.0'
}

if [[ "${PGDOG_OFFLINE:-0}" != "1" ]]; then
    for attempt in 1 2 3; do
        if has_required_version; then
            break
        fi

        echo "Hackage index is stale; refreshing (attempt ${attempt}/3)" >&2
        cabal update || true
        sleep $((attempt * 5))
    done
fi

if ! has_required_version; then
    echo "Hackage index does not contain persistent-postgresql 2.14.3.0" >&2
    exit 1
fi

if [[ "${PGDOG_OFFLINE:-0}" == "1" ]]; then
    cabal test --offline --test-show-details=direct
else
    cabal test --test-show-details=direct
fi
popd
