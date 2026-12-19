#!/bin/bash
set -e
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )

pushd ${SCRIPT_DIR}

if [[ -d /opt/pgdog-ci/npm/dry_run-node_modules && ! -e node_modules ]]; then
    ln -s /opt/pgdog-ci/npm/dry_run-node_modules node_modules
fi
if [[ "${PGDOG_OFFLINE:-0}" != "1" ]]; then
    npm install
fi
timeout 60 npm test

popd
