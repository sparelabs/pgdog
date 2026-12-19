#!/bin/bash
set -e
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )

pushd ${SCRIPT_DIR}

if [[ -d /opt/pgdog-ci/npm/pg_tests-node_modules && ! -e node_modules ]]; then
    cp -a /opt/pgdog-ci/npm/pg_tests-node_modules node_modules
fi
if [[ "${PGDOG_OFFLINE:-0}" != "1" ]]; then
    npm install
    DATABASE_URL="postgresql://pgdog:pgdog@127.0.0.1:6432/pgdog" npx prisma generate
fi

timeout 60 npm test

popd
