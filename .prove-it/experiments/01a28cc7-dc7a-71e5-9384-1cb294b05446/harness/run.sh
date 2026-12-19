#!/bin/sh
set -eu
if [ -n "${PROVE_IT_MODEL_ROOT:-}" ] && [ -d "${PROVE_IT_MODEL_ROOT}/pgdog-replication-maintenance-model" ]; then
  cd "${PROVE_IT_MODEL_ROOT}/pgdog-replication-maintenance-model"
elif [ -d '.prove-it/models/pgdog-replication-maintenance-model' ]; then
  cd '.prove-it/models/pgdog-replication-maintenance-model'
fi
if command -v 'python3' >/dev/null 2>&1 && [ -e 'runtime/eval.py' ]; then
  exec 'python3' 'runtime/eval.py'
elif [ -f runtime/eval.py ]; then
  exec python3 runtime/eval.py
else
  exec 'python3' 'runtime/eval.py'
fi
