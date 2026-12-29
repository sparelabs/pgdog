#!/bin/sh
# Fetches the PgDog commit and the pinned base vm-daemon OCI image into /build.
# Subcommands:
#   source        - clones https://github.com/sparelabs/pgdog.git at PGDOG_COMMIT into /build/pgdog-src
#   api-addresses - records Kubernetes API IPs for isolation.sh into /build/api-addresses
#   base          - pulls forgejo.prove-it.int.sparelabs.ca/prove-it-images/vm-daemon:<BASE_TAG>@<BASE_DIGEST>
#                   as an OCI layout into /build/base-vm-daemon
set -eu
umask 022
die() { echo "FAILED: $*" >&2; exit 1; }

# A value with several lines never matches.
is() { [ "$(printf '%s\n' "$1" | wc -l)" -eq 1 ] && printf '%s\n' "$1" | grep -qxE "$2"; }

case "${1:-}" in
source)
  is "${PGDOG_COMMIT:-}" '[0-9a-f]{40}' || die "'${PGDOG_COMMIT:-}' is not a full commit"
  is "${BASE_TAG:-}" '[0-9A-Za-z._-]+' || die "'${BASE_TAG:-}' is not a valid base tag"
  is "${BASE_DIGEST:-}" 'sha256:[0-9a-f]{64}' || die "'${BASE_DIGEST:-}' is not a valid sha256 digest"

  export HOME=/tmp GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0
  git config --global core.hooksPath /dev/null
  git config --global --add safe.directory '*'

  rm -rf /tmp/pgdog
  git init --quiet --bare /tmp/pgdog
  git -C /tmp/pgdog fetch --quiet --depth 1 https://github.com/sparelabs/pgdog.git "$PGDOG_COMMIT"

  # Clean per-run source and output directories while preserving /build/bk.ext4 across runs and Spot retries.
  rm -rf /build/pgdog-src /build/out /build/base-vm-daemon /build/base-vm-daemon.tmp /build/api-addresses /build/buildkit
  mkdir -p /build/pgdog-src

  # `git archive` writes files without running filters or hooks. A pipe would hide its failure.
  git -C /tmp/pgdog archive --output /tmp/pgdog.tar "$PGDOG_COMMIT"
  tar -x -C /build/pgdog-src -f /tmp/pgdog.tar
  rm -f /tmp/pgdog.tar
  echo "fetched sparelabs/pgdog $PGDOG_COMMIT"
  ;;

api-addresses)
  echo | openssl s_client -connect "$KUBERNETES_SERVICE_HOST:443" 2>/dev/null | openssl x509 -noout -ext subjectAltName \
    | grep -oE 'IP Address:[0-9.]+' | cut -d: -f2 >/tmp/api-addresses
  [ -s /tmp/api-addresses ] || { echo "FAILED: the Kubernetes API's certificate lists no addresses" >&2; exit 2; }
  cat /tmp/api-addresses
  cp /tmp/api-addresses /build/api-addresses
  ;;

base)
  export PATH=/busybox:/ko-app HOME=/tmp
  is "${BASE_TAG:-}" '[0-9A-Za-z._-]+' || die "'${BASE_TAG:-}' is not a valid base tag"
  is "${BASE_DIGEST:-}" 'sha256:[0-9a-f]{64}' || die "'${BASE_DIGEST:-}' is not a valid sha256 digest"
  [ -s /registry/config.json ] || die "the Secret prove-it-images-pull is missing"

  BASE_REF="forgejo.prove-it.int.sparelabs.ca/prove-it-images/vm-daemon:${BASE_TAG}@${BASE_DIGEST}"
  rm -rf /build/base-vm-daemon /build/base-vm-daemon.tmp

  pulled=0
  for try in 1 2 3; do
    rm -rf /build/base-vm-daemon.tmp
    if crane pull --format=oci "$BASE_REF" /build/base-vm-daemon.tmp; then
      pulled=1
      break
    fi
    echo "crane pull try $try failed for $BASE_REF" >&2
    sleep 15
  done
  [ "$pulled" -eq 1 ] || exit 2

  [ -s /build/base-vm-daemon.tmp/index.json ] || die "pulled OCI layout is missing index.json"
  grep -qF "$BASE_DIGEST" /build/base-vm-daemon.tmp/index.json || die "pulled OCI layout does not match $BASE_DIGEST"
  mv /build/base-vm-daemon.tmp /build/base-vm-daemon
  echo "pulled $BASE_REF to /build/base-vm-daemon"
  ;;

*)
  die "usage: fetch.sh source | api-addresses | base"
  ;;
esac
