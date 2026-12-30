#!/usr/bin/env bash
# Puts what PgDog needs into the VMs' root filesystem, on top of prove-it's own guest (Debian bookworm, Rust 1.100.1).
# Dockerfile.pgdog-guest-rootfs and the measurement Job both use it, so that they measure and ship the same things.
#
# Usage: tools.sh packages | postgres <folder> | programs <folder> | vendor <checkout> <folder> | stamp <vendor folder>
#        tools.sh check <checkout> <vendor folder>
set -euo pipefail

POSTGRES=18.7
POSTGRES_SHA256=441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd
CMAKE=3.31.6 # the version that PgDog's own CI pins
CMAKE_SHA256=5a1133ff103c71eb5120e2cc3de922733e7d8a26a98ae716397e8676adb367bf
NEXTEST=0.9.78
NEXTEST_SHA256=8645c43d0116fc1608c9d149377b0fcffcf01ec12cba3da34567ab74e02049c9
PREFIX=/usr/lib/postgresql/18

fetch() { # <url> <sha256> <file>
  curl -fsSL --retry 5 --proto =https --proto-redir =https -o "$3" "$1"
  echo "$2  $3" | sha256sum --check --quiet
}

case $1 in
packages)
  # What PgDog's base-builder image has. One of its crates configures PostgreSQL, which needs the ICU and readline headers.
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  apt-get install -y -qq --no-install-recommends \
    bison clang flex g++ libclang-dev libicu-dev libreadline-dev libssl-dev make mold perl pkg-config zlib1g-dev >/dev/null
  # PgDog's build names mold as linker. prove-it adds a second choice if lld is there.
  if dpkg -s lld >/dev/null 2>&1; then
    apt-get purge -y -qq lld >/dev/null
  fi
  if [ "${KEEP_APT_LISTS:-0}" != 1 ]; then
    rm -rf /var/lib/apt/lists/*
  fi
  ;;
postgres)
  work=$(mktemp -d)
  fetch "https://ftp.postgresql.org/pub/source/v$POSTGRES/postgresql-$POSTGRES.tar.bz2" $POSTGRES_SHA256 "$work/source"
  mkdir "$work/src"
  tar -xjf "$work/source" --no-same-owner --strip-components=1 -C "$work/src"
  cd "$work/src"
  ./configure --prefix=$PREFIX --with-ssl=openssl >"$work/log" 2>&1 || { tail "$work/log"; exit 1; }
  for target in install "-C contrib install"; do
    # shellcheck disable=SC2086
    make -s -j"${JOBS:-$(nproc)}" $target DESTDIR="$2" >"$work/log" 2>&1 || { tail -40 "$work/log"; exit 1; }
  done
  rm -rf "$work"
  ;;
programs)
  work=$(mktemp -d)
  mkdir -p "$2/opt/cmake" "$2/usr/local/bin"
  fetch "https://github.com/Kitware/CMake/releases/download/v$CMAKE/cmake-$CMAKE-linux-x86_64.tar.gz" $CMAKE_SHA256 "$work/cmake"
  tar -xzf "$work/cmake" --no-same-owner --strip-components=1 -C "$2/opt/cmake"
  ln -s /opt/cmake/bin/cmake "$2/usr/local/bin/cmake"
  fetch "https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-$NEXTEST/cargo-nextest-$NEXTEST-x86_64-unknown-linux-gnu.tar.gz" \
    $NEXTEST_SHA256 "$work/nextest"
  tar -xzf "$work/nextest" --no-same-owner -C "$2/usr/local/bin" cargo-nextest
  chmod 0755 "$2/usr/local/bin/cargo-nextest"
  rm -rf "$work"
  ;;
vendor)
  # Cargo.lock has the checksum of every crate and the commit of every git dependency.
  cd "$2"
  # Some pinned git dependencies (pgdogdev/regress) contain dangling license symlinks that make
  # `cargo vendor` fail with ENOENT on newer Rust toolchains. Fetch first and replace broken symlinks.
  cargo_home=${CARGO_HOME:-$HOME/.cargo}
  cargo fetch --locked
  if [ -d "$cargo_home/git/checkouts" ]; then
    find "$cargo_home/git/checkouts" -type l ! -exec test -e {} \; \
      -exec sh -c 'for p do rm -f "$p" && : >"$p"; done' _ {} +
  fi
  cargo vendor --locked "$3" >/tmp/vendor.toml
  grep -qxF "directory = \"$3\"" /tmp/vendor.toml
  # The VM's init puts the folder's own name in the place of __VENDOR_DIR__.
  sed "s|^directory = .*|directory = \"__VENDOR_DIR__\"|" /tmp/vendor.toml >"$3/cargo-vendor-config.toml"
  chmod -R a+rX,go-w "$3"
  # Normalize all vendored file and directory mtimes to Cargo's deterministic crates.io tarball epoch
  # (2006-07-24 01:21:28 UTC) so directory rerun-if-changed paths (such as aws-lc-sys/aws-lc/) and
  # git-vendored crates never appear newer than a reused warm build cache's invoked.timestamp.
  find "$3" -exec touch -h -d '@1153704088' {} +
  ;;
stamp)
  # Part of the build cache's key, so that other tools or crates don't reuse an old cache. One line.
  tools=$(
    {
      dpkg-query -W
      echo "$POSTGRES_SHA256 $CMAKE_SHA256 $NEXTEST_SHA256"
      cd "$2"
      find . -name .cargo-checksum.json -print0 | LC_ALL=C sort -z | xargs -0 sha256sum
      sha256sum cargo-vendor-config.toml
    } | sha256sum | cut -c1-64
  )
  echo "$(rustc --version) pgdog-guest $tools"
  ;;
check)
  # As the user that runs experiments. Everything here must work without a network.
  [ "$(id -u)" != 0 ]
  home=$(mktemp -d)
  export CARGO_HOME=$home/cargo CARGO_NET_OFFLINE=true
  mkdir "$CARGO_HOME"
  sed "s|__VENDOR_DIR__|$3|" "$3/cargo-vendor-config.toml" >"$CARGO_HOME/config.toml"
  (cd "$2" && cargo metadata --offline --locked --format-version=1 >"$home/metadata")
  [ -x /usr/bin/clang ] && [ -x /usr/bin/mold ] && [ ! -e /usr/bin/ld.lld ]
  cmake --version | grep -qF "$CMAKE"
  cargo-nextest nextest --version | grep -qF "$NEXTEST"
  if [ -n "$(find "$3" -mindepth 1 -newermt '2007-01-01' -print -quit)" ]; then
    echo "ERROR: vendored path in $3 has non-normalized mtime:" >&2
    find "$3" -mindepth 1 -newermt '2007-01-01' -ls | head -n 20 >&2
    exit 1
  fi
  $PREFIX/bin/initdb -D "$home/data" -U app -A trust -N --locale=C -E UTF8 >/dev/null
  $PREFIX/bin/pg_ctl -D "$home/data" -w -l "$home/log" -o "-k $home -c listen_addresses= -c dynamic_shared_memory_type=mmap" start >/dev/null
  $PREFIX/bin/psql -X -h "$home" -U app -Atc 'SHOW server_version' postgres | grep -qx "$POSTGRES"
  $PREFIX/bin/pg_ctl -D "$home/data" -w stop >/dev/null
  rm -rf "$home"
  ;;
*) echo "unknown: $1" >&2; exit 2 ;;
esac
