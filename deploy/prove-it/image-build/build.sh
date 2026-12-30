#!/bin/sh
# Builds pgdog-guest-rootfs as an OCI layout in /build/out/pgdog-guest-rootfs and verifies it offline with Dockerfile.checks.
# It runs inside a disposable GKE microVM with no credentials.
set -eu
echo "INFO: nproc=$(nproc)"
awk -F': ' '/^model name/ { print "INFO: cpu=" $2; exit }' /proc/cpuinfo 2>/dev/null || true

OUT=/build/out
mkdir -p /build/buildkit
rm -rf "$OUT"
mkdir "$OUT"

if [ -f /build/pgdog-src/deploy/prove-it/image-build/Dockerfile.pgdog-guest-rootfs ]; then
  DOCKER=/build/pgdog-src/deploy/prove-it/image-build
  TOOLS="$DOCKER/pgdog-guest"
else
  mkdir -p /tmp/docker/pgdog-guest
  cp -L /scripts/Dockerfile.pgdog-guest-rootfs /scripts/Dockerfile.pgdog-guest-rootfs.dockerignore /tmp/docker/
  cp -L /scripts/tools.sh /tmp/docker/pgdog-guest/tools.sh
  DOCKER=/tmp/docker
  TOOLS=/tmp/docker/pgdog-guest
fi

buildkitd=
cleanup() {
  code=$?
  [ "$code" = 0 ] || tail -20 /tmp/buildkitd.log 2>/dev/null || true
  if [ -n "$buildkitd" ]; then
    kill "$buildkitd" 2>/dev/null || true
    wait "$buildkitd" 2>/dev/null || true
  fi
  sync
  if mountpoint -q /build/bk 2>/dev/null; then
    umount /build/bk 2>/dev/null || true
  fi
  exit "$code"
}
trap cleanup EXIT

# The highest memory use that the kernel could not have freed, taken once a second. The page cache is not in it.
echo 0 >/tmp/peak
(
  peak=0
  while sleep 1; do
    now=$(awk '$1 ~ /^(anon|shmem|slab_unreclaimable|kernel_stack|pagetables)$/ { sum += $2 } END { printf "%d", sum / 1048576 }' /sys/fs/cgroup/memory.stat) || continue
    [ "$now" -le "$peak" ] || { peak=$now; echo "$peak" >/tmp/peak.new; mv /tmp/peak.new /tmp/peak; }
  done
) &

# Inside a GKE microVM guest kernel, /sys/fs/cgroup is mounted read-only by default.
# Remount it rw (or mount a private cgroup2) so BuildKit's runc can create sub-cgroups.
if ! mount -o remount,rw /sys/fs/cgroup 2>/tmp/cgroup-mount.err; then
  mount -t cgroup2 -o rw,nosuid,nodev,noexec none /sys/fs/cgroup 2>>/tmp/cgroup-mount.err || cat /tmp/cgroup-mount.err >&2
fi

# GKE microVM mounts /build via virtiofs, where BuildKit fails xattr checksums on COPY --from.
# Loop-mount a sparse ext4 image at /build/bk for real ext4 + overlayfs + xattr support.
if [ "$(df -T /build | awk 'END { print $2 }')" = "virtiofs" ]; then
  if ! command -v mkfs.ext4 >/dev/null 2>&1 || ! command -v resize2fs >/dev/null 2>&1; then
    if command -v apk >/dev/null 2>&1; then
      apk add --no-cache e2fsprogs e2fsprogs-extra
    else
      sed -i 's|http://|https://|g' /etc/apt/sources.list /etc/apt/sources.list.d/* 2>/dev/null || true
      apt-get update && apt-get install -y --no-install-recommends e2fsprogs
    fi
  fi
  [ -e /dev/loop-control ] || mknod -m 0660 /dev/loop-control c 10 237 2>/dev/null || true
  [ -e /dev/loop0 ] || mknod -m 0660 /dev/loop0 b 7 0 2>/dev/null || true
  # Reuse bk.ext4 across workflow runs and Spot retries so BuildKit keeps its layer, apt, and Cargo caches.
  # Use 48G of the 60Gi PVC (leaving ~12G for /build/base-vm-daemon, /build/out, and /build/pgdog-src).
  BK_SIZE_BYTES=$((48 * 1024 * 1024 * 1024))
  if [ ! -f /build/bk.ext4 ]; then
    truncate -s 48G /build/bk.ext4
    mkfs.ext4 -q -F /build/bk.ext4
  else
    e2fsck -f -p /build/bk.ext4 >/tmp/bk-fsck.log 2>&1 || true
    cur_size=$(stat -c %s /build/bk.ext4 2>/dev/null || echo 0)
    if [ "$cur_size" -lt "$BK_SIZE_BYTES" ]; then
      echo "growing /build/bk.ext4 from $cur_size bytes to 48G"
      truncate -s 48G /build/bk.ext4
      resize2fs /build/bk.ext4 >/tmp/bk-resize.log 2>&1 || true
    fi
  fi
  mkdir -p /build/bk
  if ! mount -o loop,noatime /build/bk.ext4 /build/bk; then
    echo "WARNING: failed to mount existing /build/bk.ext4; recreating fresh ext4 cache" >&2
    rm -f /build/bk.ext4
    truncate -s 48G /build/bk.ext4
    mkfs.ext4 -q -F /build/bk.ext4
    mount -o loop,noatime /build/bk.ext4 /build/bk
  fi
  bk_dev=$(df -P -k /build/bk | awk 'END { print $1 }')
  bk_size_kb=$(df -P -k /build/bk | awk 'END { print $2 }')
  if [ "${bk_size_kb:-0}" -lt $((45 * 1024 * 1024)) ]; then
    echo "INFO: /build/bk filesystem is ${bk_size_kb} KiB (< 45 GiB) on $bk_dev; resizing online"
    resize2fs "$bk_dev" >/tmp/bk-resize.log 2>&1 || cat /tmp/bk-resize.log >&2
    df -h /build/bk 2>/dev/null || true
  fi
  mkdir -p /build/bk/buildkit
  BK_ROOT=/build/bk/buildkit
  echo "mounted ext4 loopback at /build/bk (reusing cache if present)"
else
  BK_ROOT=/build/buildkit
fi

start_buildkitd() {
  "$@" buildkitd --root "$BK_ROOT" --oci-worker-gc=true --oci-worker-gc-keepstorage=38000 >>/tmp/buildkitd.log 2>&1 &
  buildkitd=$!
  for _ in $(seq 60); do buildctl debug workers >/dev/null 2>&1 && return; sleep 1; done
  echo "BuildKit did not start"; exit 1
}
build() {
  name=$1; shift
  start=$(date +%s)
  # Failed builds exit with 1, which is not retried.
  buildctl build --progress plain --frontend dockerfile.v0 --opt platform=linux/amd64 "$@" || { echo "FAILED: $name"; exit 1; }
  echo "=== $(($(date +%s) - start)) s: $name, $(df -h /build | awk 'END { print $3 }') on disk, peak memory $(cat /tmp/peak) MiB, with page cache $(($(cat /sys/fs/cgroup/memory.peak) / 1048576)) MiB"
}
image() {
  name=$1; shift
  build "$name" --opt "label:org.opencontainers.image.revision=$PGDOG_COMMIT" \
    --opt label:org.opencontainers.image.source=https://github.com/sparelabs/pgdog \
    --output "type=oci,tar=false,dest=$OUT/$name" --metadata-file "/tmp/$name.json" "$@"
  sed -n 's/.*"containerimage.digest": *"\(sha256:[0-9a-f]*\)".*/\1/p' "/tmp/$name.json" >"$OUT/$name.digest"
  grep -qxE 'sha256:[0-9a-f]{64}' "$OUT/$name.digest" || { echo "FAILED: no digest for $name"; exit 1; }
}

start_buildkitd env
image pgdog-guest-rootfs \
  --local context=/build/pgdog-src \
  --local "dockerfile=$DOCKER" \
  --opt filename=Dockerfile.pgdog-guest-rootfs \
  --local "tools=$TOOLS" \
  --opt context:tools=local:tools \
  --opt "label:com.sparelabs.pgdog.revision=$PGDOG_COMMIT" \
  --opt "label:com.sparelabs.prove-it.base-tag=$BASE_TAG" \
  --opt "label:com.sparelabs.prove-it.base-digest=$BASE_DIGEST" \
  --opt build-arg:BASE_IMAGE=vm-daemon-image \
  --oci-layout "vm-daemon=/build/base-vm-daemon" \
  --opt "context:vm-daemon-image=oci-layout://vm-daemon@$BASE_DIGEST"

# The checks run code from the checkout, so BuildKit gets a network namespace without any interface for them.
kill "$buildkitd"
wait "$buildkitd" || true
buildkitd=
# Drop reclaimable page cache before checks so the microVM guest stays well below its 28Gi ceiling.
sync
echo 3 >/proc/sys/vm/drop_caches 2>/dev/null || true
start_buildkitd unshare --net
bk_use_pct=$(df -P "$BK_ROOT" | awk 'END { sub(/%/, "", $5); print $5 }')
if [ "${bk_use_pct:-0}" -gt 75 ]; then
  echo "INFO: $BK_ROOT usage is ${bk_use_pct}% (> 75%); pruning regular/source.local cache"
  buildctl prune --filter type=regular --filter type=source.local --keep-storage=30000 >/dev/null 2>&1 || true
else
  echo "INFO: $BK_ROOT usage is ${bk_use_pct}% (<= 75%); skipping buildctl prune"
fi
df -h /build "$BK_ROOT" 2>/dev/null || true

mkdir -p /tmp/checks
cp -L /scripts/Dockerfile.checks /scripts/Dockerfile.checks.dockerignore /tmp/checks/
build check-pgdog-guest-rootfs \
  --local context=/build/pgdog-src \
  --local dockerfile=/tmp/checks \
  --opt filename=Dockerfile.checks \
  --opt target=pgdog-guest-rootfs \
  --oci-layout "vm-daemon=/build/base-vm-daemon" \
  --opt "context:vm-daemon-image=oci-layout://vm-daemon@$BASE_DIGEST" \
  --oci-layout "pgdog-guest-rootfs=$OUT/pgdog-guest-rootfs" \
  --opt "context:pgdog-guest-rootfs-image=oci-layout://pgdog-guest-rootfs@$(cat "$OUT/pgdog-guest-rootfs.digest")"
