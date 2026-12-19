#!/usr/bin/env bash
set -euo pipefail

# k3s containerd pods do not create /.dockerenv; honor PGDOG_NESTED_DOCKER=1
# or detect when no external daemon is reachable.
is_nested=false
if [[ "${PGDOG_NESTED_DOCKER:-0}" == "1" || -f /.dockerenv ]]; then
    is_nested=true
elif ! docker info >/dev/null 2>&1; then
    is_nested=true
fi

if [[ "${is_nested}" != "true" ]]; then
    docker info >/dev/null
    exit 0
fi

SOCKET=/var/run/docker-nested.sock
args=(
    --host "unix://${SOCKET}"
    --pidfile /var/run/docker-nested.pid
    --exec-opt native.cgroupdriver=cgroupfs
)

if [[ -n "${PGDOG_DOCKER_CGROUP_PARENT:-}" ]]; then
    args+=(--cgroup-parent "${PGDOG_DOCKER_CGROUP_PARENT}")
else
    self_cgroup="$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup 2>/dev/null || true)"
    if [[ -n "${self_cgroup}" && "${self_cgroup}" != "/" ]]; then
        args+=(--cgroup-parent "${self_cgroup}")
    fi
fi

while read -r mirror; do
    [[ -n "$mirror" ]] && args+=(--registry-mirror "$mirror")
done < <(docker info --format '{{range .RegistryConfig.Mirrors}}{{println .}}{{end}}' 2>/dev/null || true)

if [[ -n "${PGDOG_REGISTRY_MIRROR:-}" ]]; then
    args+=(--registry-mirror "${PGDOG_REGISTRY_MIRROR}")
fi

if [[ "$(id -u)" -eq 0 ]]; then
    mkdir -p /etc/docker
    cat >/etc/docker/daemon.json <<'JSON'
{
}
JSON
    nohup dockerd "${args[@]}" > /var/log/dockerd.log 2>&1 &
else
    sudo mkdir -p /etc/docker
    sudo tee /etc/docker/daemon.json >/dev/null <<'JSON'
{
}
JSON
    sudo sh -c "nohup dockerd ${args[*]} > /var/log/dockerd.log 2>&1 &"
fi

for _ in $(seq 1 60); do
    if docker --host "unix://${SOCKET}" info >/dev/null 2>&1; then
        docker context rm -f nested >/dev/null 2>&1 || true
        docker context create nested --docker "host=unix://${SOCKET}" >/dev/null
        docker context use nested >/dev/null
        exit 0
    fi
    sleep 0.5
done

echo "dockerd did not become ready" >&2
cat /var/log/dockerd.log >&2 || sudo cat /var/log/dockerd.log >&2 || true
exit 1
