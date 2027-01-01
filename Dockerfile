ARG BUILDER_BASE=ghcr.io/pgdogdev/pgdog-base-builder:latest

FROM ${BUILDER_BASE} AS builder
ARG TARGETARCH
ARG FEATURES=""
ARG GIT_HASH=""

COPY . /build
COPY .git /build/.git
WORKDIR /build

RUN set -eu; \
    . "$HOME/.cargo/env"; \
    case "${TARGETARCH:-$(uname -m)}" in \
        amd64|x86_64) \
            RUST_TARGET="x86_64-unknown-linux-musl" \
            ;; \
        arm64|aarch64) \
            RUST_TARGET="aarch64-unknown-linux-musl"; \
            export JEMALLOC_SYS_WITH_LG_PAGE=16 \
            ;; \
        *) \
            echo "Unsupported TARGETARCH: ${TARGETARCH:-$(uname -m)}" >&2; \
            exit 1 \
            ;; \
    esac; \
    if [ -n "${GIT_HASH}" ]; then \
        export GIT_HASH; \
    else \
        unset GIT_HASH; \
    fi; \
    RUSTFLAGS="--cfg tokio_unstable -C target-feature=+crt-static"; \
    if [ -f /build/pgo.profdata ]; then \
        RUSTFLAGS="${RUSTFLAGS} -C profile-use=/build/pgo.profdata"; \
    fi; \
    export RUSTFLAGS; \
    case ",$(printf '%s' "${FEATURES}" | tr ' ' ',')," in \
        *,heap-prof,*) \
            export CARGO_PROFILE_RELEASE_STRIP=false; \
            export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
            ;; \
    esac; \
    if [ -n "${FEATURES}" ]; then \
        cargo build --release --target "${RUST_TARGET}" -p pgdog --bin pgdog --no-default-features --features "${FEATURES}"; \
    else \
        cargo build --release --target "${RUST_TARGET}" -p pgdog --bin pgdog; \
    fi; \
    BIN="/build/target/${RUST_TARGET}/release/pgdog"; \
    # Mandatory static verification gate: fail if PT_INTERP or DT_NEEDED is present.
    if readelf -l "${BIN}" | grep -q 'INTERP'; then \
        echo "ERROR: ${BIN} is dynamically linked (PT_INTERP found)!" >&2; \
        readelf -l "${BIN}" >&2; \
        exit 1; \
    fi; \
    if readelf -d "${BIN}" 2>/dev/null | grep -q '(NEEDED)'; then \
        echo "ERROR: ${BIN} has dynamic library dependencies (DT_NEEDED found)!" >&2; \
        readelf -d "${BIN}" >&2; \
        exit 1; \
    fi; \
    install -Dm755 "${BIN}" /usr/local/bin/pgdog; \
    # Assemble minimal rootfs for FROM scratch runtime stage.
    mkdir -p /rootfs/etc/ssl/certs /rootfs/tmp /rootfs/pgdog; \
    printf 'nobody:x:65534:65534:nobody:/nonexistent:/sbin/nologin\n' > /rootfs/etc/passwd; \
    printf 'nobody:x:65534:65534:\n' > /rootfs/etc/group; \
    chmod 0644 /rootfs/etc/passwd /rootfs/etc/group; \
    cp /etc/ssl/certs/ca-certificates.crt /rootfs/etc/ssl/certs/ca-certificates.crt; \
    chmod 0644 /rootfs/etc/ssl/certs/ca-certificates.crt; \
    chown 65534:65534 /rootfs/tmp /rootfs/pgdog; \
    chmod 1777 /rootfs/tmp; \
    chmod 0755 /rootfs/pgdog

FROM scratch

COPY --from=builder /rootfs /
COPY --from=builder /usr/local/bin/pgdog /usr/local/bin/pgdog

ENV RUST_LOG=info \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    TMPDIR=/tmp \
    _RJEM_MALLOC_CONF="dirty_decay_ms:5000,muzzy_decay_ms:0"

USER 65534:65534
WORKDIR /pgdog
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/pgdog"]
