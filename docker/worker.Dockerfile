# syntax=docker/dockerfile:1
# Cross-compile on the builder's native arch. Emulating rustc with qemu
# segfaults on this host, so the worker is produced with cargo-zigbuild.
FROM --platform=$BUILDPLATFORM rust:1-bookworm AS build
ARG TARGETARCH
ARG BUILDARCH
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler ca-certificates curl xz-utils \
 && rm -rf /var/lib/apt/lists/* \
 && case "$BUILDARCH" in \
      amd64) zig_arch=x86_64 ;; \
      arm64) zig_arch=aarch64 ;; \
      *) echo "unsupported BUILDARCH=$BUILDARCH" >&2; exit 1 ;; \
    esac \
 && curl -fsSL "https://ziglang.org/download/0.14.1/zig-${zig_arch}-linux-0.14.1.tar.xz" \
    | tar -xJ -C /opt \
 && ln -s "/opt/zig-${zig_arch}-linux-0.14.1/zig" /usr/local/bin/zig \
 && cargo install cargo-zigbuild --locked
WORKDIR /src
COPY api/lease/v1 /src/api/lease/v1
COPY worker /src/worker
WORKDIR /src/worker
RUN set -eux; \
    case "$TARGETARCH" in \
      amd64) rust_target=x86_64-unknown-linux-musl ;; \
      arm64) rust_target=aarch64-unknown-linux-musl ;; \
      *) echo "unsupported TARGETARCH=$TARGETARCH" >&2; exit 1 ;; \
    esac; \
    rustup target add "$rust_target"; \
    cargo zigbuild --release --target "$rust_target"; \
    cp "target/${rust_target}/release/worker" /worker

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /worker /worker
USER 65532:65532
ENTRYPOINT ["/worker"]
