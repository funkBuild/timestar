# ──────────────────────────────────────────────────────────────────────────────
#  TimeStar multi-stage Docker build
# ──────────────────────────────────────────────────────────────────────────────
#  Build:  docker build -t timestar .
#  Run:    docker run --rm -p 8086:8086 timestar
#
#  Stages:
#    deps    — build tools and system libraries (cached aggressively in CI)
#    builder — compiles the TimeStar server binary
#    runtime — minimal production image
# ──────────────────────────────────────────────────────────────────────────────

# ---------------------------------------------------------------------------
#  Stage 1 — deps: build tools and system libraries
#  CI caches this layer via buildx GHA cache; rebuilds only when packages change.
# ---------------------------------------------------------------------------
FROM ubuntu:26.04 AS deps

ENV DEBIAN_FRONTEND=noninteractive

# Seastar + TimeStar build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    build-essential \
    g++-15 gcc-15 \
    cmake \
    ninja-build \
    git \
    pkg-config \
    python3 python3-pyelftools python3-yaml \
    ragel \
    meson \
    stow \
    libtool \
    ccache \
    # Seastar deps
    libboost-all-dev \
    libc-ares-dev \
    libcrypto++-dev \
    libfmt-dev \
    libgnutls28-dev \
    libhwloc-dev \
    liblz4-dev \
    libnuma-dev \
    libpciaccess-dev \
    libprotobuf-dev \
    protobuf-compiler \
    libsctp-dev \
    liburing-dev \
    libxml2-dev \
    libyaml-cpp-dev \
    systemtap-sdt-dev \
    valgrind \
    xfslibs-dev \
    # TimeStar deps
    libxxhash-dev \
    python3-pip \
    && rm -rf /var/lib/apt/lists/*

# Linting: clang-format pinned via pip so CI and local dev run the SAME
# version regardless of distro (the distro package lags or leads the pinned
# release). Bump this together with CONTRIBUTING.md.
RUN pip install --break-system-packages clang-format==21.1.6

# Use GCC 15 (the vendored Seastar needs libstdc++ 15)
ENV CC=gcc-15 CXX=g++-15

# ---------------------------------------------------------------------------
#  Stage 2 — builder: compile the TimeStar server
# ---------------------------------------------------------------------------
FROM deps AS builder

ARG ENABLE_LTO=OFF

# Release CI stamps these from the git tag and commit being released. Left empty
# for local builds, where cmake falls back to the VERSION file and `git describe`.
ARG TIMESTAR_VERSION=
ARG TIMESTAR_GIT_COMMIT=

WORKDIR /src
COPY . .

# NOTE: .dockerignore excludes .git/ for speed. If you use this Dockerfile,
# either: (a) remove ".git/" from .dockerignore, or (b) ensure external/seastar
# is already populated (e.g. via `git submodule update --init` before `docker build`).

RUN mkdir -p build && cd build && \
    cmake .. \
      -GNinja \
      -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_CXX_FLAGS_RELEASE="-O3 -DNDEBUG" \
      -DCMAKE_C_COMPILER=gcc-15 \
      -DCMAKE_CXX_COMPILER=g++-15 \
      -DTIMESTAR_ENABLE_LTO=${ENABLE_LTO} \
      -DTIMESTAR_NATIVE_ARCH=OFF \
      -DTIMESTAR_BUILD_TESTS=OFF \
      -DTIMESTAR_VERSION_OVERRIDE="${TIMESTAR_VERSION}" \
      -DTIMESTAR_GIT_COMMIT_OVERRIDE="${TIMESTAR_GIT_COMMIT}" \
    && ninja -j$(nproc) timestar_http_server

# Strip debug symbols — shrinks binary from ~500 MB to ~20 MB
RUN strip --strip-all build/bin/timestar_http_server

# ---------------------------------------------------------------------------
#  Stage 3 — minimal runtime image
# ---------------------------------------------------------------------------
FROM ubuntu:26.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive

# Only runtime shared libraries — no -dev packages, no compilers
RUN apt-get update && apt-get install -y --no-install-recommends \
    libboost-filesystem1.90.0 \
    libboost-program-options1.90.0 \
    libboost-thread1.90.0 \
    libc-ares2 \
    libfmt10 \
    liblz4-1 \
    libgnutls30t64 \
    ca-certificates \
    libatomic1 \
    libsctp1 \
    libprotobuf32t64 \
    libyaml-cpp0.8 \
    libhwloc15 \
    libxxhash0 \
    libnuma1 \
    liburing2 \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user and data directory
RUN useradd -r -s /bin/false -d /var/lib/timestar timestar \
    && mkdir -p /var/lib/timestar \
    && chown timestar:timestar /var/lib/timestar

COPY --from=builder /src/build/bin/timestar_http_server /usr/local/bin/timestar_http_server

# Persistent data volume — shard_N directories are created under WORKDIR
VOLUME /var/lib/timestar
WORKDIR /var/lib/timestar

EXPOSE 8086

# Container-friendly defaults:
#   - No auth (zero-config startup)
#   - overprovisioned=true (Docker typically shares CPUs)
#   - No SMP/memory set (Seastar auto-detects all CPUs and available RAM)
# All overridable via TIMESTAR_* env vars (see docs or --dump-config).
ENV TIMESTAR_OVERPROVISIONED=true

HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 \
    CMD wget -qO /dev/null http://127.0.0.1:8086/health || exit 1

USER timestar

ENTRYPOINT ["timestar_http_server"]
