# =============================================================================
# Sockudo WebSocket Server - Multi-stage Docker Build
#
# Operator dashboard images are built separately from dashboard/Dockerfile.
# =============================================================================

# -----------------------------------------------------------------------------
# Build Stage: Compile the Rust application
# -----------------------------------------------------------------------------
FROM rust:1.100-bookworm AS builder

# Install system dependencies required for building
RUN apt-get update && apt-get install -y \
    pkg-config \
    libpq-dev \
    libmariadb-dev \
    cmake \
    protobuf-compiler \
    libprotobuf-dev \
    libclang-dev \
    clang \
    && rm -rf /var/lib/apt/lists/*

# Create app user and directory
RUN groupadd -r sockudo && useradd -r -g sockudo sockudo

# Set the working directory
WORKDIR /app

# Preserve repo rustflags such as `--cfg tokio_unstable` inside Docker builds.
COPY .cargo/ ./.cargo/

# Copy workspace Cargo.toml and lockfile first for dependency caching
COPY Cargo.toml ./
COPY Cargo.loc[k] ./

# Copy all crate Cargo.toml files to establish workspace structure
COPY crates/sockudo-protocol/Cargo.toml crates/sockudo-protocol/Cargo.toml
COPY crates/sockudo-filter/Cargo.toml crates/sockudo-filter/Cargo.toml
COPY crates/sockudo-core/Cargo.toml crates/sockudo-core/Cargo.toml
COPY crates/sockudo-live-objects/Cargo.toml crates/sockudo-live-objects/Cargo.toml
COPY crates/sockudo-app/Cargo.toml crates/sockudo-app/Cargo.toml
COPY crates/sockudo-cache/Cargo.toml crates/sockudo-cache/Cargo.toml
COPY crates/sockudo-queue/Cargo.toml crates/sockudo-queue/Cargo.toml
COPY crates/sockudo-rate-limiter/Cargo.toml crates/sockudo-rate-limiter/Cargo.toml
COPY crates/sockudo-metrics/Cargo.toml crates/sockudo-metrics/Cargo.toml
COPY crates/sockudo-webhook/Cargo.toml crates/sockudo-webhook/Cargo.toml
COPY crates/sockudo-delta/Cargo.toml crates/sockudo-delta/Cargo.toml
COPY crates/sockudo-push/Cargo.toml crates/sockudo-push/Cargo.toml
COPY crates/sockudo-ai-transport/Cargo.toml crates/sockudo-ai-transport/Cargo.toml
COPY crates/sockudo-ably-compat/Cargo.toml crates/sockudo-ably-compat/Cargo.toml
COPY crates/sockudo-adapter/Cargo.toml crates/sockudo-adapter/Cargo.toml
COPY crates/sockudo-mcp/Cargo.toml crates/sockudo-mcp/Cargo.toml
COPY crates/sockudo-server/Cargo.toml crates/sockudo-server/Cargo.toml
COPY crates/sockudo-simulator/Cargo.toml crates/sockudo-simulator/Cargo.toml
COPY benches/ai/Cargo.toml benches/ai/Cargo.toml
COPY tools/package-sockudo/ tools/package-sockudo/

# Create dummy lib.rs / main.rs for each crate so cargo can resolve the workspace
# and build dependencies without the real source code
RUN for dir in protocol filter core live-objects app cache queue rate-limiter metrics webhook delta push ai-transport ably-compat adapter mcp; do \
        mkdir -p crates/sockudo-$dir/src && \
        echo "// dummy" > crates/sockudo-$dir/src/lib.rs; \
    done && \
    mkdir -p crates/sockudo-mcp/src/bin && \
    echo "fn main() {}" > crates/sockudo-mcp/src/bin/sockudo-mcp.rs && \
    mkdir -p crates/sockudo-push/examples && \
    echo "fn main() {}" > crates/sockudo-push/examples/webpush_send.rs && \
    mkdir -p crates/sockudo-queue/examples && \
    echo "fn main() {}" > crates/sockudo-queue/examples/queue_bench.rs && \
    mkdir -p crates/sockudo-adapter/benches && \
    for bench in hot_path_replacements live_objects_redis; do \
        echo "fn main() {}" > crates/sockudo-adapter/benches/$bench.rs; \
    done && \
    mkdir -p crates/sockudo-live-objects/benches && echo "fn main() {}" > crates/sockudo-live-objects/benches/live_objects.rs && \
    mkdir -p crates/sockudo-ably-compat/benches && \
    for bench in wire_codec compatibility_hot_paths fanout_grouping realtime_retry_id stats_recording ably_vcdiff; do \
        echo "fn main() {}" > crates/sockudo-ably-compat/benches/$bench.rs; \
    done && \
    mkdir -p crates/sockudo-simulator/src && \
    echo "fn main() {}" > crates/sockudo-simulator/src/main.rs && \
    mkdir -p benches/ai/src && \
    echo "// dummy" > benches/ai/src/lib.rs && \
    mkdir -p benches/ai/benches && \
    echo "fn main() {}" > benches/ai/benches/ai_hot_paths.rs && \
    mkdir -p crates/sockudo-server/src && \
    echo "fn main() {}" > crates/sockudo-server/src/main.rs

# Generate lockfile if missing
RUN test -f Cargo.lock || cargo generate-lockfile

# The release image runs the in-process push pipeline workers. Custom worker/API
# images can still override this build argument with a narrower feature set.
ARG SOCKUDO_FEATURES=full,monolith
# The full feature graph exceeds the standard ARM64 runner's memory with fat LTO.
# Thin LTO keeps cross-architecture images optimized while bounding link memory.
ARG CARGO_PROFILE_RELEASE_LTO=thin
ARG CARGO_PROFILE_RELEASE_CODEGEN_UNITS=8
ARG CARGO_BUILD_JOBS=2
ENV CARGO_PROFILE_RELEASE_LTO=${CARGO_PROFILE_RELEASE_LTO}
ENV CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS}
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}

# jemalloc fixes its page size at compile time and refuses to start on a kernel
# with larger pages. x86_64 kernels use 4 KiB pages (2^12). arm64 kernels use
# 4 KiB, 16 KiB (Raspberry Pi 5, Asahi Linux) or 64 KiB pages, and 2^16 runs on
# all three, as rustc's own aarch64 jemalloc does. The build argument still
# forces a value.
ARG TARGETARCH
ARG JEMALLOC_SYS_WITH_LG_PAGE
RUN echo "${JEMALLOC_SYS_WITH_LG_PAGE:-$([ "$TARGETARCH" = arm64 ] && echo 16 || echo 12)}" > /tmp/jemalloc-lg-page

# Build dependencies only (this layer is cached unless Cargo.toml files change).
# The stub sources use none of the server's dependencies, so silence the
# unused-dependency lint for this layer only; the real build below copies the
# pristine crates/ back over and keeps the lint enabled.
RUN printf '\n[lints.cargo]\nunused_dependencies = "allow"\n' >> crates/sockudo-server/Cargo.toml
RUN JEMALLOC_SYS_WITH_LG_PAGE="$(cat /tmp/jemalloc-lg-page)" cargo build -p sockudo --release --features "${SOCKUDO_FEATURES}"
# Clean up dummy sources but keep compiled deps
RUN for dir in protocol filter core live-objects app cache queue rate-limiter metrics webhook delta push ai-transport ably-compat adapter mcp server simulator; do \
        rm -rf crates/sockudo-$dir/src; \
    done && \
    rm -rf crates/sockudo-push/examples crates/sockudo-queue/examples && \
    rm -rf crates/sockudo-ably-compat/benches && \
    rm -rf benches/ai/src benches/ai/benches && \
    rm -f target/release/deps/sockudo* target/release/deps/libsockudo* target/release/sockudo

# Copy actual source code
COPY crates/ ./crates/

# Cargo treats a unit as fresh when its sources are older than the build that
# produced it. COPY keeps the checkout mtimes, which predate the stub sources
# written above, so without this the real build is skipped and the image ships
# the `fn main() {}` stub binary.
RUN find crates -name '*.rs' -exec touch {} +

# Build the real binary
RUN JEMALLOC_SYS_WITH_LG_PAGE="$(cat /tmp/jemalloc-lg-page)" cargo build -p sockudo --release --features "${SOCKUDO_FEATURES}"

# Strip the binary to reduce size
RUN strip target/release/sockudo

# -----------------------------------------------------------------------------
# Runtime Stage: Create minimal runtime image
# -----------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean

# Create app user and directories
RUN groupadd -r sockudo && useradd -r -g sockudo sockudo \
    && mkdir -p /app/config /app/logs /app/ssl \
    && chown -R sockudo:sockudo /app

# Set working directory
WORKDIR /app

# Copy the compiled binary from builder stage
COPY --from=builder /app/target/release/sockudo /usr/local/bin/sockudo
RUN chmod +x /usr/local/bin/sockudo

# Copy configuration files (if they exist)
COPY --chown=sockudo:sockudo config/ ./config/

# Create default configuration if it doesn't exist
RUN if [ ! -f ./config/config.json ]; then \
    echo '{}' > ./config/config.json && \
    chown sockudo:sockudo ./config/config.json; \
    fi

# Switch to non-root user
USER sockudo

# Set environment variables with defaults
ENV CONFIG_FILE=/app/config/config.json
ENV HOST=0.0.0.0
ENV PORT=6001
ENV METRICS_PORT=9601
# Path for health check, you can change this to match your app's health endpoint e.g. "up/my-app-id"
# Defaults to "up" which is a common health check endpoint
ENV HEALTHCHECK_PATH=up

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:${PORT}/${HEALTHCHECK_PATH} || exit 1

# Expose ports
EXPOSE 6001 9601

# Default command
CMD ["sockudo", "--config", "/app/config/config.json"]
