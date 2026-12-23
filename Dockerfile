# syntax=docker/dockerfile:1.7
# One image, three binaries: market-data (the server), feed-sim (fake exchanges), md-client.

FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# Cache mounts keep downloaded crates and compiled dependencies between builds. One target cache per
# platform, so amd64 and arm64 builds don't mix.
ARG TARGETARCH
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,id=md-target-${TARGETARCH} \
    cargo build --release --locked --bins \
 && mkdir -p /out && cp target/release/market-data target/release/feed-sim target/release/md-client /out/

FROM debian:bookworm-slim
# libstdc++ for the C++ engine. TLS root certificates are compiled into the binary.
RUN apt-get update && apt-get install -y --no-install-recommends libstdc++6 \
 && rm -rf /var/lib/apt/lists/* && useradd --uid 10001 app
COPY --from=build /out/ /usr/local/bin/
USER app
EXPOSE 50051 9100
HEALTHCHECK --interval=10s --timeout=5s --start-period=10s CMD ["market-data", "healthcheck"]
CMD ["market-data"]
