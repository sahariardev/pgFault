# syntax=docker/dockerfile:1

# ---- build ----------------------------------------------------------------
FROM rust:1.88-bookworm AS build

WORKDIR /src

# rustls uses aws-lc-rs by default, which needs CMake and a C toolchain.
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked --features auth-query -p pgfault

# ---- runtime --------------------------------------------------------------
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 pgfault \
    && useradd --uid 10001 --gid pgfault --no-create-home \
        --home-dir /var/lib/pgfault --shell /usr/sbin/nologin pgfault \
    && install -d -o pgfault -g pgfault /var/lib/pgfault /etc/pgfault

COPY --from=build /src/target/release/pgfault /usr/local/bin/pgfault
COPY docker/entrypoint.sh /usr/local/bin/pgfault-entrypoint
RUN chmod 0755 /usr/local/bin/pgfault-entrypoint

USER pgfault
WORKDIR /var/lib/pgfault

# Frontend proxy and HTTP control plane.
EXPOSE 6432 6433

ENTRYPOINT ["/usr/local/bin/pgfault-entrypoint"]
CMD ["proxy"]
