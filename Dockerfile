# syntax=docker/dockerfile:1
FROM --platform=linux/amd64 rust:slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc AS rust-base
FROM --platform=linux/amd64 ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd AS ubuntu-base

FROM rust-base AS builder-downloads
RUN --mount=type=bind,source=container,target=/locks \
    sh /locks/dependencies.sh download builder

FROM ubuntu-base AS ubuntu-bootstrap
RUN --mount=type=bind,source=container,target=/locks \
    --mount=type=bind,from=rust-base,source=/etc/ssl/certs/ca-certificates.crt,target=/run/bootstrap-ca.crt \
    sh /locks/dependencies.sh bootstrap

FROM ubuntu-base AS runtime-downloads
RUN --mount=type=bind,source=container,target=/locks \
    --mount=type=bind,from=ubuntu-bootstrap,source=/bootstrap,target=/bootstrap \
    sh /locks/dependencies.sh download ubuntu

FROM rust-base AS builder-deps
RUN --network=none --mount=type=bind,source=container,target=/locks \
    --mount=type=bind,from=builder-downloads,source=/debs,target=/debs \
    sh /locks/dependencies.sh install builder

FROM ubuntu-base AS runtime-deps
ENV LC_ALL=C
RUN --network=none --mount=type=bind,source=container,target=/locks \
    --mount=type=bind,from=runtime-downloads,source=/debs,target=/debs \
    sh /locks/dependencies.sh install ubuntu

FROM builder-deps AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN cargo build --release --locked

FROM runtime-deps AS release
COPY --from=build /app/target/release/nas-surveillance /usr/local/bin/nas-surveillance
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/nas-surveillance"]
