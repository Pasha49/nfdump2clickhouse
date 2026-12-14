FROM rust:1-alpine AS builder

RUN apk add --no-cache build-base

WORKDIR /app
COPY Cargo.toml ./
COPY src ./src

RUN HOST_TARGET=$(rustc -vV | awk '/host:/ {print $2}') && \
    RUSTFLAGS="-C target-feature=+crt-static" cargo build --release --target "$HOST_TARGET" && \
    strip "target/${HOST_TARGET}/release/nfcapd2rowbin" && \
    cp "target/${HOST_TARGET}/release/nfcapd2rowbin" /nfcapd2rowbin

FROM scratch
COPY --from=builder /nfcapd2rowbin /nfcapd2rowbin
