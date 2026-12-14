#!/bin/sh
# yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
# Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

# Builds a fully static Linux binary in Docker, at target/linux-static/yama-dm.
# Pass linux/amd64 to build for Intel or AMD (slow when emulated).
set -eu
cd "$(dirname "$0")/.."
mkdir -p target/linux-static
docker run --rm ${1:+--platform "$1"} \
    -v "$PWD":/src:ro -v "$PWD/target/linux-static":/out \
    -e CARGO_TARGET_DIR=/build -w /src rust:alpine sh -c '
        apk add -q --no-cache build-base cmake perl >/dev/null &&
        cargo build --release --locked &&
        cp /build/release/yama-dm /out/yama-dm'
echo "built target/linux-static/yama-dm"
