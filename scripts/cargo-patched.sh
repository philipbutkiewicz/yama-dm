#!/bin/sh
# yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
# Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

# Runs cargo with the dependencies in patches/ patched. FreeBSD needs this; the
# other platforms build with the published crates.
#
#     scripts/cargo-patched.sh build --release
set -eu
cd "$(dirname "$0")/.."
root=$PWD
registry=${CARGO_HOME:-$HOME/.cargo}/registry/src

command=${1:?usage: scripts/cargo-patched.sh <cargo command> [arguments]}
shift

cargo fetch --locked --quiet

# Cargo records patched crates in the lock file; put it back afterwards.
mkdir -p target/patched
cp Cargo.lock target/patched/Cargo.lock.saved
trap 'cp target/patched/Cargo.lock.saved Cargo.lock' EXIT

# Each patch is named after the crate and version it applies to.
for patch in patches/*.patch; do
    full=$(basename "$patch" .patch)
    crate=${full%-*}
    source=$(find "$registry" -mindepth 2 -maxdepth 2 -type d -name "$full" | head -n 1)
    if [ -z "$source" ]; then
        echo "$full is not in the cargo registry; does $patch match Cargo.lock?" >&2
        exit 1
    fi
    rm -rf "target/patched/$crate"
    cp -R "$source" "target/patched/$crate"
    chmod -R u+w "target/patched/$crate"
    patch -s -p1 -d "target/patched/$crate" < "$patch"
    set -- --config "patch.crates-io.$crate.path='$root/target/patched/$crate'" "$@"
done

# After the command, so that add-ons such as clippy get the settings too.
cargo "$command" "$@"
