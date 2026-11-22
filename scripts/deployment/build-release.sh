#!/bin/sh
# Build the release binaries that services run from target/release.
#
# Run as the service user, which owns the checkout and its Rust toolchain:
#
#   sudo -u algo -H /srv/algo-mm/scripts/deployment/build-release.sh --pull
#
# --pull fast-forwards the checkout first. A build as root leaves files in
# target/ that the service user cannot replace, breaking every later build,
# so this refuses to run as root.
#
# Everything runs inside main so that a pull which changes this file cannot
# change the script mid-run: sh has read all of it before main starts.
set -eu

main() {
    if [ "$(id -u)" -eq 0 ]; then
        echo "build-release.sh: refusing to build as root; run it as the service user (sudo -u algo -H ...)" >&2
        exit 1
    fi
    cd "$(dirname "$0")/../.."
    case "${1:-}" in
        --pull) git pull --ff-only ;;
        "") ;;
        *) echo "usage: build-release.sh [--pull]" >&2; exit 2 ;;
    esac
    "$HOME/.cargo/bin/cargo" build --release \
        -p algo-mm-market-data -p algo-mm-market-data-recorder \
        -p algo-mm-market-data-backfill -p algo-mm-signal-sampling \
        -p algo-mm-runtime -p algo-mm-live-viewer --bins
    git log -1 --format='built %h %s'
}

main "$@"
exit
