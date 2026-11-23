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
# --stage DIR also copies the binaries it built into DIR/bin and writes their
# commit to DIR/COMMIT, for scripts/deployment/ship-release.py to install on
# another host. It refuses a checkout with uncommitted changes, since those
# binaries would match no commit the other host could check out.
#
# Everything runs inside main so that a pull which changes this file cannot
# change the script mid-run: sh has read all of it before main starts.
set -eu

PACKAGES="-p algo-mm-market-data -p algo-mm-market-data-recorder
    -p algo-mm-market-data-backfill -p algo-mm-signal-sampling
    -p algo-mm-runtime -p algo-mm-live-viewer"

usage() {
    echo "usage: build-release.sh [--pull] [--stage DIR]" >&2
    exit 2
}

main() {
    if [ "$(id -u)" -eq 0 ]; then
        echo "build-release.sh: refusing to build as root; run it as the service user (sudo -u algo -H ...)" >&2
        exit 1
    fi
    pull=false
    stage=
    while [ $# -gt 0 ]; do
        case "$1" in
            --pull) pull=true ;;
            --stage) [ $# -ge 2 ] || usage; stage=$2; shift ;;
            *) usage ;;
        esac
        shift
    done
    cd "$(dirname "$0")/../.."
    if $pull; then
        git pull --ff-only
    fi
    # Untracked files count only where the binaries are built from, the same
    # paths crates/build_git_commit.rs stamps -dirty for: cargo builds an
    # untracked src/bin/*.rs too.
    if [ -n "$stage" ] && {
        [ -n "$(git status --porcelain --untracked-files=no)" ] ||
            [ -n "$(git status --porcelain -- crates Cargo.toml Cargo.lock)" ]
    }; then
        echo "build-release.sh: refusing to stage a build of a checkout with uncommitted changes" >&2
        exit 1
    fi
    # shellcheck disable=SC2086 # PACKAGES is a list of arguments.
    "$HOME/.cargo/bin/cargo" build --release $PACKAGES --bins
    if [ -n "$stage" ]; then
        stage_binaries "$stage"
    fi
    git log -1 --format='built %h %s'
}

# Copy exactly the binaries this build produced, not every executable left in
# target/release by earlier builds. The build above is done, so this cargo run
# only reports its artifacts.
stage_binaries() {
    rm -rf "$1"
    mkdir -p "$1/bin"
    # shellcheck disable=SC2086
    "$HOME/.cargo/bin/cargo" build --release $PACKAGES --bins \
        --message-format=json-render-diagnostics \
        | grep -o '"executable":"[^"]*"' | cut -d'"' -f4 >"$1/executables"
    if [ ! -s "$1/executables" ]; then
        echo "build-release.sh: cargo reported no binaries to stage" >&2
        exit 1
    fi
    while IFS= read -r exe; do
        cp -p "$exe" "$1/bin/"
    done <"$1/executables"
    rm "$1/executables"
    git rev-parse HEAD >"$1/COMMIT"
    echo "staged $(ls "$1/bin" | wc -l) binaries in $1"
}

main "$@"
exit
