#!/bin/sh
# Install prebuilt hrn + hrn-ast from GitHub Releases.
#
#   curl -fsSL https://raw.githubusercontent.com/hrn-rs/hrn/main/install.sh | sh
#
# Env: HRN_VERSION (tag such as v0.1.7, default latest), HRN_INSTALL_DIR (default ~/.local/bin).
set -eu

REPO="hrn-rs/hrn"

main() {
    need uname
    need tar
    need mktemp

    case "$(uname -s)" in
        Linux) os=unknown-linux-gnu ;;
        Darwin) os=apple-darwin ;;
        *) die "unsupported OS: $(uname -s) (use install.ps1 on Windows)" ;;
    esac
    case "$(uname -m)" in
        x86_64 | amd64) arch=x86_64 ;;
        aarch64 | arm64) arch=aarch64 ;;
        *) die "unsupported architecture: $(uname -m)" ;;
    esac
    # x86_64 shell under Rosetta on Apple silicon
    if [ "$os-$arch" = apple-darwin-x86_64 ] && [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || true)" = 1 ]; then
        arch=aarch64
    fi
    target="$arch-$os"
    case "$target" in
        x86_64-unknown-linux-gnu | aarch64-apple-darwin) ;;
        *) die "no prebuilt binary for $target; build from source: https://github.com/$REPO#install" ;;
    esac

    version="${HRN_VERSION:-latest}"
    case "$version" in
        "" | *[!A-Za-z0-9.+-]*) die "invalid HRN_VERSION: $version" ;;
    esac
    case "$version" in
        latest) base="https://github.com/$REPO/releases/latest/download" ;;
        v[0-9]*) base="https://github.com/$REPO/releases/download/$version" ;;
        [0-9]*) base="https://github.com/$REPO/releases/download/v$version" ;;
        *) die "invalid HRN_VERSION: $version" ;;
    esac

    install_dir="${HRN_INSTALL_DIR:-${HOME:?HOME is not set}/.local/bin}"
    asset="hrn-$target.tar.gz"

    tmp="$(mktemp -d)"
    staged=""
    trap 'rm -rf "$tmp"; [ -z "$staged" ] || rm -f "$staged"' EXIT
    trap 'exit 1' INT TERM

    say "downloading $asset ($version)"
    download "$base/$asset" "$tmp/$asset"
    download "$base/SHA256SUMS.txt" "$tmp/SHA256SUMS.txt"

    expected="$(awk -v n="$asset" '$2 == n || $2 == "*" n { print $1; exit }' "$tmp/SHA256SUMS.txt")"
    case "$expected" in
        "") die "$asset is not listed in SHA256SUMS.txt" ;;
    esac
    actual="$(sha256 "$tmp/$asset")"
    [ "$actual" = "$expected" ] || die "SHA-256 mismatch for $asset: expected $expected, got $actual"
    say "SHA-256 verified"

    mkdir -p "$tmp/x"
    tar -xzf "$tmp/$asset" -C "$tmp/x" hrn hrn-ast
    mkdir -p "$install_dir"
    for bin in hrn hrn-ast; do
        # Copy beside the target and rename, so a running binary is never half-written.
        staged="$(mktemp "$install_dir/.$bin.XXXXXX")" || die "cannot create a temp file in $install_dir"
        cp "$tmp/x/$bin" "$staged"
        chmod 755 "$staged"
        mv -f "$staged" "$install_dir/$bin"
        staged=""
    done

    say "installed to $install_dir"
    "$install_dir/hrn" --version
    case ":${PATH:-}:" in
        *":$install_dir:"*) ;;
        *) say "note: $install_dir is not on PATH; add it to your shell profile" ;;
    esac
}

say() {
    printf 'hrn-install: %s\n' "$1"
}

die() {
    printf 'hrn-install: error: %s\n' "$1" >&2
    exit 1
}

need() {
    command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

download() {
    if command -v curl >/dev/null 2>&1; then
        curl --proto '=https' --tlsv1.2 -fsSL --retry 3 -o "$2" "$1" || die "download failed: $1"
    elif command -v wget >/dev/null 2>&1; then
        wget --https-only -q -O "$2" "$1" || die "download failed: $1"
    else
        die "curl or wget is required"
    fi
}

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{ print $1 }'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{ print $1 }'
    elif command -v openssl >/dev/null 2>&1; then
        openssl dgst -sha256 -r "$1" | awk '{ print $1 }'
    else
        die "sha256sum, shasum or openssl is required"
    fi
}

# The whole script is parsed before main runs, so a truncated `curl | sh` download does nothing.
main "$@"
