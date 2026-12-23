#!/usr/bin/env bash
# Builds the macOS engine on Linux: scripts/macos/build.sh <rust target>
#
# Zig compiles the C and C++ dependencies and links. It has no Apple frameworks,
# so stubs/ names the public functions the engine calls in them. When a new
# dependency calls another one, the link stops with "undefined symbol": add the
# name to the stub of its framework. Needs the pinned Rust with the target, and uv.
set -euo pipefail

target="$1"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
case "$target" in
  aarch64-apple-darwin) export ZIG_TARGET=aarch64-macos-none ;;
  x86_64-apple-darwin) export ZIG_TARGET=x86_64-macos-none ;;
  *) echo "Not a macOS target: $target" >&2; exit 1 ;;
esac

# Zig 0.17 stops at linker options that rustc passes.
tools="$(mktemp -d)"
trap 'rm -rf "$tools"' EXIT
uv venv --quiet "$tools"
uv pip install --quiet --python "$tools/bin/python" cargo-zigbuild==0.25.1 ziglang==0.16.0
export PATH="$tools/bin:$PATH"

linker="CARGO_TARGET_$(tr 'a-z-' 'A-Z_' <<< "$target")_LINKER"
export "$linker=$here/zig-cc.sh"
export RUSTFLAGS="${RUSTFLAGS:-} -C link-arg=-F$here/stubs -L native=$here/stubs"
cargo zigbuild --release --locked -p phlo-transform-cli --target "$target"
