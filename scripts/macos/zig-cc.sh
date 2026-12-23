#!/usr/bin/env bash
# Named so that rustc passes it the arguments of a C compiler.
# Links with Zig. rustc passes "-force_load" and its library as two arguments,
# and Zig only pairs them when they are one.
set -euo pipefail

args=()
while [ $# -gt 0 ]; do
  if [ "$1" = -Wl,-force_load ]; then
    args+=("-Wl,-force_load,${2#-Wl,}")
    shift 2
  else
    args+=("$1")
    shift
  fi
done
exec cargo-zigbuild zig cc -- -g -fno-sanitize=all -target "$ZIG_TARGET" "${args[@]}"
