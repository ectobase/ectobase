#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/test-nix-eri.sh: the Nix build compiles the eri/ of the working
# tree, not a copy in the vendor directory. It breaks eri/socket/socket.go
# (which the poollet imports) with a syntax error, expects
# `nix build .#ectobase-poollet` to fail on it, and restores the file, also
# when a step fails. The vendor directory (nix/vendor-hash) must not
# depend on eri/: a stale copy there built broken eri code before.
set -euo pipefail

file=eri/socket/socket.go
backup=$(mktemp)
cp "$file" "$backup"
restore() { cp "$backup" "$file"; rm -f "$backup"; }
trap restore EXIT

echo 'this is not Go' >> "$file"
if out=$(nix build --no-link .#ectobase-poollet 2>&1); then
  echo "nix build .#ectobase-poollet passed with a broken $file: the build uses a stale eri/" >&2
  exit 1
fi
if ! printf '%s\n' "$out" | grep -q 'socket.go'; then
  printf '%s\n' "$out" >&2
  echo "nix build .#ectobase-poollet failed, but not on $file" >&2
  exit 1
fi
echo "ok: nix build .#ectobase-poollet compiles the working tree's eri/"
