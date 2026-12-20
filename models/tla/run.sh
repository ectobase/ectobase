#!/usr/bin/env bash
# Run TLC on one model configuration: ./run.sh MCAllocation [cfg] [extra TLC flags]
set -euo pipefail
cd "$(dirname "$0")"
export JDK_JAVA_OPTIONS="${JDK_JAVA_OPTIONS:-} -Xmx${TLC_HEAP:-3g} -XX:MaxDirectMemorySize=${TLC_OFFHEAP:-2g}"
spec=$1; cfg=${2:-$1}; shift $(( $# >= 2 ? 2 : 1 ))
exec tlc -workers auto -noGenerateSpecTE -cleanup -metadir "${TMPDIR:-/tmp}/tlc-$spec-$$" -config "$cfg.cfg" "$spec.tla" "$@"
