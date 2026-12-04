#!/bin/bash
# Pack the ringline tree at a commit into src.tgz for build.toml, which
# fetches it from the context:
#
#   experiments/cachebench/bundle.sh [rev] [out]     # rev defaults to HEAD
#
# Committed files only (git archive), so the build is of a named commit.
set -euo pipefail
rev=${1:-HEAD}
out=$(realpath "${2:-src.tgz}" 2>/dev/null || echo "$PWD/${2:-src.tgz}")
cd "$(dirname "$0")" && cd "$(git rev-parse --show-toplevel)"
git archive --format=tar.gz --prefix=ringline/ -o "$out" "$rev"
echo "$(git rev-parse "$rev") -> $out"
ls -l "$out"
