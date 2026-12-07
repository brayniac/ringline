#!/bin/bash
# mkbundle.sh OUT RINGLINE_REV: bakeoff be41bca + its pins, ringline overridden.
set -euo pipefail
out=$1; rl=$2; W=$HOME/workspace
stage=$(mktemp -d); trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/brayniac/bakeoff"
git -C $W/brayniac/bakeoff archive be41bca | tar -C "$stage/brayniac/bakeoff" -x
grep -Ev '^[[:space:]]*(#|$)' $W/brayniac/bakeoff/cachebench/rack/pins >/dev/null
git -C $W/brayniac/bakeoff show be41bca:cachebench/rack/pins | grep -Ev '^[[:space:]]*(#|$)' | while read -r dir rev _; do
  [ "$dir" = brayniac/ringline ] && rev=$rl
  mkdir -p "$stage/$dir"; git -C "$W/$dir" archive "$rev" | tar -C "$stage/$dir" -x; echo "$dir $rev"
done
COPYFILE_DISABLE=1 tar -C "$stage" --no-xattrs -czf "$out" brayniac tokio-multiring
ls -l "$out"
