#!/usr/bin/env bash
# Compare every translator's output between two revisions.
#
#   scripts/op-differential.sh <base-rev> [<head-rev>]
#
# Runs the bt-daemon test suite at each revision with the op recorder on
# (src/translate/op_record.rs), then compares the recordings. An empty
# difference means no translator produced a different op, sink-only field
# or saved state for any input the suite feeds it. Head defaults to the
# working tree. Both revisions must contain the recorder.
#
# The recorder normalizes what it writes (numbers by value, so 10 and 10.0 are
# equal; checkout and temporary paths; saved state as a digest). The base
# suite runs twice; recordings that differ between those two runs depend on
# time, randomness or scheduling and are reported apart from differences.
set -euo pipefail

base=${1:?usage: op-differential.sh <base-rev> [<head-rev>]}
head=${2:-}
crate_dir=$(cd "$(dirname "$0")/.." && pwd)
repo=$(git -C "$crate_dir" rev-parse --show-toplevel)
crate_rel=${crate_dir#"$repo"/}
work=$(mktemp -d "${TMPDIR:-/tmp}/op-differential.XXXXXX")
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$crate_dir/target/op-differential}
trap 'git -C "$repo" worktree remove --force "$work/base" >/dev/null 2>&1 || true
      [ -n "$head" ] && git -C "$repo" worktree remove --force "$work/head" >/dev/null 2>&1 || true' EXIT

record() { # <checkout> <out-dir>
  echo "recording $2" >&2
  (cd "$1/$crate_rel" && BRAINTRUST_TEST_OP_RECORD="$2" cargo test --all-features --locked \
     --no-fail-fast >"$2.log" 2>&1) || echo "  (some tests failed; see $2.log)" >&2
}

git -C "$repo" worktree add --detach "$work/base" "$base" >/dev/null
record "$work/base" "$work/base-1"
record "$work/base" "$work/base-2"
if [ -n "$head" ]; then
  git -C "$repo" worktree add --detach "$work/head" "$head" >/dev/null
  record "$work/head" "$work/head-1"
else
  record "$repo" "$work/head-1"
fi

python3 "$crate_dir/scripts/op_differential_compare.py" "$work"
