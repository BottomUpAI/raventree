#!/bin/sh
# The limits that keep this project small, enforced from the first commit.
# Sizes are apparent sizes: plain du counts compressed blocks on a compressing filesystem.
# Measures a clean build of every crate and test, the size of target/, and the number of
# third-party crates the product (service and client) pulls in. Fails if any is over ci/limits.env.
# Usage: ci/limits.sh            (run from the repository root; builds into ./target after deleting it)
set -eu
. ./ci/limits.env

rm -rf target
start=$(date +%s)
cargo build --workspace --all-targets --locked
cargo test --workspace --no-run --locked
secs=$(( $(date +%s) - start ))
mb=$(du -sm --apparent-size target | cut -f1)
# Third-party crates, once each, that the service and the client need to run (not tests, not the soak tool).
deps=$(cargo tree -p raventree-service -p raventree-client -e normal,build --prefix none --locked \
  | grep -v '^raventree' | sed 's/ (.*//; s/ \*$//' | sort -u | wc -l)
# Same, for the workspace as a whole, for information.
all=$(cargo tree --workspace -e normal,build,dev --prefix none --locked | grep -v '^raventree' | sed 's/ (.*//; s/ \*$//' | sort -u | wc -l)

echo "clean build and test build: ${secs}s (limit ${MAX_BUILD_SECONDS}s)"
echo "target/ size:               ${mb} MB (limit ${MAX_TARGET_MB} MB)"
echo "product dependencies:       ${deps} crates (limit ${MAX_PRODUCT_DEPS}); whole workspace: ${all} (limit ${MAX_ALL_DEPS})"

fail=0
[ "$secs" -le "$MAX_BUILD_SECONDS" ] || { echo "FAIL: build time"; fail=1; }
[ "$mb" -le "$MAX_TARGET_MB" ] || { echo "FAIL: target size"; fail=1; }
[ "$deps" -le "$MAX_PRODUCT_DEPS" ] || { echo "FAIL: product dependencies"; fail=1; }
[ "$all" -le "$MAX_ALL_DEPS" ] || { echo "FAIL: workspace dependencies"; fail=1; }
exit $fail
