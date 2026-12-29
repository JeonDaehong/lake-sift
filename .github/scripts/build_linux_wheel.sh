#!/bin/bash
# Runs inside a manylinux container with the checkout at /src; the wheel goes to /src/dist.
# auditwheel sets the tag to the oldest glibc the module works with, and fails if it needs a
# library that is not on every Linux.
set -euo pipefail
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y -q --profile minimal --default-toolchain "$RUST_VERSION"
. "$HOME/.cargo/env"
python=/opt/python/cp310-cp310/bin/python
"$python" -m pip install -q build
cp -r /src /build && cd /build
LAKESIFT_BUILD_RUST=1 CARGO_TARGET_DIR=/tmp/target "$python" -m build -q --wheel --outdir /tmp/raw
auditwheel show /tmp/raw/*.whl
auditwheel repair /tmp/raw/*.whl --wheel-dir /src/dist
