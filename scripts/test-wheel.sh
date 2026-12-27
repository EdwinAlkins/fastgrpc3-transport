#!/usr/bin/env bash
# Usage: scripts/test-wheel.sh WHEELS_DIR PYTHON...
# Installs the wheel found in WHEELS_DIR for each PYTHON, then runs fastgrpc3's suite on
# tonic (from a checkout in ./fastgrpc3) and the bridge tests. Every PYTHON is tested, even
# after a failure. Used by .github/workflows/release.yml.
set -uo pipefail
wheels=$1
shift

check() {
  "$1" -VV &&
    "$1" -m pip install --only-binary fastgrpc3-transport --no-index \
      --find-links "$wheels" fastgrpc3-transport &&
    "$1" -m pip install ./fastgrpc3 pytest pytest-asyncio uvicorn || return 1
  local status=0
  (cd fastgrpc3 && "$1" -m pytest -k tonic) || status=1
  # The benchmark bridge (bench/bridge.py) watches its socket with add_reader, which
  # Windows does not have.
  if [ "${RUNNER_OS:-}" != Windows ]; then
    "$1" -m pytest tests/python || status=1
  fi
  return $status
}

failed=
for python in "$@"; do
  echo "::group::$python"
  check "$python" || failed+=" $python"
  echo "::endgroup::"
done
if [ -n "$failed" ]; then
  echo "::error::failed on:$failed"
  exit 1
fi
echo "passed on: $*"
