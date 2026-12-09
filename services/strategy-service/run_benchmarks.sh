#!/usr/bin/env bash
# Run strategy-service benchmarks with the backend virtualenv.
set -euo pipefail

SERVICE_ROOT="$(cd "$(dirname "$0")" && pwd)"
BACKEND_ROOT="$(cd "$SERVICE_ROOT/../.." && pwd)"
PYTHON="$BACKEND_ROOT/.venv/bin/python"

if [[ ! -x "$PYTHON" ]]; then
  echo "Missing venv python: $PYTHON" >&2
  echo "Create it under backend/.venv and install strategy-service requirements." >&2
  exit 1
fi

cd "$SERVICE_ROOT"
exec "$PYTHON" -m benchmarks.report "$@"
