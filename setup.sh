#!/bin/sh
# DEERFLOW_REV and DEERFLOW_RUNTIME add a second source snapshot next to the default one.
set -eu
cd "$(dirname "$0")"
: "${DEERFLOW_SRC:?set DEERFLOW_SRC to the read-only DeerFlow worktree}"
revision=${DEERFLOW_REV:-64c63b17dd4e060f3cb8dbc69d5476f9439329d1}
runtime=${DEERFLOW_RUNTIME:-.runtime}
mkdir -p "$runtime"
git -C "$DEERFLOW_SRC" archive "$revision" backend contracts -o "$PWD/$runtime/source.tar"
tar -xf "$runtime/source.tar" -C "$runtime"
rm "$runtime/source.tar"
[ "$runtime" = .runtime ] || exit 0
UV_PROJECT_ENVIRONMENT="$PWD/.venv" uv sync --project .runtime/backend --python 3.12 --frozen --no-dev
uv pip install --python .venv/bin/python pytest==9.2.0 ruff
if [ "${1:-}" = docker ]; then
    docker build -f Dockerfile -t bot-gateway:64c63b1 .runtime
fi
