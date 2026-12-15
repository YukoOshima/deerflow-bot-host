#!/bin/sh
set -eu
cd "$(dirname "$0")"
: "${DEERFLOW_SRC:?set DEERFLOW_SRC to the read-only DeerFlow worktree}"
revision=41e7a836c246981df7ebd7d0ee2cc9156f782ae9
mkdir -p .runtime
git -C "$DEERFLOW_SRC" archive "$revision" backend contracts -o "$PWD/.runtime/source.tar"
tar -xf .runtime/source.tar -C .runtime
rm .runtime/source.tar
UV_PROJECT_ENVIRONMENT="$PWD/.venv" uv sync --project .runtime/backend --python 3.12 --frozen --no-dev
uv pip install --python .venv/bin/python pytest==9.2.0 ruff
if [ "${1:-}" = docker ]; then
    docker build -f Dockerfile -t bot-gateway:41e7a83 .runtime
fi
