#!/bin/sh
# DEERFLOW_REV and DEERFLOW_RUNTIME add a second source snapshot next to the default one.
set -eu
cd "$(dirname "$0")"
: "${DEERFLOW_SRC:?set DEERFLOW_SRC to the read-only DeerFlow worktree}"
revision=${DEERFLOW_REV:-64c63b17dd4e060f3cb8dbc69d5476f9439329d1}
runtime=${DEERFLOW_RUNTIME:-.runtime}
case "$runtime" in
    */*|.runtime*..*) echo 'DEERFLOW_RUNTIME must be a name that starts with .runtime' >&2; exit 1 ;;
    .runtime*) ;;
    *) echo 'DEERFLOW_RUNTIME must be a name that starts with .runtime' >&2; exit 1 ;;
esac
mkdir -p "$runtime"
git -C "$DEERFLOW_SRC" archive "$revision" backend contracts -o "$PWD/$runtime/source.tar"
rm -rf "$runtime/backend" "$runtime/contracts"
tar -xf "$runtime/source.tar" -C "$runtime"
rm "$runtime/source.tar"
echo "$revision" > "$runtime/revision"
if [ "$runtime" = .runtime ]; then
    UV_PROJECT_ENVIRONMENT="$PWD/.venv" uv sync --project .runtime/backend --python 3.12 --frozen --no-dev
    uv pip install --python .venv/bin/python pytest==9.2.0 ruff
fi
if [ "${1:-}" = docker ]; then
    docker build -f Dockerfile -t "bot-gateway:$(printf %.7s "$revision")" "$runtime"
fi
