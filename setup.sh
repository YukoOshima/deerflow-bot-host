#!/bin/sh
# DEERFLOW_REV and DEERFLOW_RUNTIME add a second source snapshot next to the default one.
set -eu
cd "$(dirname "$0")"
: "${DEERFLOW_SRC:?set DEERFLOW_SRC to the read-only DeerFlow worktree}"
revision=${DEERFLOW_REV:-86e0427604daef8e6b55294729a285aa522bf201}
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
install_pi_sidecar=${BOT_INSTALL_PI_SIDECAR:-0}
docker_build=0
for arg in "$@"; do
    case "$arg" in
        docker) docker_build=1 ;;
        --pi-durable) install_pi_sidecar=1 ;;
        *) echo "unknown option: $arg" >&2; exit 1 ;;
    esac
done
if [ "$runtime" = .runtime ]; then
    UV_PROJECT_ENVIRONMENT="$PWD/.venv" uv sync --project .runtime/backend --python 3.12 --frozen --no-dev
    uv pip install --python .venv/bin/python pytest==9.2.0 ruff
    if [ "$install_pi_sidecar" = 1 ]; then
        npm --prefix pi_sidecar ci --ignore-scripts
    fi
fi
if [ "$docker_build" = 1 ]; then
    docker build -f Dockerfile -t "bot-gateway:$(printf %.7s "$revision")" "$runtime"
fi
