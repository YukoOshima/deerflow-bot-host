#!/bin/sh
set -eu
cd "$(dirname "$0")"
: "${DEERFLOW_SRC:?set DEERFLOW_SRC to the read-only DeerFlow worktree}"
git -C "$DEERFLOW_SRC" archive 41e7a836c246981df7ebd7d0ee2cc9156f782ae9 frontend examples -o "$PWD/.runtime/ui.tar"
tar -xf .runtime/ui.tar -C .runtime
rm .runtime/ui.tar
cd .runtime/frontend
pnpm install --frozen-lockfile
pnpm exec playwright install chromium --only-shell
NEXT_TELEMETRY_DISABLED=1 pnpm build
