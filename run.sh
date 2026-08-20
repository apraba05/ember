#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export PORT="${PORT:-8000}"
export REDIS_PORT="${REDIS_PORT:-6390}"
export GOCACHE="${GOCACHE:-/tmp/ember-prebill-go-cache}"
exec go run .
