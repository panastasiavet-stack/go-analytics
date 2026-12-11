#!/bin/sh
set -eu
N="${1:-10000}"
SEED="${2:-42}"
go run ./cmd/synthgen -n "$N" -seed "$SEED" -threshold 2.0
go run ./cmd/synthgen -n "$N" -seed "$SEED" -threshold 3.0
