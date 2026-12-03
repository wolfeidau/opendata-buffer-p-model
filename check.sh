#!/usr/bin/env bash
# Compile the model and run the P checker on one test case with the pinned toolchain image.
# Usage: ./check.sh <testcase> [schedules] [extra p check args...]
# Build the image first: docker build -t "$P_IMAGE" toolchain
set -euo pipefail
cd "$(dirname "$0")"

TC="${1:?usage: ./check.sh <testcase> [schedules] [extra p check args]}"
SCHED="${2:-1000}"
shift; [ $# -gt 0 ] && shift
P_IMAGE="${P_IMAGE:-p-toolchain:3.1.0-14-g05038c8}"

# Mount the repo root so Buffer's IncludeProject ../ObjectStore resolves.
docker run --rm -v "$PWD":/workspace -w /workspace/Buffer \
  -e TC="$TC" -e SCHED="$SCHED" "$P_IMAGE" \
  sh -c 'p compile && p check -tc "$TC" -s "$SCHED" "$@"' sh "$@"
