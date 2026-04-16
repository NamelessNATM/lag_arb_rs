#!/usr/bin/env bash
# Run from anywhere: finds repo root (parent of this directory) and executes
#   python3 -m battlefield "$@"
# Usage: ./run.sh   OR   bash run.sh --skip-live
cd "$(dirname "$0")/.." && exec python3 -m battlefield "$@"
