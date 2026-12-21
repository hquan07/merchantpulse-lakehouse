#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
exec "${MP_PYTHON:-.venv/bin/python}" -B -m tools.start --action restart "$@"
