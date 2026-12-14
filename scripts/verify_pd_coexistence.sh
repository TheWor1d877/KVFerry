#!/usr/bin/env bash
# 一条命令复跑 PD 共存的装配级验证（不占 GPU、不起引擎）。
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
export KVFERRY_PD_ASSEMBLY=1
exec .venv/bin/python -m pytest connector/tests/integration/test_pd_coexistence.py -q "$@"
