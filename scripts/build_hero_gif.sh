#!/usr/bin/env bash
# KVFerry 标题区动画生成脚本。
#
# 画帧用 matplotlib（逻辑画布 800x500），编码用系统 ffmpeg。
# 试片：--preview（4 秒 800x500 10fps，只看构图与配色）
# 定稿：--out-dir <dir>（20 秒 1200x750 15fps）
#
# 中间帧与产物默认落在仓库外，仓库里只留本脚本与 build_hero_gif.py。
set -euo pipefail

VENV="${KVFERRY_GIF_VENV:-$HOME/venv-3.14}"
PY="$VENV/bin/python"
OUT_DIR="${KVFERRY_GIF_OUT:-$HOME/Downloads/kvferry-gifbuild}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

fail() { echo "前置检查不通过：$1" >&2; exit 1; }

command -v ffmpeg >/dev/null 2>&1 || fail "缺 ffmpeg，系统未安装或不在 PATH"
[ -x "$PY" ] || fail "缺 Python 解释器 $PY，可用 KVFERRY_GIF_VENV 指定其他环境"
"$PY" -c "import matplotlib, numpy" 2>/dev/null || fail "$VENV 里缺 matplotlib 或 numpy"
"$PY" -c "import matplotlib.font_manager as fm; assert any(f.name=='Noto Sans' for f in fm.fontManager.ttflist)" 2>/dev/null \
  || fail "matplotlib 找不到 Noto Sans 字体"

mkdir -p "$OUT_DIR"
exec "$PY" "$REPO_ROOT/scripts/build_hero_gif.py" --out-dir "$OUT_DIR" "$@"
