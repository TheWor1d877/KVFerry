#!/usr/bin/env bash
# 编译 KVFerry 架构总览图：xelatex(XDV) -> dvisvgm -> SVG(真实文本) + PNG。
# 一条命令重建四个产物：
#   docs/assets/kvferry-architecture.en.svg / .en.png
#   docs/assets/kvferry-architecture.zh.svg / .zh.png
# 中间文件全部落在 ~/Downloads/kvferry-figbuild/，仓库内不留中间产物。
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="$REPO_ROOT/docs/assets/src"
OUT_DIR="$REPO_ROOT/docs/assets"
BUILD_DIR="${KVFERRY_FIG_BUILD_DIR:-$HOME/Downloads/kvferry-figbuild}"
NAME="kvferry-architecture"
FONT_STACK="'Noto Sans CJK SC','Inter',sans-serif"

for tool in xelatex xdvipdfmx dvisvgm pdftocairo python3; do
  command -v "$tool" >/dev/null 2>&1 || { echo "缺少工具：$tool" >&2; exit 1; }
done

mkdir -p "$BUILD_DIR" "$OUT_DIR"

# 清掉上一轮的中间文件，保证每次都是干净编译
rm -f "$BUILD_DIR/$NAME".{tex,sty,xdv,pdf,aux,log,svg,png} "$BUILD_DIR/$NAME"-{en,zh}.{xdv,pdf,aux,log,svg,png,raw.svg}

cp "$SRC_DIR/$NAME.tex" "$SRC_DIR/$NAME.sty" "$BUILD_DIR/"

# 1) 编译两种语言：xelatex 出 XDV，xdvipdfmx 出 PDF
build_lang() {
  local lang="$1" zhdef="$2"
  rm -f "$BUILD_DIR/$NAME-$lang."{xdv,pdf,aux,log}
  ( cd "$BUILD_DIR" && xelatex -no-pdf -interaction=nonstopmode -halt-on-error \
      -jobname="$NAME-$lang" "$zhdef\\input{$NAME.tex}" >"$BUILD_DIR/$NAME-$lang.log" 2>&1 \
    && xdvipdfmx -q "$NAME-$lang.xdv" >/dev/null 2>&1 )
}

build_lang en ''
build_lang zh '\def\KVFERRYLANGZH{1}'

# 2) dvisvgm 出真实文本的 SVG，再做后处理（去内嵌字形、换字体栈、NFKC 修正、单位转 px）
make_svg() {
  local lang="$1"
  ( cd "$BUILD_DIR" && dvisvgm --exact-bbox --no-styles=false \
      "$NAME-$lang.xdv" --output="$NAME-$lang.raw.svg" >/dev/null 2>&1 )
  python3 - "$BUILD_DIR/$NAME-$lang.raw.svg" "$BUILD_DIR/$NAME-$lang.svg" "$FONT_STACK" <<'PY'
import re, sys, unicodedata
src, dst, stack = sys.argv[1], sys.argv[2], sys.argv[3]
svg = open(src, encoding='utf-8').read()
# 去掉内嵌字形，改用系统字体栈
svg = re.sub(r"<font id='nf\d+'.*?</font>", "", svg, flags=re.S)
svg = re.sub(r"font-family:nf\d+", "font-family:" + stack, svg)
# viewBox 决定画布尺寸，单位由 pt 换成 px
m = re.search(r"viewBox='([-0-9.eE]+) ([-0-9.eE]+) ([-0-9.eE]+) ([-0-9.eE]+)'", svg)
if not m:
    raise SystemExit("SVG 缺少 viewBox")
w = float(m.group(3)); h = float(m.group(4))
svg = re.sub(r"width='[-0-9.eE]+pt'", "width='%d'" % round(w), svg, count=1)
svg = re.sub(r"height='[-0-9.eE]+pt'", "height='%d'" % round(h), svg, count=1)
# 文本内容做 NFKC 归一：修掉字形被映射到康熙部首的汉字
def fix_text(mo):
    return mo.group(1) + unicodedata.normalize('NFKC', mo.group(2)) + mo.group(3)
svg = re.sub(r"(<text[^>]*>)(.*?)(</text>)", fix_text, svg, flags=re.S)
# 与仓库既有架构图一致：根节点带字体栈与 font-synthesis
svg = svg.replace("<svg version='1.1'", "<svg version='1.1' font-synthesis='none'", 1)
if 'font-family=' not in svg.split('>', 2)[1]:
    svg = svg.replace("<svg version='1.1' font-synthesis='none'",
                      "<svg version='1.1' font-synthesis='none' font-family=\"%s\"" % stack, 1)
open(dst, 'w', encoding='utf-8').write(svg)
PY
}

# 3) PDF 导 PNG（2 倍密度）
make_png() {
  local lang="$1"
  ( cd "$BUILD_DIR" && pdftocairo -png -r 144 -singlefile "$NAME-$lang.pdf" "$NAME-$lang" )
}

for lang in en zh; do
  make_svg "$lang"
  make_png "$lang"
  cp "$BUILD_DIR/$NAME-$lang.svg" "$OUT_DIR/$NAME.$lang.svg"
  cp "$BUILD_DIR/$NAME-$lang.png" "$OUT_DIR/$NAME.$lang.png"
done

echo "产出："
for lang in en zh; do
  printf '  %s (%s bytes)\n' "$OUT_DIR/$NAME.$lang.svg" "$(stat -c%s "$OUT_DIR/$NAME.$lang.svg")"
  printf '  %s (%s bytes)\n' "$OUT_DIR/$NAME.$lang.png" "$(stat -c%s "$OUT_DIR/$NAME.$lang.png")"
done
