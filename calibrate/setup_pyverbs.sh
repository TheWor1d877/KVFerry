#!/usr/bin/env bash
# calibrate/setup_pyverbs.sh：从 rdma-core 源码构建 pyverbs 绑定，安装进本项目 .venv
#
# 前置条件：
#   1. 系统已装 rdma-core 用户态包（libibverbs1）与内核模块 rdma_rxe
#   2. 已有 python3 开发头文件（python3-dev 或 python3.12-dev）
#   3. cmake 与 gcc
#   4. Soft-RoCE 设备已建（sudo modprobe rdma_rxe; sudo rdma link add rxe0 type rxe netdev <网卡>）
#      网卡挂 lo 时用 RoCE v2 口径，GID 表取 IPv4 mapped 项（::ffff:127.0.0.1）
#
# 运行标定探针时需要：LD_LIBRARY_PATH=<venv>/lib 探针入口会自行设置或拒绝启动
#
# memlock：注册 64 MiB 以上 MR 需 memlock >= 注册大小。临时放宽：
#   sudo prlimit --pid $$ --memlock=unlimited:unlimited
# 永久放宽（/etc/security/limits.conf）：
#   * soft memlock unlimited
#   * hard memlock unlimited
#   重新登录后生效
#
# 用法：calibrate/setup_pyverbs.sh [venv目录，缺省为仓库根的 .venv]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="${1:-$(cd "$SCRIPT_DIR/.." && pwd)/.venv}"
PY="$VENV/bin/python"
SITE_PKGS="$($PY -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')"

say() { printf '%s\n' "$*" >&2; }
die() { say "错误：$*"; exit 1; }

[ -x "$PY" ] || die "虚拟环境解释器不存在：$PY"

for cmd in cmake gcc tar curl; do
    command -v "$cmd" >/dev/null || die "缺构建工具：$cmd（先安装）"
done

"$PY" -c 'import Cython' 2>/dev/null || "$PY" -m pip install cython || die "cython 安装失败"

UPSTREAM="$(dpkg-query -W -f='${Version}' rdma-core 2>/dev/null | cut -d- -f1 || true)"
[ -n "$UPSTREAM" ] || die "系统未装 rdma-core（apt install rdma-core 后重试）"
say "系统 rdma-core 上游版本：$UPSTREAM"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
SRC="$WORK/rdma-core-$UPSTREAM"
TARBALL="$WORK/rdma-core_$UPSTREAM.orig.tar.gz"

curl -fsSL -o "$TARBALL" \
    "http://mirrors.aliyun.com/ubuntu/pool/main/r/rdma-core/rdma-core_${UPSTREAM}.orig.tar.gz" \
    || curl -fsSL -o "$TARBALL" \
    "https://github.com/linux-rdma/rdma-core/archive/refs/tags/v${UPSTREAM}.tar.gz" \
    || die "rdma-core $UPSTREAM 源码下载失败"
tar -xf "$TARBALL" -C "$WORK"

"$PY" -m pip install -q cython
PATH="$VENV/bin:$PATH" cmake -B "$WORK/build" -S "$SRC" \
    -DPYTHON_EXECUTABLE="$PY" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$VENV" \
    -DCMAKE_INSTALL_SYSCONFDIR=etc \
    -DNO_MAN_PAGES=1 \
    >/dev/null
make -C "$WORK/build" -j"$(nproc)" >/dev/null
make -C "$WORK/build" install >/dev/null
rm -rf "$SITE_PKGS/pyverbs"
cp -rL "$WORK/build/python/pyverbs" "$SITE_PKGS/pyverbs"
say "pyverbs 已安装：$SITE_PKGS/pyverbs"

LD_LIBRARY_PATH="$VENV/lib" "$PY" - <<'EOF'
import sys

try:
    from pyverbs.device import Context  # noqa: F401
except Exception as ex:
    print(f"pyverbs 导入失败：{ex}")
    sys.exit(1)
print("pyverbs 导入验证通过")
EOF

LIMIT_KB="$(ulimit -l)"
if [ "$LIMIT_KB" != "unlimited" ] && [ "$LIMIT_KB" -lt 65536 ] 2>/dev/null; then
    say "提示：当前 memlock ${LIMIT_KB} KB 不足以注册 64 MiB MR。"
    say "      见脚本头部 memlock 段，放宽后重新登录再跑标定。"
fi

say "完成。运行探针前确保：LD_LIBRARY_PATH=$VENV/lib 且 ibv_devices 可见 RDMA 设备。"