import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
CHANGELOG = ROOT / "CHANGELOG.md"
DEPLOY = ROOT / "deploy"

DOC_NUM = re.compile(r"^(\d+)\.(\d+)-.+\.md$")
VER_TITLE = re.compile(r"^## \[(v\d+\.\d+\.\d+)\] - (\d{4}-\d{2}-\d{2})\s*$")
UNRELEASED = "## 未发布"
IMAGE = re.compile(r"ghcr\.io/thewor1d877/kvferry/(kvferry-[a-z-]+):(\S+)$")
KUSTOM_ENTRY = re.compile(
    r"-\s+name:\s*(ghcr\.io/thewor1d877/kvferry/kvferry-[a-z-]+)\s*\n\s*newTag:\s*(\S+)"
)
COMPONENTS = (
    "kvferry-storage",
    "kvferry-decision",
    "kvferry-gateway",
    "kvferry-replica-mock",
)

# images 块扫描范围：base 与两个 overlay 的 kustomization，镜像 newTag 单一写点
# 在各自 images 块，容器镜像 tag 逐文件比对。
KUSTOM_PATHS = (
    DEPLOY / "kustomization.yaml",
    *sorted((DEPLOY / "overlays").glob("*/kustomization.yaml")),
)

# 集群段 nodes 段三份站点文件（D309）：存储入口地址的 host 部分必须取节点名单
# 内的节点名，名单改了地址没跟的差异在这里检出。
NODES_ENV_PATHS = (
    DEPLOY / "cluster" / "nodes.env",
    DEPLOY / "overlays" / "mock" / "cluster" / "nodes.env",
    DEPLOY / "overlays" / "real" / "cluster" / "nodes.env",
)
NODES_LIST_KEY = "KVFERRY_CLUSTER_NODES"
NODE_ADDR_KEYS = (
    "KVFERRY_CLUSTER_SINK_ADDR",
    "KVFERRY_CLUSTER_STORAGE_REMOTE_ENTRY",
    "KVFERRY_CLUSTER_STORAGE_MEMBERS",
)


def check_doc_numbers(errors):
    seen = {}
    for f in sorted(DOCS.iterdir()):
        if not f.is_file():
            continue
        m = DOC_NUM.match(f.name)
        if m:
            key = (int(m.group(1)), int(m.group(2)))
            seen.setdefault(key, []).append(f.name)
    for key, names in sorted(seen.items()):
        if len(names) > 1:
            errors.append(f"文档编号重号 {key[0]}.{key[1]}: {', '.join(names)}")


def check_changelog(errors):
    versions = []
    ver_lines = {}
    unreleased = []
    for i, line in enumerate(CHANGELOG.read_text().splitlines(), 1):
        if not line.startswith("## "):
            continue
        if line.rstrip() == UNRELEASED:
            unreleased.append(i)
            continue
        m = VER_TITLE.match(line)
        if not m:
            errors.append(
                f"CHANGELOG.md 第 {i} 行二级标题不符合版本标题格式: {line.strip()}"
            )
            continue
        v = m.group(1)
        if v in ver_lines:
            errors.append(f"CHANGELOG.md 版本重号 {v}: 第 {ver_lines[v]} 行与第 {i} 行")
        ver_lines[v] = i
        nums = tuple(int(x) for x in v[1:].split("."))
        versions.append((nums, i))
    if len(unreleased) > 1:
        lines = ", ".join(str(i) for i in unreleased)
        errors.append(
            f"CHANGELOG.md `## 未发布` 出现 {len(unreleased)} 次: 第 {lines} 行"
        )
    if versions:
        nums = [t[0] for t in versions]
        if nums != sorted(nums, reverse=True):
            errors.append("CHANGELOG.md 版本标题未按版本号降序")
    if unreleased and versions and unreleased[0] > versions[0][1]:
        errors.append("CHANGELOG.md `## 未发布` 不在版本标题之前")


def _env_pairs(path):
    """解析 KEY=value 行文本为键值字典，忽略注释与空行。"""
    pairs = {}
    for line in path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, sep, value = stripped.partition("=")
        if sep:
            pairs[key.strip()] = value.strip()
    return pairs


def check_node_addresses(errors):
    """校验集群段 nodes 段三份站点文件（D309）：存储入口地址键的 host 部分取
    节点名单内的节点名，网关 upstreams 为副本 per-Pod DNS 地址不在名单，不校验。"""
    for path in NODES_ENV_PATHS:
        rel = path.relative_to(ROOT)
        if not path.exists():
            errors.append(f"{rel} 缺失，无法校验节点地址")
            continue
        pairs = _env_pairs(path)
        nodes = {
            name.strip()
            for name in pairs.get(NODES_LIST_KEY, "").split(",")
            if name.strip()
        }
        if not nodes:
            errors.append(f"{rel} 缺少或为空: {NODES_LIST_KEY}")
            continue
        for key in NODE_ADDR_KEYS:
            for addr in pairs.get(key, "").split(","):
                addr = addr.strip()
                if not addr:
                    continue
                host = addr.rsplit(":", 1)[0]
                if host not in nodes:
                    errors.append(
                        f"{rel} {key} 地址 {addr} 的 host 不在 {NODES_LIST_KEY} 名单中"
                    )


def check_image_tags(errors):
    kustom = {}
    for kustom_path in KUSTOM_PATHS:
        kustom.update(
            {
                name.rsplit("/", 1)[-1]: tag
                for name, tag in KUSTOM_ENTRY.findall(kustom_path.read_text())
            }
        )
    missing = [c for c in COMPONENTS if c not in kustom]
    if missing:
        errors.append(
            f"kustomization.yaml images 缺少组件 newTag: {', '.join(missing)}"
        )
    tags = {kustom[c] for c in COMPONENTS if c in kustom}
    if len(tags) > 1:
        detail = ", ".join(f"{c}={kustom[c]}" for c in COMPONENTS if c in kustom)
        errors.append(f"kustomization.yaml 组件 newTag 不一致: {detail}")
    for f in sorted(DEPLOY.rglob("*.yaml")):
        text = f.read_text()
        if "@sha256:" in text:
            errors.append(
                f"{f.relative_to(ROOT)} 出现 digest 引用，仓库内清单统一写版本标签"
            )
        if f in KUSTOM_PATHS:
            continue
        for line in text.splitlines():
            m = IMAGE.search(line)
            if not m:
                continue
            name, tag = m.groups()
            if name not in kustom:
                errors.append(
                    f"{f.relative_to(ROOT)} 镜像 {name} 不在 kustomization images 中"
                )
            elif tag != kustom[name]:
                errors.append(
                    f"{f.relative_to(ROOT)} 镜像 {name} tag {tag} 与 kustomization newTag {kustom[name]} 不一致"
                )


def main():
    errors = []
    check_doc_numbers(errors)
    check_changelog(errors)
    check_image_tags(errors)
    check_node_addresses(errors)
    if errors:
        for e in errors:
            print(f"DR_FAIL: {e}")
        sys.exit(1)
    print("DR_OK")


if __name__ == "__main__":
    main()
