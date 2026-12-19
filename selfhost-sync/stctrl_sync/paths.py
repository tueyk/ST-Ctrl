"""两端路径与逻辑键的互转（VPS 侧）。

与 App 端 SyncPaths 的键格式一致：
    data/<相对 data/default-user 的路径>
    ext/<相对 extensions 目录的路径>
    root/config.yaml

注意 VPS 上扩展直接在 /opt/tavern/extensions/<名>，不带 third-party 前缀；
App 里在 third-party 之下。所以扩展的键只保留 extensions/ 之后的部分。

本模块只做字符串运算，不依赖文件系统状态，便于单测。
"""

from __future__ import annotations

CORE = "/opt/tavern"
DATA_DIR = "/opt/tavern/data/default-user"
EXT_DIR = "/opt/tavern/extensions"
# 2026-12-14 实测修正：config.yaml 在 /opt/tavern/config/config.yaml，
# 不是 /opt/tavern/config.yaml。原来写错路径，导致它永远不在清单里，
# 手机端那条「核心配置」一直被误判成「只在手机」。
CONFIG = "/opt/tavern/config/config.yaml"

PREFIX_DATA = "data/"
PREFIX_EXT = "ext/"
PREFIX_ROOT = "root/"

IN_SCOPE_PREFIXES = (PREFIX_DATA, PREFIX_EXT, PREFIX_ROOT)


def _norm(path: str) -> str:
    return path.replace("\\", "/").rstrip("/")


def key_from_path(path: str) -> str | None:
    """绝对路径 → 逻辑键；不属于同步范围返回 None。

    2026-12-14 修：原来把入参归一化后去比**未归一化**的根常量，
    在 Windows 上（根里是反斜杠、入参已转成正斜杠）永远匹配不上，
    清单恒为空。生产在 Linux 上跑所以一直没暴露，本地跑单测才撞出来。
    现在两边都归一化再比。
    """
    p = _norm(path)
    data_dir = _norm(DATA_DIR)
    ext_dir = _norm(EXT_DIR)
    if p.startswith(data_dir + "/"):
        return PREFIX_DATA + p[len(data_dir) + 1:]
    if p.startswith(ext_dir + "/"):
        return PREFIX_EXT + p[len(ext_dir) + 1:]
    if p == _norm(CONFIG):
        return PREFIX_ROOT + "config.yaml"
    return None


def path_from_key(key: str) -> str | None:
    """逻辑键 → 绝对路径；未知类别返回 None。"""
    if key.startswith(PREFIX_DATA):
        return DATA_DIR + "/" + key[len(PREFIX_DATA):]
    if key.startswith(PREFIX_EXT):
        return EXT_DIR + "/" + key[len(PREFIX_EXT):]
    if key == PREFIX_ROOT + "config.yaml":
        return CONFIG
    return None


def is_safe_key(key: str) -> bool:
    """键本身是否安全：不允许空、绝对路径、任何 `..` 段、反斜杠。

    2026-12-14 补：原来只靠 realpath 兜底，`ext/../data/...` 解析后落在
    data 根之内，于是被放行了——而这条路径是客户端指定的，不该被接受。
    校验必须在转换前做，判断键本身，不依赖解析结果。
    """
    if not key or key.startswith("/") or "\\" in key:
        return False
    parts = key.split("/")
    if any(p in ("", ".", "..") for p in parts):
        return False
    return is_in_scope(key)


def is_in_scope(key: str) -> bool:
    return key.startswith(IN_SCOPE_PREFIXES)


def is_sync_key(key: str) -> bool:
    """同步快照/恢复/写入能接受的文件键：唯一入口，fail-closed。

    要求：键本身安全、属于 data/ 或 ext/（root/config.yaml 永不在同步范围）、
    且没有命中同步排除判据（含密钥红线）。快照采集、快照恢复和 PUT /file
    都先过这里，不依赖后续 realpath 兜底来放行原本不该出现的键。
    """
    if not is_safe_key(key):
        return False
    if not (key.startswith(PREFIX_DATA) or key.startswith(PREFIX_EXT)):
        return False
    return not is_excluded(key)


def is_excluded(key: str) -> bool:
    """明确不同步的东西：密钥、备份残留、归档、运行时目录。

    这些不参与同步，与设计文档第二节一致：
      · API Key（secrets.json）——危晓 2026-12-12 裁定：Key 不同步，
        手机端自己填一次，包永不带 key。这条是红线。
      · 目录占位 .gitkeep（不是内容）
      · 手工备份 .bak-* / *.bak
      · 老的聊天归档 _archive/
      · 酒馆自身的自动备份目录 backups/
      · 运行时缓存 _cache/_errors/_storage/_webpack/_uploads
      · 日志 content.log / access.log
    """
    name = key.rsplit("/", 1)[-1]
    lower = name.lower()

    # 红线：酒馆与 App 能确认的密钥文件，文件名大小写不敏感。
    #   secrets.json
    #   memory-enhancement.json（记忆增强扩展的 API Key）
    # 与 App 侧 SyncPaths 的 A 类敏感判据保持同一名单。
    if lower in ("secrets.json", "memory-enhancement.json"):
        return True

    # 2026-12-14 实测后剔除 config.yaml：两端语义不同，同步会破坏启动。
    #   VPS:  listen=true,  basicAuthMode=true,  403 行 17KB，含 password
    #   手机: listen=false, basicAuthMode=false, 169 行
    # 手机端靠 listen=false 由 wrapper 内部起服务，覆盖成容器那份会要求登录、
    # 参数也对不上。用户自己的酒馆设置在 data/settings.json，那个照常同步。
    if key == PREFIX_ROOT + "config.yaml":
        return True

    if lower == ".gitkeep":
        return True

    # 2026-12-14 加：上传落位用的临时文件（server 写的是 <目标>.partial）。
    # 进程被杀或断线时会残留，若扫进清单会被当正常文件、还可能被下发给手机。
    if lower.endswith(".partial"):
        return True

    if lower.endswith(".bak") or ".bak-" in lower or lower.endswith(".tmp"):
        return True

    # 目录名按统一不区分大小写判断（App 侧 Bootstrap/SyncPaths 同样处理）。
    parts = [p.lower() for p in key.split("/")]
    if "backups" in parts:
        # backups/ 下的 secrets_migration_* 属于 A 类敏感文件；整个 backups/
        # 本来就在同步排除里，这一条是显式兜底（即使目录改名或大小写变化）。
        if "backups" in parts[: -1] and lower.startswith("secrets_migration_"):
            return True
        return True
    if "_archive" in parts:
        return True
    if any(p in ("_cache", "_errors", "_storage", "_webpack", "_uploads") for p in parts):
        return True
    if lower in ("content.log", "access.log", "heartbeat.json"):
        return True
    return False
