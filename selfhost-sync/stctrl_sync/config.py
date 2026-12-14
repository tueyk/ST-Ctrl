"""配置与启动自检。

绑定地址必须是回环。这条不是文档约定，是硬判据：
VPS 上 ufw 未启用，主机层没有防火墙，绑定地址一旦写成 0.0.0.0 就没有第二道墙。
所以启动前自检，不合格直接退出。
"""

from __future__ import annotations

import ipaddress
import os
import secrets
import sys

DEFAULT_PORT = 8090
DEFAULT_HOST = "127.0.0.1"

# 代码与状态分开放：代码在 /home/ubuntu/stctrl-sync，状态在 stctrl-sync-state。
# 2026-12-14 修：原来状态目录也叫 stctrl-sync，与部署目录撞名，令牌会写进代码目录。
STATE_DIR = os.environ.get("STCTRL_STATE_DIR", os.path.expanduser("~/stctrl-sync-state"))
TOKEN_FILE = os.path.join(STATE_DIR, "token")
BASELINE_FILE = os.path.join(STATE_DIR, "baseline.json")
PROGRESS_FILE = os.path.join(STATE_DIR, "progress.json")


def is_loopback(host: str) -> bool:
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        # 主机名一律不接受：解析结果可能是公网地址，判不了就不放过。
        return False
    return addr.is_loopback


def assert_loopback(host: str) -> None:
    if not is_loopback(host):
        print(
            f"[FATAL] 拒绝启动：绑定地址 {host!r} 不是回环地址。\n"
            f"        本服务只允许监听 127.0.0.1（或 ::1），经 SSH 隧道访问。\n"
            f"        原因：VPS 的 ufw 未启用，绑定到公网等于把存档接口直接暴露。",
            file=sys.stderr,
        )
        sys.exit(2)


def load_or_create_token() -> str:
    os.makedirs(STATE_DIR, mode=0o700, exist_ok=True)
    if os.path.exists(TOKEN_FILE):
        with open(TOKEN_FILE, "r", encoding="utf-8") as f:
            token = f.read().strip()
        if token:
            return token
    token = secrets.token_urlsafe(32)
    # 先以 600 建，再写内容，避免中间态可读
    fd = os.open(TOKEN_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(token + "\n")
    return token


def reset_token() -> str:
    """换一个令牌。手机端要重新配对。"""
    if os.path.exists(TOKEN_FILE):
        os.remove(TOKEN_FILE)
    return load_or_create_token()


def state_dir() -> str:
    return STATE_DIR
