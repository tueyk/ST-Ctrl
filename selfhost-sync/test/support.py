"""测试用临时目录工具。

本机 DSH 沙箱的 %TEMP% 下 mkdtemp 再建子目录会被 ACL 拒绝，所以测试临时目录
统一放在代码目录旁的 .tmp-tests/ 下（工作区内，测试类结束时清理）。
"""

import os
import shutil
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE = os.path.join(ROOT, ".tmp-tests")


def make_temp_dir(prefix="stctrl-test-"):
    os.makedirs(BASE, exist_ok=True)
    # 不用 tempfile.mkdtemp：Python 3.14 在 Windows 上会给它创建的目录套一层
    # 受限 ACL，DSH 沙箱里的当前令牌随后无法在该目录下再建子目录。
    path = os.path.join(BASE, prefix + uuid.uuid4().hex[:12])
    os.makedirs(path)
    return path


def cleanup_temp_dir(path):
    shutil.rmtree(path, ignore_errors=True)
    try:
        os.rmdir(BASE)
    except OSError:
        pass
