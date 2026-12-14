#!/usr/bin/env python3
"""启动入口。

    python3 run.py                    # 默认 127.0.0.1:8090
    python3 run.py --port 8090
    python3 run.py --print-token      # 打印令牌，手机首次配对用
    python3 run.py --reset-token      # 换令牌（手机要重新配对）

只用标准库，不需要 pip。
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from stctrl_sync.server import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
