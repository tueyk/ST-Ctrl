"""config 的自检行为。

重点钉住一条：非回环地址必须拒绝启动。
VPS 上 ufw 未启用，这条是唯一防线，不能只写在文档里。
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stctrl_sync import config  # noqa: E402


class LoopbackTest(unittest.TestCase):
    def test_loopback_accepted(self):
        for host in ("127.0.0.1", "127.0.0.5", "::1"):
            self.assertTrue(config.is_loopback(host), host)

    def test_public_rejected(self):
        for host in ("0.0.0.0", "123.206.103.117", "::", "10.0.0.1"):
            self.assertFalse(config.is_loopback(host), host)

    def test_hostname_rejected(self):
        # 主机名解析结果不可预知，一律不放过
        self.assertFalse(config.is_loopback("localhost"))
        self.assertFalse(config.is_loopback("example.com"))

    def test_assert_loopback_exits_on_public(self):
        with self.assertRaises(SystemExit) as ctx:
            config.assert_loopback("0.0.0.0")
        self.assertEqual(2, ctx.exception.code)

    def test_assert_loopback_passes_on_loopback(self):
        # 不抛异常即通过
        config.assert_loopback("127.0.0.1")


if __name__ == "__main__":
    unittest.main()
