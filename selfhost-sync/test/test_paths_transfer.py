"""paths / transfer 的单元测试。纯标准库，不碰网络也不碰系统。

跑法：python3 -m unittest discover -s test -v
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stctrl_sync import paths, transfer  # noqa: E402
from stctrl_sync.manifest import SyncEntry  # noqa: E402


class PathsTest(unittest.TestCase):
    def test_data_path_becomes_key(self):
        self.assertEqual(
            "data/chats/a.jsonl",
            paths.key_from_path("/opt/tavern/data/default-user/chats/a.jsonl"),
        )

    def test_extension_path_becomes_key(self):
        self.assertEqual(
            "ext/shujuku/index.js",
            paths.key_from_path("/opt/tavern/extensions/shujuku/index.js"),
        )

    def test_config_key(self):
        # 2026-12-14 实测修正：VPS 上它实际在 config/config.yaml
        self.assertEqual(
            "root/config.yaml",
            paths.key_from_path("/opt/tavern/config/config.yaml"),
        )

    def test_secrets_never_synced(self):
        # 红线：API Key 不同步（危晓 2026-12-12 裁定）。
        # 2026-12-14 实测发现 data/secrets.json 被扫进了清单，这里钉死它。
        self.assertTrue(paths.is_excluded("data/secrets.json"))
        self.assertTrue(paths.is_excluded("data/Secrets.json"))

    def test_partial_temp_never_synced(self):
        # 2026-12-14 加：下载/上传落位用的临时文件，断线残留后不能被当正常文件
        self.assertTrue(paths.is_excluded("data/chats/a/msg.jsonl.partial"))
        self.assertFalse(paths.is_excluded("data/chats/a/msg.jsonl"))

    def test_gitkeep_never_synced(self):
        self.assertTrue(paths.is_excluded("ext/shujuku/.gitkeep"))

    def test_config_yaml_never_synced(self):
        # 2026-12-14 实测后剔除：VPS 那份是容器配置（listen=true、basicAuthMode=true、
        # 含 password），手机这份 listen=false。覆盖过去手机端会要求登录、参数对不上。
        self.assertTrue(paths.is_excluded("root/config.yaml"))

    def test_out_of_scope(self):
        self.assertIsNone(paths.key_from_path("/etc/passwd"))
        self.assertIsNone(paths.key_from_path("/opt/tavern/data/other/x"))

    def test_round_trip(self):
        key = "data/worlds/伊瑟利亚3.7.json"
        self.assertEqual(key, paths.key_from_path(paths.path_from_key(key)))

    def test_excluded_bak(self):
        self.assertTrue(paths.is_excluded("data/chats/x/a.jsonl.bak-before-fix"))
        self.assertTrue(paths.is_excluded("data/chats/x/a.jsonl.bak"))
        self.assertFalse(paths.is_excluded("data/chats/x/a.jsonl"))

    def test_excluded_archive_and_backups(self):
        self.assertTrue(paths.is_excluded("data/chats/x/_archive/old.jsonl"))
        self.assertTrue(paths.is_excluded("data/backups/auto.zip"))
        self.assertFalse(paths.is_excluded("data/chats/x/current.jsonl"))

    def test_excluded_runtime(self):
        for k in ("data/_cache/a", "data/_errors/b", "data/_uploads/c"):
            self.assertTrue(paths.is_excluded(k), k)
        self.assertTrue(paths.is_excluded("data/content.log"))

    def test_not_excluded_for_similar_names(self):
        # backups 是目录名才排除，文件名带 backups 不该误伤
        self.assertFalse(paths.is_excluded("data/chats/backups.jsonl"))


class TransferTest(unittest.TestCase):
    def e(self, key, size):
        return SyncEntry(key=key, size=size, mtimeUtc=1)

    def test_small_files_pack_into_one_batch(self):
        entries = [self.e(f"data/f{i}", 1024) for i in range(10)]
        batches = transfer.plan_batches(entries)
        self.assertEqual(1, len(batches))
        self.assertEqual(10, len(batches[0].entries))

    def test_file_count_cap(self):
        entries = [self.e(f"data/f{i}", 1) for i in range(450)]
        batches = transfer.plan_batches(entries)
        self.assertTrue(all(len(b.entries) <= transfer.MAX_BATCH_FILES for b in batches))
        # 每个文件都要出现在某一批里，不丢也不重
        total = sum(len(b.entries) for b in batches)
        self.assertEqual(450, total)

    def test_byte_cap(self):
        big = transfer.MAX_BATCH_BYTES // 4
        entries = [self.e(f"data/f{i}", big) for i in range(8)]
        batches = transfer.plan_batches(entries)
        for b in batches:
            self.assertLessEqual(b.total_bytes, transfer.MAX_BATCH_BYTES)

    def test_oversized_file_gets_its_own_batch(self):
        huge = transfer.MAX_BATCH_BYTES + 1
        entries = [self.e("data/small", 10), self.e("data/huge", huge), self.e("data/small2", 10)]
        batches = transfer.plan_batches(entries)
        huge_batch = next(b for b in batches if any(x.key == "data/huge" for x in b.entries))
        self.assertEqual(1, len(huge_batch.entries), "超大文件不能与别人拼批，否则上限形同虚设")

    def test_empty_input(self):
        self.assertEqual([], transfer.plan_batches([]))

    def test_progress_round_trip(self):
        p = transfer.Progress(direction="pull", batches_total=3, batch_index=1)
        p.mark_done("data/a")
        p.mark_failed("data/b", "timeout")
        back = transfer.Progress.from_dict(p.to_dict())
        self.assertEqual({"data/a"}, back.completed)
        self.assertEqual({"data/b": "timeout"}, back.failed)
        self.assertEqual(1, back.batch_index)


if __name__ == "__main__":
    unittest.main()
