"""选库：条数是第一道主键，条数打平才看正文。

背景（卡 30 第二个问题）：一次「详情还没抓到」的增量重建会产出**同样条数但正文全空**
的词库。如果只看 COUNT(*)，同条数时谁先谁就被选中，查询会静默退化成一堆列表摘要。
这里只在条数打平时引入正文判据，绝不因此挑一个条数更少的库。
"""
from __future__ import annotations

import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from test_main_regression import Probe


def probe_logger():
    """Probe 是在 exec 出来的命名空间里跑的，logger 在那个 globals 里，不是测试模块的。"""
    return Probe._pick_readable_db_path.__globals__["logger"]

MEMES_DDL = (
    "CREATE TABLE memes(title TEXT PRIMARY KEY, slug TEXT, tags TEXT, "
    "usage TEXT, origin TEXT, other TEXT, summary TEXT)"
)


def build_db(path: Path, rows):
    """rows: [(title, usage, origin, summary)]"""
    conn = sqlite3.connect(str(path))
    try:
        conn.execute(MEMES_DDL)
        for title, usage, origin, summary in rows:
            conn.execute(
                "INSERT INTO memes VALUES (?,?,?,?,?,?,?)",
                (title, "slug-" + title, "", usage, origin, "", summary),
            )
        conn.commit()
    finally:
        conn.close()
    return path


def full_rows(prefix, n):
    """每条都带正文：usage/origin/summary 都有内容。"""
    return [(f"{prefix}{i}", u"用法" + str(i), u"来源" + str(i), u"摘要" + str(i)) for i in range(n)]


def empty_rows(prefix, n):
    """条数一样，但正文全空 —— 详情没抓到的增量重建就是这个形状。"""
    return [(f"{prefix}{i}", "", "", "") for i in range(n)]


class DbPickTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-dbpick-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.p = Probe()
        self.p._db_path = self.root / "data" / "memes.db"
        self.p._bundled_db_path = self.root / "plugin" / "data" / "memes.db"
        self.p._db_pick_cache = None
        # _db_warn_at 是类属性（AnnAssign 不被 Probe 装载），这里补上并重置节流。
        type(self.p)._db_warn_at = 0.0
        for path in (self.p._db_path, self.p._bundled_db_path):
            path.parent.mkdir(parents=True, exist_ok=True)

    def test_body_rows_ignores_missing_columns_and_survives_corruption(self):
        partial = self.root / "partial.db"
        conn = sqlite3.connect(str(partial))
        conn.execute("CREATE TABLE memes(title TEXT PRIMARY KEY)")
        conn.execute("INSERT INTO memes VALUES ('甲')")
        conn.commit()
        conn.close()
        self.assertEqual(Probe._db_body_rows(partial), 0, "只有 title 列的旧库没有正文可数")

        broken = self.root / "broken.db"
        broken.write_bytes(b"not a database")
        self.assertEqual(Probe._db_body_rows(broken), -1)
        self.assertEqual(Probe._db_count(broken), -1)

    def test_equal_count_prefers_database_with_more_body(self):
        build_db(self.p._db_path, empty_rows("运行", 4))
        build_db(self.p._bundled_db_path, full_rows("随包", 4))
        self.assertEqual(self.p._db_count(self.p._db_path), 4)
        self.assertEqual(self.p._db_body_rows(self.p._db_path), 0)
        log = probe_logger()
        log.reset_mock()
        picked = self.p._pick_readable_db_path()
        self.assertEqual(picked, self.p._bundled_db_path,
                         "条数打平、正文全空时不能挑那个只剩列表摘要的库")
        self.assertTrue(
            any("正文更全" in str(call) for call in log.warning.call_args_list),
            "换库要留可诊断的 warning",
        )

    def test_equal_count_and_equal_body_keeps_original_candidate(self):
        build_db(self.p._db_path, full_rows("运行", 3))
        build_db(self.p._bundled_db_path, full_rows("随包", 3))
        self.assertEqual(self.p._pick_readable_db_path(), self.p._db_path,
                         "两条都健康时不该无谓换库")

    def test_fewer_rows_never_wins_even_with_fuller_body(self):
        build_db(self.p._db_path, full_rows("运行", 5))
        build_db(self.p._bundled_db_path, full_rows("随包", 4))
        self.assertEqual(self.p._pick_readable_db_path(), self.p._db_path,
                         "条数是第一主键：正文再全也不能让更少的库盖住更全的库")

    def test_broken_runtime_database_loses_to_bundled(self):
        self.p._db_path.write_bytes(b"garbage bytes")
        build_db(self.p._bundled_db_path, full_rows("随包", 2))
        self.assertEqual(self.p._pick_readable_db_path(), self.p._bundled_db_path)

    def test_empty_databases_are_not_usable(self):
        build_db(self.p._db_path, [])
        build_db(self.p._bundled_db_path, [])
        self.assertIsNone(self.p._pick_readable_db_path(),
                          "0 条的空库同样不可用，不能让查询静默变空")

    def test_no_database_at_all_returns_none(self):
        self.p._db_path.unlink(missing_ok=True)
        self.p._bundled_db_path.unlink(missing_ok=True)
        self.assertIsNone(self.p._pick_readable_db_path())

    def test_signature_cache_skips_repeated_pick(self):
        build_db(self.p._db_path, full_rows("运行", 2))
        with mock.patch.object(Probe, "_pick_readable_db_path", autospec=True,
                               return_value=self.p._db_path) as pick:
            self.p._readable_db_path()
            self.p._readable_db_path()
        self.assertEqual(pick.call_count, 1, "签名没变就不该每条消息都重新 COUNT(*)")

        with mock.patch.object(Probe, "_pick_readable_db_path", autospec=True,
                               return_value=self.p._db_path) as pick:
            self.p._db_path.write_bytes(self.p._db_path.read_bytes() + b"\0" * 8)
            self.p._readable_db_path()
        self.assertEqual(pick.call_count, 1, "库文件变了必须重新选库")

    def test_readable_db_path_returns_the_same_path_the_picker_chose(self):
        build_db(self.p._db_path, empty_rows("运行", 2))
        build_db(self.p._bundled_db_path, full_rows("随包", 2))
        chosen = self.p._readable_db_path()
        self.assertEqual(chosen, self.p._bundled_db_path)
        self.assertIsNotNone(self.p._db_pick_cache)
        self.assertEqual(self.p._db_pick_cache[1], chosen)


if __name__ == "__main__":
    unittest.main()
