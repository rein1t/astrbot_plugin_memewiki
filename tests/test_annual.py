"""P6：年度梗报告（数据聚合、空数据、档案迁移）。"""
from __future__ import annotations

import sqlite3
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path

from test_main_regression import Probe


def _new_probe(tmp: Path) -> Probe:
    p = Probe()
    p._data_dir = tmp
    p._community_path = tmp / "community.db"
    p._archive_path = tmp / "search_archive.db"
    p._blocked_cache = {}
    p._state = {}
    p._titles = set()
    p._titles_cache = None
    p._titles_lower_cache = None
    p.config = {"ranking_enable": True, "blocklist_enable": True, "archive_enable": True}
    p._metrics = {}
    p._metric_day = Probe._day_str()
    return p


def _ts(y: int, m: int, d: int) -> float:
    return datetime(y, m, d).timestamp()


def _seed(p: Probe) -> None:
    conn = p._community()
    try:
        conn.executemany(
            "INSERT INTO term_daily (scope, term, day, hits) VALUES (?, ?, ?, ?)",
            [
                ("g1", "梗A", "2025-03-01", 3),
                ("g1", "梗A", "2025-04-01", 2),
                ("g1", "梗B", "2025-05-01", 1),
                ("g2", "别群", "2025-03-01", 9),
            ],
        )
        conn.executemany(
            "INSERT INTO term_meta (scope, term, first_ts, last_ts, total) VALUES (?, ?, ?, ?, ?)",
            [
                ("g1", "梗A", _ts(2025, 3, 1), _ts(2025, 4, 1), 5),
                ("g1", "梗B", _ts(2025, 5, 1), _ts(2025, 5, 1), 1),
                ("g1", "梗C", _ts(2024, 12, 1), _ts(2025, 1, 1), 8),
            ],
        )
        conn.execute(
            "INSERT INTO group_meta (scope, label, first_seen, last_seen, msg_count)"
            " VALUES (?, ?, ?, ?, ?)",
            ("g1", "测试群", _ts(2025, 1, 1), _ts(2025, 12, 31), 123),
        )
        conn.commit()
    finally:
        conn.close()

    aconn = p._archive_conn()
    try:
        aconn.execute(
            "INSERT INTO archive (term, hint, source, status, created_at, updated_at, hits, searches)"
            " VALUES (?, '', 'search', 'miss', ?, ?, 0, ?)",
            ("没查到的词", _ts(2025, 6, 1), _ts(2025, 6, 1), 7),
        )
        aconn.execute(
            "INSERT INTO archive (term, hint, source, status, created_at, updated_at, hits, searches)"
            " VALUES (?, '', 'search', 'miss', ?, ?, 0, ?)",
            ("第二问", _ts(2025, 7, 1), _ts(2025, 7, 1), 2),
        )
        aconn.commit()
    finally:
        aconn.close()


class AnnualDataTests(unittest.TestCase):
    def test_aggregate_by_scope_and_year(self):
        with tempfile.TemporaryDirectory() as td:
            p = _new_probe(Path(td))
            _seed(p)
            data = p._annual_data("g1", 2025)
            self.assertEqual(data["label"], "测试群")
            self.assertEqual(data["mentions"], 6)
            self.assertEqual(data["terms"], 2)
            self.assertEqual(data["msg_count"], 123)
            self.assertEqual([x["term"] for x in data["ranking"]], ["梗A", "梗B"])
            self.assertEqual([x["term"] for x in data["new_terms"]], ["梗A", "梗B"])
            self.assertEqual(data["months"][2], 3)  # 3 月
            self.assertEqual(data["months"][3], 2)  # 4 月
            self.assertEqual(data["months"][4], 1)  # 5 月
            self.assertEqual([x["term"] for x in data["misses"]], ["没查到的词", "第二问"])

    def test_empty_scope(self):
        with tempfile.TemporaryDirectory() as td:
            p = _new_probe(Path(td))
            data = p._annual_data("nobody", 2025)
            self.assertEqual(data["mentions"], 0)
            self.assertEqual(data["ranking"], [])
            self.assertIn("还没捕捉到梗", p._annual_summary("nobody", 2025))

    def test_summary_contains_sections(self):
        with tempfile.TemporaryDirectory() as td:
            p = _new_probe(Path(td))
            _seed(p)
            text = p._annual_summary("g1", 2025)
            self.assertIn("测试群 · 2025 年度梗报告", text)
            self.assertIn("全年提到梗 6 次", text)
            self.assertIn("最常出现：梗A（5 次）", text)
            self.assertIn("年度新梗：梗A、梗B", text)
            self.assertIn("最想问没查到：没查到的词、第二问", text)

    def test_archive_searches_migration_idempotent(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "search_archive.db"
            conn = sqlite3.connect(path)
            conn.execute(
                "CREATE TABLE archive (term TEXT PRIMARY KEY, hint TEXT NOT NULL DEFAULT '',"
                " source TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'ok',"
                " created_at REAL NOT NULL, updated_at REAL NOT NULL,"
                " hits INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute(
                "INSERT INTO archive VALUES ('老词', '', 'search', 'miss', 1, 1, 0)"
            )
            conn.commit()
            conn.close()

            p = _new_probe(Path(td))
            p._archive_path = path
            for _ in range(2):
                c = p._archive_conn()
                try:
                    cols = {r[1] for r in c.execute("PRAGMA table_info(archive)")}
                    self.assertIn("searches", cols)
                finally:
                    c.close()
            c = sqlite3.connect(path)
            try:
                row = c.execute("SELECT searches FROM archive WHERE term='老词'").fetchone()
                self.assertEqual(row[0], 0)
            finally:
                c.close()


if __name__ == "__main__":
    unittest.main()
