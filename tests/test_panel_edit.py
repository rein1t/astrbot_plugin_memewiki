# -*- coding: utf-8 -*-
"""Group display names and candidate rename (offline)."""
from __future__ import annotations

import asyncio
import tempfile
import time
import unittest
from pathlib import Path

from test_main_regression import Probe


class GroupLabelTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.p = Probe()
        self.p._data_dir = Path(self.tmp.name)
        self.p._community_path = Path(self.tmp.name) / "community.db"
        self.p._user_terms = {}
        self.p._user_terms_groups = {}
        self.p._aliases = {}
        self.p._aliases_groups = {}

    def tearDown(self):
        self.tmp.cleanup()

    def test_set_and_clear_label(self):
        scope = "group:685701674"
        self.p._set_group_label(scope, "摸鱼小群")
        self.assertEqual(self.p._group_label(scope), "摸鱼小群")
        overview = self.p._scope_overview()
        self.assertEqual(overview[scope]["label"], "摸鱼小群")
        self.p._set_group_label(scope, "")
        self.assertEqual(self.p._group_label(scope), "群 685701674")

    def test_label_is_trimmed_and_control_chars_removed(self):
        scope = "group:1"
        self.p._set_group_label(scope, "  a\x00b\n  ")
        self.assertEqual(self.p._group_label(scope), "ab")

    def test_unknown_scope_falls_back_to_numeric_label(self):
        self.assertEqual(self.p._group_label("group:42"), "群 42")
        self.assertEqual(self.p._group_label(""), "全局")


class CandidateRenameTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.p = Probe()
        self.p._data_dir = Path(self.tmp.name)
        self.p._community_path = Path(self.tmp.name) / "community.db"
        conn = self.p._community()
        conn.execute(
            "INSERT INTO candidates(scope, word, count, days, last_day, first_ts, last_ts)"
            " VALUES(?,?,?,?,?,?,?)",
            ("group:1", "旧词", 6, 2, "2026-11-01", 1.0, 2.0),
        )
        conn.execute(
            "INSERT INTO candidates(scope, word, count, days, last_day, first_ts, last_ts)"
            " VALUES(?,?,?,?,?,?,?)",
            ("group:1", "占位", 6, 2, "2026-11-01", 1.0, 2.0),
        )
        conn.commit()
        conn.close()

    def tearDown(self):
        self.tmp.cleanup()

    def test_rename_keeps_counts(self):
        self.assertTrue(self.p._candidate_rename("group:1", "旧词", "新词"))
        conn = self.p._community()
        row = conn.execute(
            "SELECT count FROM candidates WHERE scope=? AND word=?", ("group:1", "新词")
        ).fetchone()
        conn.close()
        self.assertEqual(row["count"], 6)

    def test_rename_conflict_and_missing(self):
        self.assertFalse(self.p._candidate_rename("group:1", "旧词", "占位"))
        self.assertIsNone(self.p._candidate_rename("group:1", "不存在", "新词"))

    def test_rename_to_same_word_is_noop(self):
        self.assertTrue(self.p._candidate_rename("group:1", "旧词", "旧词"))


class PanelEditMarkupTests(unittest.TestCase):
    def test_panel_has_edit_controls_and_group_name(self):
        html = (Path(__file__).resolve().parents[1] / "views" / "slang" / "index.html").read_text(
            encoding="utf-8"
        )
        for token in (
            'id="groupName"',
            'id="groupNameSave"',
            "term-edit",
            "alias-edit",
            "cand-edit",
            "group-name",
            "candidates/save",
            'id="view-groupnames"',
            "loadGroupNames",
            'id="todaySync"',
            'id="arcSummarize"',
            "archive/summarize",
        ):
            self.assertIn(token, html)


if __name__ == "__main__":
    unittest.main()


class GateAndSyncTests(unittest.TestCase):
    def setUp(self):
        self.p = Probe()

    def test_social_phrases_are_never_worth_searching(self):
        for word in ("谢谢你", "求求你了", "求求你惹", "我认", "晚上好", "你好"):
            self.assertFalse(self.p._worth_search(word, word), word)

    def test_today_sync_count_only_counts_today(self):
        self.assertEqual(self.p._sync_today_count(time.time(), 42), 42)
        self.assertEqual(self.p._sync_today_count(time.time() - 86400 * 3, 42), 0)
        self.assertEqual(self.p._sync_today_count(0, 42), 0)
        self.assertEqual(
            self.p._sync_today_count(time.strftime("%Y-%m-%d %H:%M:%S"), 42), 42
        )
        self.assertEqual(
            self.p._sync_today_count(
                time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - 86400 * 3)),
                42,
            ),
            0,
        )


class BatchArchiveSummaryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.p = Probe()
        self.p._archive_summary_state = {
            "running": True, "total": 0, "done": 0, "failed": 0,
            "current": "", "started_at": 0.0, "finished_at": 0.0, "error": "",
        }

    async def test_batch_summary_writes_llm_source_and_progress(self):
        captured = []

        async def fake_summary(term, ref):
            return "来源：贴吧、B 站\n用法：群里用来接梗，遇到离谱操作时发，语气偏调侃。"

        self.p._archive_summary_rows = lambda: [("词一", "原始搜索摘要")]
        self.p._summarize_search = fake_summary
        self.p._archive_put = lambda q, h, s: captured.append((q, h, s)) or True
        await self.p._run_archive_summary()
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][2], "llm")
        self.assertEqual(self.p._archive_summary_state["done"], 1)
        self.assertFalse(self.p._archive_summary_state["running"])

    def test_summary_rows_reads_sqlite_tuples(self):
        with tempfile.TemporaryDirectory() as d:
            self.p._archive_path = Path(d) / "archive.db"
            conn = self.p._archive_conn()
            conn.execute(
                "INSERT INTO archive(term,hint,source,status,created_at,updated_at,hits,searches)"
                " VALUES(?,?,?,?,?,?,?,?)",
                ("词一", "原始搜索摘要" * 4, "search", "ok", 1.0, 1.0, 1, 0),
            )
            conn.commit()
            conn.close()
            rows = self.p._archive_summary_rows()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][0], "词一")
            self.assertTrue(rows[0][1].startswith("原始搜索摘要"))

    async def test_batch_summary_keeps_original_on_failure(self):
        captured = []

        async def empty_summary(term, ref):
            return ""

        self.p._archive_summary_rows = lambda: [("词二", "原始搜索摘要")]
        self.p._summarize_search = empty_summary
        self.p._archive_put = lambda q, h, s: captured.append((q, h, s)) or True
        await self.p._run_archive_summary()
        self.assertEqual(captured, [])
        self.assertEqual(self.p._archive_summary_state["failed"], 1)
