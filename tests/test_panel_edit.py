# -*- coding: utf-8 -*-
"""Group display names and panel edit markup (offline)."""
from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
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


class PanelEditMarkupTests(unittest.TestCase):
    def test_panel_has_edit_controls_and_group_name(self):
        html = (Path(__file__).resolve().parents[1] / "views" / "slang" / "index.html").read_text(
            encoding="utf-8"
        )
        for token in (
            "term-edit",
            "alias-edit",
            "group-name",
            'id="view-groupnames"',
            "loadGroupNames",
            'id="todaySync"',
            'id="todayRate"',
            'id="dashMissTop"',
            'id="arcSummarize"',
            'id="arcJump"',
            'id="arcJumpGo"',
            "jumpArchivePage",
            'class="mini arc-upload"',
            'id="arcUploadModal"',
            'id="arcUploadGo"',
            "openArcUpload",
            "mdPreview",
            "审核意见",
            "review_note",
            'class="mini sub-view"',
            'id="subViewModal"',
            "openSubView",
            "archive/summarize",
        ):
            self.assertIn(token, html)
        self.assertLess(html.index('id="arcPrev"'), html.index('<tbody id="arcBody"'))
        self.assertEqual(html.count('id="arcPrev"'), 1)
        self.assertEqual(html.count('id="arcNext"'), 1)
        for suffix in ("", "Bottom"):
            for name in ("arcPrev", "arcNext", "arcPageInfo", "arcJump", "arcJumpGo"):
                self.assertEqual(html.count('id="' + name + suffix + '"'), 1)
        self.assertLess(html.index('<tbody id="arcBody"'), html.index('id="arcPrevBottom"'))
        self.assertNotIn('data-tab="settings"', html)
        self.assertNotIn('id="view-settings"', html)

    @unittest.skipUnless(shutil.which("node"), "Node is required for offline panel interaction tests")
    def test_archive_pager_javascript_interactions(self):
        script = Path(__file__).with_name("test_archive_pager.js")
        result = subprocess.run([shutil.which("node"), str(script)], capture_output=True, text=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("archive pager: 9 scenarios passed", result.stdout)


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

        async def rewrite(term, prompt):
            captured.append((term, prompt))
            return True

        self.p._archive_summary_rows = lambda: [("词一", "原始搜索摘要")]
        self.p._archive_rewrite = rewrite
        await self.p._run_archive_summary("仅保留梗义")
        self.assertEqual(captured, [("词一", "仅保留梗义")])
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

        async def failed_rewrite(term, prompt):
            return False

        self.p._archive_summary_rows = lambda: [("词二", "原始搜索摘要")]
        self.p._archive_rewrite = failed_rewrite
        await self.p._run_archive_summary("仅保留梗义")
        self.assertEqual(captured, [])
        self.assertEqual(self.p._archive_summary_state["failed"], 1)


class GuessProviderSchemaTests(unittest.TestCase):
    def test_guess_provider_is_a_provider_picker(self):
        schema = json.loads(
            (Path(__file__).resolve().parents[1] / "_conf_schema.json").read_text(encoding="utf-8")
        )
        field = schema["game"]["items"]["guess_provider_id"]
        self.assertEqual(field["type"], "string")
        self.assertEqual(field["_special"], "select_provider")
        self.assertEqual(field["default"], "")
