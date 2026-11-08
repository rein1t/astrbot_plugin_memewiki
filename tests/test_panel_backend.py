"""2.0 面板后端：配置兼容、群设置写入、检索档案分页。"""

import sqlite3
import tempfile
import unittest
import asyncio
from pathlib import Path

from test_main_regression import Probe


class CfgCompatTests(unittest.TestCase):
    def setUp(self):
        self.p = Probe()
        self.p.config = {}

    def test_grouped_value_wins_over_flat_legacy(self):
        self.p.config = {"reply_mode": "text", "basic": {"reply_mode": "image"}}
        self.assertEqual(self.p._cfg("reply_mode"), "image")

    def test_flat_legacy_value_is_fallback_when_group_missing(self):
        self.p.config = {"reply_mode": "text"}
        self.assertEqual(self.p._cfg("reply_mode"), "text")

    def test_migrate_flat_config_moves_nondefault_and_clears_old(self):
        self.p.config = {
            "auto_sync_enable": True,
            "auto_sync_hour": 4,
            "sync": {"auto_sync_enable": False, "auto_sync_hour": 9},
        }
        asyncio.run(self.p._migrate_flat_config())
        self.assertTrue(self.p.config["sync"]["auto_sync_enable"])
        self.assertFalse(self.p.config["auto_sync_enable"])
        self.assertEqual(self.p.config["sync"]["auto_sync_hour"], 9)
        self.assertEqual(self.p.config["auto_sync_hour"], 4)

    def test_grouped_config_is_flattened(self):
        self.p.config = {
            "basic": {"guidance_text": "分组文案", "inject_budget_chars": 1500},
            "community": {"ranking_enable": False},
        }
        self.assertEqual(self.p._cfg("guidance_text"), "分组文案")
        self.assertEqual(self.p._cfg("inject_budget_chars"), 1500)
        self.assertFalse(self.p._cfg("ranking_enable"))
        self.assertEqual(self.p._cfg("missing", 42), 42)

    def test_set_setting_global_and_group(self):
        self.p._state = {}
        self.p._set_setting("", "reply_style", "meme")
        self.assertEqual(self.p._state["reply_style"], "meme")
        self.p._set_setting("g1", "reply_style", "plain")
        self.assertEqual(self.p._state["groups"]["g1"]["reply_style"], "plain")
        self.p._set_setting("g1", "reply_style", None)
        self.assertNotIn("g1", self.p._state["groups"])
        self.p._set_setting("", "reply_style", None)
        self.assertNotIn("reply_style", self.p._state)


class ArchivePageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.p = Probe()
        self.p._archive_path = Path(self.tmp.name) / "search_archive.db"
        conn = self.p._archive_conn()
        with conn:
            for i, term in enumerate(["阿一古", "猫猫", "狗东"]):
                conn.execute(
                    "INSERT INTO archive(term, hint, source, status, created_at, updated_at, hits, searches)"
                    " VALUES(?,?,?,?,?,?,?,?)",
                    (term, f"{term} 的用法", "dict", "ok", 100 + i, 200 + i, i, i),
                )
            conn.execute(
                "INSERT INTO archive(term, hint, source, status, created_at, updated_at, hits, searches)"
                " VALUES(?,?,?,?,?,?,?,?)",
                ("查不到", "", "search", "miss", 300, 300, 0, 4),
            )
        conn.close()

    def tearDown(self):
        self.tmp.cleanup()

    def test_search_total_and_paging(self):
        first = self.p._archive_page("", 1, 2)
        self.assertEqual(first["total"], 4)
        self.assertEqual(len(first["items"]), 2)
        self.assertEqual(first["pages"], 2)
        second = self.p._archive_page("", 2, 2)
        self.assertEqual(second["page"], 2)
        self.assertEqual(len(second["items"]), 2)

    def test_search_matches_term_and_hint(self):
        by_term = self.p._archive_page("猫", 1, 20)
        self.assertEqual([x["term"] for x in by_term["items"]], ["猫猫"])
        by_hint = self.p._archive_page("用法", 1, 20)
        self.assertEqual(by_hint["total"], 3)

    def test_items_include_searches_and_chars(self):
        page = self.p._archive_page("查不到", 1, 20)
        item = page["items"][0]
        self.assertEqual(item["status"], "miss")
        self.assertEqual(item["searches"], 4)
        self.assertEqual(item["chars"], 0)


class SummaryPromptTests(unittest.TestCase):
    def setUp(self):
        self.p = Probe()

    def test_prompt_asks_for_markdown_sections(self):
        prompt = self.p._summary_prompt("如其人", "搜索结果原文")
        self.assertIn("## 来源", prompt)
        self.assertIn("## 用法", prompt)
        self.assertIn("Markdown", prompt)
        self.assertIn("如其人", prompt)

    def test_markdown_summary_with_empty_origin_is_usable(self):
        self.assertTrue(self.p._summary_hint_usable("## 来源\n无\n## 用法\n群里用来调侃。"))


if __name__ == "__main__":
    unittest.main()
