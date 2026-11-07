# -*- coding: utf-8 -*-
"""Group display names and candidate rename (offline)."""
from __future__ import annotations

import tempfile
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
        ):
            self.assertIn(token, html)


if __name__ == "__main__":
    unittest.main()
