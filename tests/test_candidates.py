"""P3：黑话自动候选（挖词/过滤/累计/采纳/忽略/清理）。"""
from __future__ import annotations

import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from test_main_regression import Probe


def _new_probe(tmp: Path) -> Probe:
    p = Probe()
    p._data_dir = tmp
    p._community_path = tmp / "community.db"
    p._state = {}
    p.config = {"candidate_enable": True}
    p._cand_buffer = {}
    p._rank_buffer = {}
    p._group_seen_buffer = {}
    p._metrics = {}
    p._metric_day = Probe._day_str()
    p._titles = {"妈妈契约": "a", "飞八分钱": "b"}
    p._titles_cache = None
    p._titles_lower_cache = None
    p._slang = {}
    p._user_terms = {}
    p._user_terms_groups = {"g1": {"群梗": {"meaning": "群里的话"}}}
    p._aliases = {}
    p._aliases_groups = {}
    return p


class CandidateTokenTests(unittest.TestCase):
    def test_extract_strips_urls_mentions_and_dedupes(self):
        p = _new_probe(Path(tempfile.mkdtemp(prefix="memewiki-cand-")))
        tokens = p._extract_candidate_tokens(
            "看 https://x.com/a 和 @小明 说 YYDS，YYDS 真的"
        )
        self.assertEqual(tokens.count("yyds"), 1)
        self.assertIn("真的", tokens)
        self.assertNotIn("小明", tokens)
        self.assertNotIn("https", tokens)

    def test_filter_stopword_title_fragment_and_known(self):
        p = _new_probe(Path(tempfile.mkdtemp(prefix="memewiki-cand-")))
        self.assertTrue(p._candidate_filtered("哈哈", "g1"))
        self.assertTrue(p._candidate_filtered("妈妈", "g1"))       # 标题碎片
        self.assertTrue(p._candidate_filtered("群梗", "g1"))       # 已有黑话
        self.assertFalse(p._candidate_filtered("阿伟", "g1"))


class CandidateBufferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="memewiki-cand-"))
        self.p = _new_probe(self.tmp)

    def tearDown(self):
        import shutil

        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_buffer_accumulates_count_and_days(self):
        self.p._buffer_candidates("g1", "今天 阿伟 来了")
        self.p._buffer_candidates("g1", "阿伟 又来了")
        info = self.p._cand_buffer[("g1", "阿伟")]
        self.assertEqual(info["count"], 2)
        self.assertEqual(info["days"], 1)
        info["last_day"] = "2000-01-01"   # 假装上次是前一天
        self.p._buffer_candidates("g1", "阿伟 好")
        info = self.p._cand_buffer[("g1", "阿伟")]
        self.assertEqual(info["count"], 3)
        self.assertEqual(info["days"], 2)

    def test_flush_and_rows_require_count_and_days(self):
        self.p._buffer_candidates("g1", "阿伟")
        info = self.p._cand_buffer[("g1", "阿伟")]
        info.update({"count": 5, "days": 2, "last_day": Probe._day_str()})
        self.p._cand_buffer[("g1", "阿伟")] = info
        self.p._flush_stats_blocking()
        rows = self.p._candidate_rows("g1", min_count=6, min_days=2)
        self.assertEqual(rows, [])
        info = {"count": 6, "days": 2, "last_day": Probe._day_str(), "first_ts": time.time(), "last_ts": time.time()}
        self.p._cand_buffer[("g1", "阿伟")] = info
        self.p._flush_stats_blocking()
        rows = self.p._candidate_rows("g1", min_count=6, min_days=2)
        self.assertEqual([r["word"] for r in rows], ["阿伟"])

    def test_accept_writes_group_term_and_marks_candidate(self):
        now = time.time()
        self.p._cand_buffer[("g1", "阿伟")] = {
            "count": 6, "days": 2, "last_day": Probe._day_str(), "first_ts": now, "last_ts": now
        }
        self.p._flush_stats_blocking()
        ok = self.p._candidate_accept_sync("g1", "阿伟", "群里对某人的称呼", "u1", "群友")
        self.assertTrue(ok)
        self.assertIn("阿伟", self.p._user_terms_groups["g1"])
        self.assertEqual(self.p._candidate_rows("g1", min_count=1, min_days=1), [])
        rows = self.p._candidate_rows("g1", status="accepted", min_count=1, min_days=1)
        self.assertEqual([r["word"] for r in rows], ["阿伟"])

    def test_all_scopes_rows_keep_own_scope_and_ignore_thresholds(self):
        now = time.time()
        self.p._cand_buffer[("g1", "阿伟")] = {
            "count": 1, "days": 1, "last_day": Probe._day_str(), "first_ts": now, "last_ts": now
        }
        self.p._cand_buffer[("g2", "阿强")] = {
            "count": 2, "days": 1, "last_day": Probe._day_str(), "first_ts": now, "last_ts": now
        }
        self.p._flush_stats_blocking()
        rows = self.p._candidate_rows("", "new", 0, 0, 0)
        got = {(r["scope"], r["word"]) for r in rows}
        self.assertEqual(got, {("g1", "阿伟"), ("g2", "阿强")})

    def test_ignore_hides_candidate_and_cleanup_removes_stale(self):
        now = time.time()
        self.p._cand_buffer[("g1", "阿伟")] = {
            "count": 6, "days": 2, "last_day": Probe._day_str(), "first_ts": now, "last_ts": now
        }
        self.p._cand_buffer[("g1", "旧词")] = {
            "count": 6, "days": 2, "last_day": Probe._day_str(), "first_ts": now, "last_ts": now
        }
        self.p._flush_stats_blocking()
        self.assertTrue(self.p._candidate_ignore("g1", "阿伟"))
        words = [r["word"] for r in self.p._candidate_rows("g1", min_count=1, min_days=1)]
        self.assertNotIn("阿伟", words)
        conn = sqlite3.connect(self.p._community_path)
        try:
            with conn:
                conn.execute(
                    "UPDATE candidates SET last_ts = ? WHERE scope='g1' AND word='旧词'",
                    (now - 40 * 86400,),
                )
        finally:
            conn.close()
        self.p._candidate_cleanup(30)
        words = [r["word"] for r in self.p._candidate_rows("g1", min_count=1, min_days=1)]
        self.assertNotIn("旧词", words)
