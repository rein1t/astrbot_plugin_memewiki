"""P2：群梗榜（Trie/缓冲/落库/查询）。"""
from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from test_main_regression import Probe


class FakeGroupEvent:
    def __init__(self, gid="123", name="测试群"):
        self._gid = gid
        self._name = name
        self.unified_msg_origin = f"aiocqhttp:GroupMessage:{gid}"

    def get_group_id(self):
        return self._gid

    def get_group_name(self):
        return self._name


def _new_probe(tmp: Path) -> Probe:
    p = Probe()
    p._data_dir = tmp
    p._community_path = tmp / "community.db"
    p._state = {}
    p.config = {"ranking_enable": True}
    p._rank_buffer = {}
    p._group_seen_buffer = {}
    p._metrics = {}
    p._metric_day = Probe._day_str()
    p._trie = None
    p._trie_ready = False
    p._scope_tries = {}
    p._trie_building = set()
    p._stats_flushing = False
    p._titles = {"飞八分钱": "a", "早八": "b"}
    p._slang = {}
    p._user_terms = {}
    p._user_terms_groups = {"g1": {"群梗": {"meaning": "群里的话"}}}
    p._aliases = {}
    p._aliases_groups = {"g1": {"老八": "早八"}}
    p._alias_target = lambda alias, scope="": ({"老八": "早八"}.get(alias) or "")
    return p


class TrieTests(unittest.TestCase):
    def test_longest_non_overlapping_match(self):
        trie = Probe._TermTrie()
        for term in ("飞八分钱", "飞八", "八分"):
            trie.add(term)
        self.assertEqual(trie.match("今天飞八分钱了吗"), ["飞八分钱"])
        self.assertEqual(trie.match("飞八分钱和早八"), ["飞八分钱"])


class RankingBufferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="memewiki-rank-"))
        self.p = _new_probe(self.tmp)
        self.p._trie = self.p._trie_terms_for("g1")[0]
        self.p._trie_ready = True
        self.p._scope_tries["g1"] = self.p._trie_terms_for("g1")[1]

    def tearDown(self):
        import shutil

        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_buffer_counts_known_terms(self):
        self.p._note_group_seen("g1", FakeGroupEvent())
        self.p._buffer_ranking("g1", "今天聊飞八分钱和老八")
        self.p._buffer_ranking("g1", "早八又来了")
        hits = {term: n for (_scope, term, _day), n in self.p._rank_buffer.items()}
        self.assertEqual(hits.get("飞八分钱"), 1)
        self.assertEqual(hits.get("早八"), 2)   # 老八 → 早八，同一词只算一次

    def test_single_alnum_counts_only_when_alone(self):
        self.p._titles = {"6": "a", "飞八分钱": "b", "梗": "c"}
        self.p._titles_cache = None
        self.p._titles_lower_cache = None
        self.p._slang = {"给": "群里的话"}
        self.p._user_terms = {"批": "批话"}
        self.p._trie = None
        self.p._trie_ready = False
        self.p._scope_tries = {}
        self.p._trie = self.p._trie_terms_for("g1")[0]
        self.p._trie_ready = True
        self.p._scope_tries["g1"] = self.p._trie_terms_for("g1")[1]
        self.p._buffer_ranking("g1", "6")
        self.p._buffer_ranking("g1", "我6点下班")
        self.p._buffer_ranking("g1", "这个梗我懂")
        self.p._buffer_ranking("g1", "给 批 飞八分钱")
        hits = {term: n for (_scope, term, _day), n in self.p._rank_buffer.items()}
        self.assertEqual(hits.get("6"), 1)   # 单独发才算
        self.assertNotIn("梗", hits)
        self.assertNotIn("给", hits)
        self.assertNotIn("批", hits)
        self.assertEqual(hits.get("飞八分钱"), 1)

    def test_ranking_rows_hide_non_wiki_terms_keep_single_alnum(self):
        self.p._titles = {"6": "a", "飞八分钱": "b", "梗": "c"}
        self.p._titles_cache = None
        self.p._titles_lower_cache = None
        self.p._community().close()  # 触发建表
        conn = sqlite3.connect(self.p._community_path)
        try:
            with conn:
                for term, hits in (("6", 100), ("梗", 40), ("黑话词", 50), ("飞八分钱", 3)):
                    conn.execute(
                        "INSERT INTO term_daily(scope, term, day, hits) VALUES('g1',?,?,?)",
                        (term, Probe._day_str(), hits),
                    )
                    conn.execute(
                        "INSERT INTO term_meta(scope, term, first_ts, last_ts, total)"
                        " VALUES('g1',?,?,?,?)",
                        (term, 0, 0, hits),
                    )
        finally:
            conn.close()
        rows, total, terms = self.p._ranking_rows("g1", 7)
        self.assertEqual([row["term"] for row in rows], ["6", "飞八分钱"])
        self.assertEqual(total, 103)
        self.assertEqual(terms, 2)

    def test_flush_writes_daily_meta_and_group_seen(self):
        self.p._note_group_seen("g1", FakeGroupEvent())
        self.p._note_group_seen("g1", FakeGroupEvent())
        self.p._buffer_ranking("g1", "飞八分钱")
        self.p._flush_stats_blocking()
        conn = sqlite3.connect(self.p._community_path)
        try:
            daily = conn.execute("SELECT hits FROM term_daily WHERE scope='g1'").fetchall()
            meta = conn.execute("SELECT total FROM term_meta WHERE scope='g1'").fetchall()
            seen = conn.execute("SELECT msg_count FROM group_meta WHERE scope='g1'").fetchone()
        finally:
            conn.close()
        self.assertEqual([row[0] for row in daily], [1])
        self.assertEqual([row[0] for row in meta], [1])
        self.assertEqual(seen[0], 2)

    def test_ranking_rows_and_new_flag(self):
        self.p._note_group_seen("g1", FakeGroupEvent())
        self.p._buffer_ranking("g1", "飞八分钱飞八分钱早八")
        self.p._flush_stats_blocking()
        rows, total, terms = self.p._ranking_rows("g1", 7)
        self.assertEqual(rows[0]["term"], "飞八分钱")
        self.assertEqual(rows[0]["hits"], 1)
        self.assertTrue(rows[0]["new"])
        self.assertEqual(total, 2)
        self.assertEqual(terms, 2)


class SingleDigitTests(unittest.TestCase):
    def test_only_single_digit_is_rejected(self):
        f = Probe._is_single_digit
        self.assertTrue(f("6"))
        self.assertTrue(f(" 6 "))
        self.assertTrue(f("６"))       # 全角
        self.assertFalse(f("66"))
        self.assertFalse(f("666"))
        self.assertFalse(f("六"))
        self.assertFalse(f("v"))
        self.assertFalse(f(""))


class SingleAlnumTests(unittest.TestCase):
    def test_only_single_digit_or_ascii_letter(self):
        f = Probe._is_single_alnum
        self.assertTrue(f("6"))
        self.assertTrue(f(" 6 "))
        self.assertTrue(f("６"))       # 全角数字
        self.assertTrue(f("a"))
        self.assertTrue(f(" Z "))
        self.assertFalse(f("66"))
        self.assertFalse(f("ab"))
        self.assertFalse(f("六"))
        self.assertFalse(f("梗"))
        self.assertFalse(f(""))
        self.assertFalse(f("a6"))


if __name__ == "__main__":
    unittest.main()
