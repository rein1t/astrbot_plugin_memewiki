"""P2：/梗 一体化检索（精确档、候选打分、序号列表、本地卡片数据）。

覆盖：
1. `_build_term_indexes` 从 extras 建别名/关键词索引，缺 extras 时清空；
2. `_local_exact` 标题 → 本地别名（冲突时用户赢）→ 站上别名 → 关键词 → 黑话；
   标题包含不算精确；
3. `_pick_candidates` 打分、去重、同分短标题优先、最多 5 条；
4. `_pending_pick` 120 秒 TTL、同人覆盖、过期自清；
5. `_pick_data` 的 entry / slang / 缺失三态；
6. `_db_row_data` 带出处与也叫（extras 缺席时降级为空）。
"""

import asyncio
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from test_main_regression import Probe


def _make_db(tmp: Path, with_extras: bool = True) -> Path:
    db = tmp / "memes.db"
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE memes (title TEXT PRIMARY KEY, slug TEXT, tags TEXT,"
        " usage TEXT, origin TEXT, other TEXT, summary TEXT)"
    )
    conn.executemany(
        "INSERT INTO memes VALUES (?,?,?,?,?,?,?)",
        [
            ("康神开播了", "kskbl", "主播、直播", "用法", "出处", "", ""),
            ("开播了", "kbl", "直播", "用法2", "", "", ""),
            ("开播了呀", "kbly", "", "用法3", "", "", ""),
            ("我开播了", "wkbl", "", "", "出处3", "", ""),
            ("别的主播", "bz", "开播", "", "", "", ""),
            ("某某词条", "mm", "主播", "", "", "", ""),
        ],
    )
    if with_extras:
        conn.execute(
            "CREATE TABLE extras (title TEXT PRIMARY KEY, bvid TEXT, video_title TEXT,"
            " creator TEXT, published TEXT, updated_at TEXT, aliases TEXT, keywords TEXT)"
        )
        conn.executemany(
            "INSERT INTO extras VALUES (?,?,?,?,?,?,?,?)",
            [
                ("康神开播了", "BV1xx", "视频标题", "UP主", "2025-10-01",
                 "2026-07-01", '["kskbl", "康神"]', '["康康", "cxy"]'),
                ("开播了", "", "", "", "", "", "[]", "[]"),
            ],
        )
    conn.commit()
    conn.close()
    return db


def _make_probe(tmp: Path, with_extras: bool = True):
    db = _make_db(tmp, with_extras)
    probe = Probe()
    probe._db = lambda: sqlite3.connect(db)
    probe._extras_ok = None
    probe._prefix_cache = None
    probe._titles = []
    probe._aliases = {}
    probe._aliases_groups = {}
    probe._user_terms = {}
    probe._user_terms_groups = {}
    probe._slang = {}
    probe._alias_index = {}
    probe._kw_index = {}
    probe._pending_pick = {}
    probe._cand_online = {}
    return probe, db


class TermIndexTests(unittest.TestCase):
    def test_build_term_indexes_reads_extras(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            try:
                probe._build_term_indexes(conn)
            finally:
                conn.close()
            self.assertEqual(probe._alias_index.get("kskbl"), "康神开播了")
            self.assertEqual(probe._alias_index.get("康神"), "康神开播了")
            self.assertEqual(probe._kw_index.get("康康"), "康神开播了")
            self.assertEqual(probe._kw_index.get("cxy"), "康神开播了")
            self.assertNotIn("康神开播了", probe._alias_index)

    def test_build_term_indexes_clears_without_extras(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp), with_extras=False)
            probe._alias_index = {"旧": "条目"}
            probe._kw_index = {"旧": "条目"}
            conn = sqlite3.connect(db)
            try:
                probe._build_term_indexes(conn)
            finally:
                conn.close()
            self.assertEqual(probe._alias_index, {})
            self.assertEqual(probe._kw_index, {})

    def test_local_exact_order_and_title_contains_is_not_exact(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            try:
                probe._build_term_indexes(conn)
            finally:
                conn.close()
            self.assertEqual(probe._local_exact("康神开播了")["reason"], "标题")
            self.assertEqual(probe._local_exact("kskbl")["title"], "康神开播了")
            self.assertEqual(probe._local_exact("kskbl")["reason"], "站上别名")
            self.assertEqual(probe._local_exact("康康")["reason"], "关键词")
            # 「康神」「开播」只是标题片段，不算精确命中
            self.assertIsNone(probe._local_exact("康神开播"))
            self.assertIsNone(probe._local_exact("开播"))

    def test_local_alias_wins_over_upstream(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            try:
                probe._build_term_indexes(conn)
            finally:
                conn.close()
            probe._aliases = {"kskbl": {"target": "开播了"}}
            hit = probe._local_exact("kskbl")
            self.assertEqual(hit["title"], "开播了")
            self.assertEqual(hit["reason"], "本地别名")

    def test_slang_tables_are_last(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp), with_extras=False)
            probe._user_terms = {"黑话词": {"meaning": "群里的意思"}}
            hit = probe._local_exact("黑话词")
            self.assertEqual(hit["kind"], "slang")
            self.assertEqual(hit["reason"], "黑话")


class PickCandidateTests(unittest.TestCase):
    def test_scores_order_and_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            try:
                probe._build_term_indexes(conn)
            finally:
                conn.close()
            items = probe._pick_candidates("开播")
            self.assertLessEqual(len(items), 5)
            self.assertEqual(items[0]["title"], "开播了")
            self.assertEqual(items[0]["score"], 100)
            scores = [item["score"] for item in items]
            self.assertEqual(scores, sorted(scores, reverse=True))
            self.assertIn("我开播了", [item["title"] for item in items])
            self.assertNotIn("开播", [item["title"] for item in items])

    def test_tag_only_match_scores_40(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            try:
                probe._build_term_indexes(conn)
            finally:
                conn.close()
            items = probe._pick_candidates("主播")
            by_title = {item["title"]: item for item in items}
            self.assertEqual(by_title["某某词条"]["reason"], "标签包含")
            self.assertEqual(by_title["某某词条"]["score"], 40)
            self.assertEqual(by_title["康神开播了"]["score"], 40)
            alias_items = probe._pick_candidates("skb")
            alias_by_title = {item["title"]: item for item in alias_items}
            self.assertEqual(alias_by_title["康神开播了"]["reason"], "站上别名")
            self.assertEqual(alias_by_title["康神开播了"]["score"], 70)
            prefix_items = probe._pick_candidates("康神")
            self.assertEqual(prefix_items[0]["reason"], "标题前缀")
            self.assertEqual(prefix_items[0]["score"], 100)

    def test_short_query_returns_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            self.assertEqual(probe._pick_candidates("开"), [])

    def test_dedupe_same_title(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            try:
                probe._build_term_indexes(conn)
            finally:
                conn.close()
            items = probe._pick_candidates("开播了")
            titles = [item["title"] for item in items]
            self.assertEqual(len(titles), len(set(titles)))


class PendingPickTests(unittest.TestCase):
    def test_put_get_overwrite_and_expire(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            first = [{"title": "A", "reason": "标题前缀", "kind": "entry", "score": 100}]
            second = [{"title": "B", "reason": "标题包含", "kind": "entry", "score": 80}]
            probe._pending_pick_put("g1", "u1", first)
            self.assertEqual(probe._pending_pick_get("g1", "u1"), first)
            probe._pending_pick_put("g1", "u1", second)
            self.assertEqual(probe._pending_pick_get("g1", "u1"), second)
            probe._pending_pick[("g1", "u1")] = (time.time() - 1, first)
            self.assertIsNone(probe._pending_pick_get("g1", "u1"))
            self.assertNotIn(("g1", "u1"), probe._pending_pick)

    def test_other_scope_or_user_is_isolated(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            items = [{"title": "A", "reason": "标题前缀", "kind": "entry", "score": 100}]
            probe._pending_pick_put("g1", "u1", items)
            self.assertIsNone(probe._pending_pick_get("g2", "u1"))
            self.assertIsNone(probe._pending_pick_get("g1", "u2"))


class PickDataTests(unittest.TestCase):
    def test_entry_data_has_source_and_aliases(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            data = probe._pick_data({"kind": "entry", "title": "康神开播了"}, "")
            self.assertEqual(data["title"], "康神开播了")
            self.assertEqual(data["source"]["bvid"], "BV1xx")
            self.assertEqual(data["aliases"], ["kskbl", "康神"])
            self.assertEqual(data["keywords"], ["康康", "cxy"])
            self.assertEqual(data["tags"], ["主播", "直播"])

    def test_slang_data_comes_from_user_terms(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            probe._user_terms = {"黑话词": {"meaning": "意思", "author": "1", "author_name": "甲"}}
            data = probe._pick_data({"kind": "slang", "title": "黑话词"}, "")
            self.assertEqual(data["title"], "黑话词")
            self.assertTrue(data["custom"].startswith("群内黑话"))
            self.assertEqual(data["usage"], "意思")

    def test_missing_title_returns_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            self.assertIsNone(probe._pick_data({"kind": "entry", "title": "不存在"}, ""))


class DbRowDataTests(unittest.TestCase):
    def test_row_data_enriches_from_extras(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            data = probe._db_row_data(
                ("康神开播了", "kskbl", "主播、直播", "用法", "出处", "", "")
            )
            self.assertEqual(data["source"]["bvid"], "BV1xx")
            self.assertEqual(data["aliases"], ["kskbl", "康神"])
            self.assertEqual(data["keywords"], ["康康", "cxy"])

    def test_row_data_degrades_without_extras(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp), with_extras=False)
            data = probe._db_row_data(("康神开播了", "kskbl", "", "", "", "", ""))
            self.assertEqual(data["source"], {})
            self.assertEqual(data["aliases"], [])
            self.assertEqual(data["keywords"], [])

    def test_bad_json_in_extras_is_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            try:
                conn.execute("UPDATE extras SET aliases = '{not json' WHERE title = ?",
                             ("康神开播了",))
                conn.commit()
            finally:
                conn.close()
            data = probe._db_row_data(
                ("康神开播了", "kskbl", "", "", "", "", "")
            )
            self.assertEqual(data["aliases"], [])


class KeywordPickListTests(unittest.TestCase):
    def test_many_contains_becomes_list_with_keyword_first(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            data = {
                "title": "康神开播了", "tags": [], "usage": "", "origin": "",
                "other": "", "note": "",
            }
            rows = probe._keyword_pick_list("开播", "", data)
            self.assertIsNotNone(rows)
            self.assertEqual(rows[0]["title"], "康神开播了")
            self.assertEqual(rows[0]["reason"], "关键词")
            self.assertGreaterEqual(len(rows), 3)
            self.assertIs(probe._pick_data(rows[0], ""), data)

    def test_few_others_stays_single_card(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            data = {"title": "康神开播了"}
            self.assertIsNone(probe._keyword_pick_list("kskbl", "", data))


class FakeImageResult:
    def __init__(self, path, sent):
        self.parts = [("image", path)]
        self._sent = sent

    def message(self, text):
        self.parts.append(("text", text))
        self._sent.append(("image_text", text))
        return self


class FakeEvent:
    def __init__(self, message: str = "", uid: str = "u1", gid: str = ""):
        self.sent = []
        self.message_str = message
        self.unified_msg_origin = (
            f"aiocqhttp:GroupMessage:{gid}" if gid else f"aiocqhttp:FriendMessage:{uid}"
        )
        self._gid = gid
        self._uid = uid

    def get_group_id(self):
        return self._gid

    def get_sender_id(self):
        return self._uid

    def get_sender_name(self):
        return "小明"

    def plain_result(self, text):
        self.sent.append(("text", text))
        return ("text", text)

    def image_result(self, path):
        self.sent.append(("image", path))
        return FakeImageResult(path, self.sent)


class EntryReplyTests(unittest.TestCase):
    def test_text_mode_yields_text(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            probe._cfg = lambda key, default=None: "text"
            data = probe._pick_data({"kind": "entry", "title": "康神开播了"}, "")

            async def collect():
                return [item async for item in probe._entry_reply(FakeEvent(), data)]

            results = asyncio.run(collect())
            self.assertEqual(results[0][0], "text")
            self.assertIn("康神开播了", results[0][1])

    def test_image_mode_appends_video_link_same_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            probe, _ = _make_probe(Path(tmp))
            probe._cards_dir = Path(tmp) / "cards"
            probe._cfg = lambda key, default=None: "image" if key == "reply_mode" else default
            data = probe._pick_data({"kind": "entry", "title": "康神开播了"}, "")
            data["source"] = {
                "bvid": "BV1xx411c7mD",
                "creator": "UP主",
                "published": "2025-10-03T12:00:00+08:00",
            }
            event = FakeEvent()

            async def collect():
                return [item async for item in probe._entry_reply(event, data)]

            results = asyncio.run(collect())
            self.assertEqual(results[0].parts[0][0], "image")
            self.assertEqual(results[0].parts[1][0], "text")
            self.assertIn("https://www.bilibili.com/video/BV1xx411c7mD", results[0].parts[1][1])


class SingleDigitLookupTests(unittest.TestCase):
    def test_meme_command_looks_up_single_digit(self):
        """「/梗 6」要像普通词一样查，不能再说「单个数字不算梗」。"""
        with tempfile.TemporaryDirectory() as tmp:
            probe, db = _make_probe(Path(tmp))
            conn = sqlite3.connect(db)
            with conn:
                conn.execute(
                    "INSERT INTO memes VALUES ('6','six','数字','单独发 6 表示无语','出处', '', '')"
                )
            conn.close()
            probe._guess = {}
            probe._cfg = lambda key, default=None: (
                "text" if key == "reply_mode" else default
            )
            probe._archive_put = lambda *args, **kwargs: None
            event = FakeEvent(message="/梗 6", uid="u1")

            async def collect():
                return [item async for item in probe.meme_cmd(event, term="6")]

            results = asyncio.run(collect())
            texts = [item[1] for item in results if item[0] == "text"]
            self.assertTrue(texts)
            self.assertIn("6", texts[0])
            self.assertNotIn("单个数字不算梗", texts[0])


if __name__ == "__main__":
    unittest.main()
