"""P0：extras 表（出处 / 别名 / 关键词）与老库降级。

覆盖四件事：
1. pack_data 的纯函数在字段缺失、字符串形态下都不抛；
2. 真跑一次 pack CLI，extras 与 memes 行数对齐、meta 计数正确；
3. 运行时 `_extras_enabled` / `_source_of` 读得出、缺表时降级为 `{}`；
4. `_hit_exact` 只认标题 / 别名 / 关键词的完整成员，标签和子串都不算。
"""

import importlib.util
import asyncio
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from test_main_regression import Probe

ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT / "scripts" / "pack_data.py"


def _load_pack_module():
    spec = importlib.util.spec_from_file_location("memewiki_pack_data_test", PACK)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class ExtrasRowTests(unittest.TestCase):
    def setUp(self):
        self.pack = _load_pack_module()

    def test_missing_fields_become_empty_strings_and_empty_json(self):
        row = self.pack._extras_row({}, {})
        self.assertEqual(row, ("", "", "", "", "", "[]", "[]"))

    def test_list_and_string_aliases_both_serialize(self):
        row = self.pack._extras_row(
            {"aliases": ["康神", "kskbl"], "keywords": '["开播", "康神"]'}, {}
        )
        self.assertEqual(json.loads(row[5]), ["康神", "kskbl"])
        self.assertEqual(json.loads(row[6]), ["开播", "康神"])

    def test_plain_string_is_treated_as_single_value(self):
        row = self.pack._extras_row({"aliases": "康神", "keywords": ""}, {})
        self.assertEqual(json.loads(row[5]), ["康神"])
        self.assertEqual(row[6], "[]")

    def test_list_item_is_fallback_but_detail_wins(self):
        row = self.pack._extras_row(
            {"source_video": {"bvid": "BVdetail", "title": "详情标题"}},
            {
                "source_video": {"bvid": "BVlist", "title": "列表标题", "creator_name": "UP"},
                "updated_at": "2026-07-01T00:00:00+08:00",
            },
        )
        self.assertEqual(row[0], "BVdetail")
        self.assertEqual(row[1], "详情标题")
        self.assertEqual(row[2], "UP")
        self.assertEqual(row[4], "2026-07-01T00:00:00+08:00")

    def test_non_dict_source_video_is_ignored(self):
        row = self.pack._extras_row({"source_video": "BV1xx"}, {"source_video": []})
        self.assertEqual(row[0], "")


class PackCliTests(unittest.TestCase):
    def test_pack_writes_extras_aligned_with_memes(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "src"
            (src / "details").mkdir(parents=True)
            items = {
                "items": [
                    {"title": "康神开播了", "slug": "kskbl", "tags": ["主播"]},
                    {"title": "无详情梗", "slug": "no-detail", "tags": []},
                ]
            }
            (src / "items.json").write_text(
                json.dumps(items, ensure_ascii=False), encoding="utf-8"
            )
            detail = {
                "item": {
                    "title": "康神开播了",
                    "content_html": "<p>用法：接一句「开播了」</p>",
                    "source_video": {
                        "bvid": "BV1xx",
                        "title": "视频标题",
                        "creator_name": "UP主",
                        "published_at": "2025-10-01T12:00:00+08:00",
                    },
                    "updated_at": "2026-07-01T00:00:00+08:00",
                    "aliases": ["kskbl", "康神"],
                    "keywords": "开播",
                }
            }
            (src / "details" / "kskbl.json").write_text(
                json.dumps(detail, ensure_ascii=False), encoding="utf-8"
            )
            out = Path(tmp) / "memes.db"
            proc = subprocess.run(
                [sys.executable, str(PACK), "--source", str(src), "--out", str(out)],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

            conn = sqlite3.connect(out)
            try:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM memes").fetchone()[0], 2)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM extras").fetchone()[0], 2)
                row = conn.execute(
                    "SELECT bvid, video_title, creator, published, updated_at, aliases, keywords"
                    " FROM extras WHERE title = ?",
                    ("康神开播了",),
                ).fetchone()
                self.assertEqual(row[:5], ("BV1xx", "视频标题", "UP主",
                                           "2025-10-01T12:00:00+08:00",
                                           "2026-07-01T00:00:00+08:00"))
                self.assertEqual(json.loads(row[5]), ["kskbl", "康神"])
                self.assertEqual(json.loads(row[6]), ["开播"])

                empty = conn.execute(
                    "SELECT bvid, aliases, keywords FROM extras WHERE title = ?",
                    ("无详情梗",),
                ).fetchone()
                self.assertEqual(empty, ("", "[]", "[]"))

                meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
                self.assertEqual(meta["count"], "2")
                self.assertEqual(meta["extras_count"], "1")
            finally:
                conn.close()


class SourceRuntimeTests(unittest.TestCase):
    def _plugin(self, db_path, with_extras=True):
        if with_extras:
            conn = sqlite3.connect(db_path)
            conn.execute(
                "CREATE TABLE extras (title TEXT PRIMARY KEY, bvid TEXT, video_title TEXT,"
                " creator TEXT, published TEXT, updated_at TEXT, aliases TEXT, keywords TEXT)"
            )
            conn.execute(
                "INSERT INTO extras VALUES (?,?,?,?,?,?,?,?)",
                ("康神开播了", "BV1xx", "视频标题", "UP主", "2025-10-01",
                 "2026-07-01", '["kskbl"]', '["开播"]'),
            )
            conn.commit()
            conn.close()
        probe = Probe()
        probe._extras_ok = None
        probe._db = lambda: sqlite3.connect(db_path)
        return probe

    def test_source_of_returns_fields_and_unknown_title_is_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "memes.db"
            probe = self._plugin(db)
            self.assertTrue(probe._extras_enabled())
            self.assertEqual(
                probe._source_of("康神开播了"),
                {
                    "bvid": "BV1xx",
                    "video_title": "视频标题",
                    "creator": "UP主",
                    "published": "2025-10-01",
                    "updated_at": "2026-07-01",
                },
            )
            self.assertEqual(probe._source_of("不存在"), {})
            self.assertEqual(probe._source_of(""), {})

    def test_old_library_without_extras_degrades_without_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "memes.db"
            conn = sqlite3.connect(db)
            conn.execute("CREATE TABLE memes (title TEXT PRIMARY KEY)")
            conn.execute("INSERT INTO memes VALUES ('康神开播了')")
            conn.commit()
            conn.close()
            probe = self._plugin(db, with_extras=False)
            self.assertFalse(probe._extras_enabled())
            self.assertEqual(probe._source_of("康神开播了"), {})

    def test_probe_result_is_cached_until_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "memes.db"
            probe = self._plugin(db)
            self.assertTrue(probe._extras_enabled())
            # 库被换成老库，缓存仍然说 True，直到换库时显式重置。
            conn = sqlite3.connect(db)
            conn.execute("DROP TABLE extras")
            conn.commit()
            conn.close()
            self.assertTrue(probe._extras_enabled())
            probe._extras_ok = None
            self.assertFalse(probe._extras_enabled())


class SearchOnlineMatchTests(unittest.TestCase):
    """strict 预查也要认别名/关键词，否则群里说 kskbl 永远注入不了。"""

    def _run(self, items, query, strict):
        probe = Probe()

        async def fake_api(endpoint, params):
            return {"items": items}

        probe._api_get = fake_api
        probe._is_blocked = lambda title, scope="": False
        seen = {}
        probe._entry_data = lambda item, q, note, extra: seen.update(
            item=item, note=note, extra=extra
        ) or seen
        result = asyncio.run(probe._search_online(query, strict=strict))
        return result, seen

    def test_alias_hit_passes_strict_and_explains_itself(self):
        items = [{"title": "康神开播了", "aliases": ["kskbl"], "keywords": ["开播"]}]
        result, seen = self._run(items, "kskbl", strict=True)
        self.assertIsNotNone(result)
        self.assertEqual(seen["item"]["title"], "康神开播了")
        self.assertIn("是「康神开播了」的别称", seen["note"])

    def test_keyword_hit_passes_strict(self):
        items = [{"title": "康神开播了", "keywords": ["开播"]}]
        result, seen = self._run(items, "开播", strict=True)
        self.assertIsNotNone(result)
        self.assertIn("关键词之一", seen["note"])

    def test_tag_only_hit_is_not_exact(self):
        items = [{"title": "康神开播了", "tags": ["主播"]}]
        result, _ = self._run(items, "主播", strict=True)
        self.assertIsNone(result)

    def test_fuzzy_without_strict_still_falls_back(self):
        items = [{"title": "我真的特别爱你", "tags": ["歌曲"]}]
        result, seen = self._run(items, "今天我真的特别爱你", strict=False)
        self.assertIsNotNone(result)
        self.assertIn("没有同名条目", seen["note"])

    def test_unrelated_items_return_none_in_strict(self):
        items = [{"title": "康神开播了"}]
        result, _ = self._run(items, "今天吃什么", strict=True)
        self.assertIsNone(result)


class HitExactTests(unittest.TestCase):
    item = {
        "title": "康神开播了",
        "aliases": ["kskbl", "康神"],
        "keywords": ["开播", "直播间"],
        "tags": ["主播", "名场面"],
    }

    def test_title_alias_and_keyword_hit(self):
        self.assertTrue(Probe._hit_exact(self.item, "康神开播了"))
        self.assertTrue(Probe._hit_exact(self.item, "kskbl"))
        self.assertTrue(Probe._hit_exact(self.item, "直播间"))

    def test_tag_and_substring_do_not_hit(self):
        self.assertFalse(Probe._hit_exact(self.item, "主播"))
        self.assertFalse(Probe._hit_exact(self.item, "ksk"))
        self.assertFalse(Probe._hit_exact(self.item, "康神开播"))

    def test_broken_and_empty_inputs_do_not_raise(self):
        self.assertFalse(Probe._hit_exact({}, "kskbl"))
        self.assertFalse(Probe._hit_exact({"aliases": "kskbl"}, "kskbl"))
        self.assertFalse(Probe._hit_exact(None, "kskbl"))
        self.assertFalse(Probe._hit_exact(self.item, "   "))


if __name__ == "__main__":
    unittest.main()
