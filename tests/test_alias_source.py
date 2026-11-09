"""P1：出处可见（卡片 / 注入 / 梗龄）与别名体系（对象化 / 对账）。

覆盖：
1. `_alias_entry` 兼容 v1 字符串与 v2 对象，坏值不抛；
2. `_alias_target` 群覆盖 → 全局兜底，`_effective_aliases` 是扁平视图；
3. aliases.json 读写往返（v1 读入、v2 写回）；
4. `_reconcile_aliases` 删「站上已有 / 本身是标题」，标 / 清 stale，无 extras 时跳过；
5. `_age_label` 四态、`_entry_text` 的梗龄与出处视频行；
6. `_source_from_item` 字段映射、`_render_card` 带出处也能出图。
"""

import json
import sqlite3
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from test_main_regression import Probe


class AliasEntryTests(unittest.TestCase):
    def test_v1_string_becomes_target(self):
        self.assertEqual(Probe._alias_entry("康神开播了"), {"target": "康神开播了"})

    def test_v2_object_keeps_metadata(self):
        entry = Probe._alias_entry(
            {"target": " 康神开播了 ", "author": "u1", "ts": 123, "stale": True}
        )
        self.assertEqual(entry["target"], "康神开播了")
        self.assertEqual(entry["author"], "u1")
        self.assertTrue(entry["stale"])

    def test_empty_and_broken_values_are_empty(self):
        for value in ("", "   ", None, 0, [], {}, {"author": "u1"}, {"target": ""}):
            self.assertEqual(Probe._alias_entry(value), {}, value)


class AliasTargetTests(unittest.TestCase):
    def setUp(self):
        self.p = Probe()
        self.p._aliases = {
            "康神": {"target": "康神开播了"},
            "kskbl": "康神开播了",
        }
        self.p._aliases_groups = {
            "group:1": {"主播": {"target": "康神开播了", "author": "u1"}},
        }

    def test_global_and_v1_string(self):
        self.assertEqual(self.p._alias_target("康神"), "康神开播了")
        self.assertEqual(self.p._alias_target("kskbl"), "康神开播了")
        self.assertEqual(self.p._alias_target("没这个"), "")

    def test_group_wins_then_falls_back_to_global(self):
        self.assertEqual(self.p._alias_target("主播", "group:1"), "康神开播了")
        self.assertEqual(self.p._alias_target("康神", "group:1"), "康神开播了")
        self.assertEqual(self.p._alias_target("主播", "group:2"), "")

    def test_explicit_bucket_ignores_scope(self):
        bucket = {"x": {"target": "y"}}
        self.assertEqual(self.p._alias_target("x", "group:1", bucket=bucket), "y")

    def test_effective_aliases_is_flat_and_group_overrides(self):
        view = self.p._effective_aliases("group:1")
        self.assertEqual(view["康神"], "康神开播了")
        self.assertEqual(view["主播"], "康神开播了")
        self.assertNotIn("x", view)


class AliasStorageTests(unittest.TestCase):
    def _plugin(self, tmp):
        p = Probe()
        p._aliases_path = Path(tmp) / "aliases.json"
        p._aliases = {}
        p._aliases_groups = {}
        p._backup_previous = lambda path: None
        p._ensure_v1_backup = lambda path: None
        return p

    def test_v1_flat_file_loads_as_objects(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._plugin(tmp)
            p._aliases_path.write_text(
                json.dumps({"kskbl": "康神开播了"}, ensure_ascii=False), encoding="utf-8"
            )
            loaded = p._load_aliases()
            self.assertEqual(loaded, {"kskbl": {"target": "康神开播了"}})
            self.assertEqual(p._aliases_groups, {})

    def test_v2_file_keeps_groups_and_drops_self_alias(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._plugin(tmp)
            p._aliases_path.write_text(
                json.dumps(
                    {
                        "version": 2,
                        "global": {"康神": {"target": "康神开播了"}, "自指": "自指"},
                        "groups": {"group:1": {"主播": {"target": "康神开播了"}}},
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            loaded = p._load_aliases()
            self.assertEqual(loaded, {"康神": {"target": "康神开播了"}})
            self.assertNotIn("自指", loaded)
            self.assertEqual(
                p._aliases_groups["group:1"]["主播"]["target"], "康神开播了"
            )

    def test_save_writes_objects_and_round_trips(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._plugin(tmp)
            p._aliases = {"康神": {"target": "康神开播了", "author": "u1", "ts": 1}}
            p._aliases_groups = {"group:1": {"主播": {"target": "康神开播了"}}}
            p._save_aliases()
            raw = json.loads(p._aliases_path.read_text(encoding="utf-8"))
            self.assertEqual(raw["global"]["康神"]["target"], "康神开播了")
            self.assertEqual(raw["groups"]["group:1"]["主播"]["target"], "康神开播了")
            p._aliases = {}
            p._aliases_groups = {}
            loaded = p._load_aliases()
            self.assertEqual(loaded["康神"]["author"], "u1")

    def test_broken_json_degrades_to_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._plugin(tmp)
            p._aliases_path.write_text("{not json", encoding="utf-8")
            self.assertEqual(p._load_aliases(), {})


class ReconcileTests(unittest.TestCase):
    def _plugin(self, tmp, with_extras=True):
        db = Path(tmp) / "memes.db"
        conn = sqlite3.connect(db)
        try:
            conn.execute("CREATE TABLE memes (title TEXT PRIMARY KEY)")
            conn.executemany(
                "INSERT INTO memes VALUES (?)", [("康神开播了",), ("别的梗",)]
            )
            if with_extras:
                conn.execute(
                    "CREATE TABLE extras (title TEXT PRIMARY KEY, aliases TEXT)"
                )
                conn.execute(
                    "INSERT INTO extras VALUES (?, ?)",
                    ("康神开播了", json.dumps(["kskbl", "康神"], ensure_ascii=False)),
                )
            conn.commit()
        finally:
            conn.close()

        p = Probe()
        p._aliases_path = Path(tmp) / "aliases.json"
        p._aliases = {}
        p._aliases_groups = {}
        p._aliases_lock = None
        p._state = {}
        p._extras_ok = None
        p._db = lambda: sqlite3.connect(db)
        p._all_titles = lambda: ["康神开播了", "别的梗"]
        p._invalidate_term_cache = lambda name="": None
        p._save_state = lambda: None
        p._backup_previous = lambda path: None
        p._ensure_v1_backup = lambda path: None
        return p

    def test_without_extras_skips_and_keeps_everything(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._plugin(tmp, with_extras=False)
            p._aliases = {"自定义": {"target": "康神开播了"}}
            rec = p._reconcile_aliases()
            self.assertEqual(rec["skipped"], "no_extras")
            self.assertEqual(rec["removed"], 0)
            self.assertEqual(p._aliases["自定义"]["target"], "康神开播了")

    def test_removes_upstream_and_title_aliases_and_marks_stale(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._plugin(tmp)
            p._aliases = {
                "kskbl": {"target": "别的梗"},          # 站上已有 → 删
                "康神开播了": {"target": "别的梗"},      # 本身是标题 → 删
                "主播": {"target": "别的梗"},            # 保留
                "老梗": {"target": "已下架的词"},        # 目标没了 → stale
                "恢复": {"target": "别的梗", "stale": True},  # 目标回来了 → 清 stale
            }
            rec = p._reconcile_aliases()
            self.assertEqual(rec["skipped"], "")
            self.assertEqual(rec["removed"], 2)
            self.assertEqual(rec["stale"], 1)
            self.assertNotIn("kskbl", p._aliases)
            self.assertNotIn("康神开播了", p._aliases)
            self.assertEqual(p._aliases["主播"]["target"], "别的梗")
            self.assertTrue(p._aliases["老梗"]["stale"])
            self.assertNotIn("stale", p._aliases["恢复"])
            saved = json.loads(p._aliases_path.read_text(encoding="utf-8"))
            self.assertNotIn("kskbl", saved["global"])
            self.assertIn("alias_reconcile", p._state)
            self.assertEqual(p._state["alias_reconcile"]["removed"], 2)

    def test_clean_run_saves_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._plugin(tmp)
            p._aliases = {"主播": {"target": "别的梗"}}
            rec = p._reconcile_aliases()
            self.assertEqual((rec["removed"], rec["stale"]), (0, 0))
            self.assertFalse(p._aliases_path.exists())


class AgeLabelTests(unittest.TestCase):
    def test_current_year_month(self):
        year = datetime.now().year
        self.assertEqual(Probe._age_label(f"{year}-03-09T00:00:00"), "这是今年 3 月的梗")

    def test_older_year(self):
        self.assertEqual(
            Probe._age_label("2019-05-02T10:00:00+08:00"),
            "这是 2019 年的梗，别当新梗说",
        )

    def test_future_and_broken_are_empty(self):
        future = datetime.now().year + 1
        self.assertEqual(Probe._age_label(f"{future}-01-01"), "")
        self.assertEqual(Probe._age_label(""), "")
        self.assertEqual(Probe._age_label("不是日期"), "")
        self.assertEqual(Probe._age_label(None), "")


class EntryTextTests(unittest.TestCase):
    def _data(self):
        return {
            "title": "康神开播了",
            "note": "",
            "tags": ["主播"],
            "usage": "接一句「开播了」",
            "origin": "某次直播",
            "other": "",
            "extra": [],
            "custom": False,
            "slug": "kskbl",
            "source": {
                "bvid": "BV1xx",
                "video_title": "视频标题",
                "creator": "UP主",
                "published": "2019-05-02T10:00:00+08:00",
                "updated_at": "2026-07-01",
            },
        }

    def test_llm_text_has_age_and_source_video(self):
        p = Probe()
        text = p._entry_text(self._data(), for_llm=True)
        self.assertIn("这是 2019 年的梗", text)
        self.assertIn("【出处视频（仅用于理解，别照搬）】", text)
        self.assertIn("https://www.bilibili.com/video/BV1xx", text)
        self.assertIn("UP主 UP主", text)

    def test_plain_text_has_video_but_no_age(self):
        p = Probe()
        text = p._entry_text(self._data(), for_llm=False)
        self.assertNotIn("这是 2019 年的梗", text)
        self.assertIn("【出处视频】https://www.bilibili.com/video/BV1xx", text)

    def test_missing_source_is_silent(self):
        p = Probe()
        data = self._data()
        data["source"] = {}
        text = p._entry_text(data, for_llm=True)
        self.assertNotIn("出处视频", text)
        self.assertNotIn("今年", text)

    def test_show_source_off_hides_age_and_video(self):
        p = Probe()
        p._cfg = lambda key, default=None: False
        text = p._entry_text(self._data(), for_llm=True)
        self.assertNotIn("2019 年的梗", text)
        self.assertNotIn("出处视频", text)
        text = p._entry_text(self._data(), for_llm=False)
        self.assertNotIn("出处视频", text)


class SourceFromItemTests(unittest.TestCase):
    def test_maps_source_video_fields(self):
        item = {
            "source_video": {
                "bvid": "BV1xx",
                "title": "视频标题",
                "creator_name": "UP主",
                "published_at": "2025-10-01T12:00:00+08:00",
            },
            "updated_at": "2026-07-01T00:00:00+08:00",
        }
        self.assertEqual(
            Probe._source_from_item(item),
            {
                "bvid": "BV1xx",
                "video_title": "视频标题",
                "creator": "UP主",
                "published": "2025-10-01T12:00:00+08:00",
                "updated_at": "2026-07-01T00:00:00+08:00",
            },
        )

    def test_no_bvid_or_broken_value_is_empty(self):
        self.assertEqual(Probe._source_from_item({}), {})
        self.assertEqual(Probe._source_from_item({"source_video": "BV1xx"}), {})
        self.assertEqual(Probe._source_from_item(None), {})


class RenderCardTests(unittest.TestCase):
    def test_card_with_source_and_alias_still_renders(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Probe()
            p._cards_dir = Path(tmp) / "cards"
            data = {
                "title": "康神开播了",
                "note": "",
                "tags": ["主播", "名场面"],
                "usage": "接一句「开播了」",
                "origin": "某次直播",
                "extra": ["别的梗"],
                "custom": False,
                "slug": "kskbl",
                "aliases": ["kskbl", "康神", "康神开播了"],
                "keywords": ["开播", "直播间"],
                "source": {
                    "bvid": "BV1xx",
                    "creator": "UP主",
                    "published": "2019-05-02T10:00:00+08:00",
                },
            }
            path = p._render_card(data)
            self.assertTrue(path.exists())
            self.assertGreater(path.stat().st_size, 1000)
            self.assertEqual(path.parent, p._cards_dir)

    def test_card_without_source_still_renders(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Probe()
            p._cards_dir = Path(tmp) / "cards"
            data = {
                "title": "无出处梗",
                "note": "",
                "tags": [],
                "usage": "",
                "origin": "",
                "extra": [],
                "custom": False,
                "slug": "",
                "aliases": [],
                "keywords": [],
                "source": {},
            }
            path = p._render_card(data)
            self.assertTrue(path.exists())


class _AliasEvent:
    """最小事件桩：只够 alias_cmd 判 scope 和取文案。"""

    def __init__(self, message_str: str, group_id: str = ""):
        self.message_str = message_str
        self.unified_msg_origin = f"test:GroupMessage:{group_id}" if group_id else "test:PrivateMessage:1"
        self._gid = group_id

    def get_group_id(self):
        return self._gid

    def plain_result(self, text):
        return ("plain", text)


class AliasListCardTests(unittest.TestCase):
    """别名列表卡片：没有本群别名时标题必须是「全局别名」，不能写「群别名」。"""

    def _run(self, group_id: str, group_alias: bool):
        p = Probe()
        p._aliases = {"token来": {"target": "token来", "author": "u1", "ts": "2026-11-09 10:00:00"}}
        p._aliases_groups = {}
        if group_alias:
            p._aliases_groups["test:GroupMessage:1"] = {"mj": {"target": "MJ", "author": "u1"}}
        captured = {}
        p._metric = lambda key: None

        async def fake_rich(event, spec, fallback, kind):
            captured["spec"] = spec
            captured["kind"] = kind
            if False:
                yield None

        p._rich = fake_rich
        import asyncio

        async def run():
            async for _ in p.alias_cmd(_AliasEvent("/梗别名 列表", group_id)):
                pass

        asyncio.run(run())
        return captured["spec"]

    def test_global_only_title(self):
        spec = self._run("", False)
        self.assertEqual(spec["title"], "梗别名")
        self.assertEqual(spec["subtitle"], "梗别名全局可用")

    def test_group_alias_uses_same_title(self):
        spec = self._run("1", True)
        self.assertEqual(spec["title"], "梗别名")
        self.assertEqual(spec["subtitle"], "梗别名全局可用")


if __name__ == "__main__":
    unittest.main()
