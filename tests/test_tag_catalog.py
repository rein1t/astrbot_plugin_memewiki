"""站方分类标签目录：优先用官方已有分类名，取不到目录就保留原标签并提示。

四条硬要求（卡 30 附 23:44）：
1. 目录里有的规范名要替换成站方原名（大小写/空白/全半角差异都算命中）；
2. 目录里没有的标签**不能因此丢掉**（目录没有 ≠ 站方没有），只是不认成规范名；
3. 目录取不到时保留模型原标签，并给出可读提示，不静默自造；
4. 缓存过期/损坏都当成没有目录，负缓存要短，正缓存跟随站方 max-age。
"""
from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from test_main_regression import Probe
from test_ranking import _new_probe

# 生产代码跑在 Probe 的 exec 命名空间里，模块对象从这个命名空间取，
# 免得测试再按包路径 import 一遍、拿到不同实例。
_PROBE_GLOBALS = Probe._summarize_search.__globals__
tag_catalog = _PROBE_GLOBALS["tag_catalog"]
parse_summary = _PROBE_GLOBALS["parse_summary"]
SummaryDraft = parse_summary.__globals__["SummaryDraft"]

EVIDENCE = (
    "词条：谐音\n谐音梗，把「早八」读成「枣八」，群里用来吐槽早八课。"
    "常见搭配是「早八人」。来源是群聊与视频评论。"
)


def draft_json(tags, keywords=("群聊",), body=None):
    body = body or "## 来源\n群聊里把「早八」读成「枣八」，后来扩散到视频评论。\n## 用法\n早上起不来时自嘲，熟人之间接梗。"
    return json.dumps(
        {"content_md": body, "tags": list(tags), "keywords": list(keywords)},
        ensure_ascii=False,
    )


class TagCatalogPureTests(unittest.TestCase):
    def test_normalize_folds_width_case_and_spaces(self):
        self.assertEqual(tag_catalog.normalize_tag("  ABＣ "), tag_catalog.normalize_tag("abc"))
        self.assertEqual(tag_catalog.normalize_tag("早  八"), "早 八")
        self.assertEqual(tag_catalog.normalize_tag(None), "")

    def test_clean_tags_drops_illegal_and_duplicate_names(self):
        names = tag_catalog.clean_tags([
            {"tag": "谐音"}, {"tag": "谐音"}, {"tag": " 谐音 "},
            {"tag": ""}, {"tag": "a,b"}, {"tag": "x" * 41}, {"tag": 3}, "捏造",
            {"count": 3},
        ])
        self.assertEqual(names, ["谐音", "捏造"], "非法项逐条丢弃，重复按规范形态去重")

    def test_clean_tags_caps_total(self):
        names = tag_catalog.clean_tags([{"tag": f"标签{i}"} for i in range(tag_catalog.MAX_TAGS + 50)])
        self.assertEqual(len(names), tag_catalog.MAX_TAGS)

    def test_reconcile_prefers_official_spelling_and_counts_hits(self):
        table = tag_catalog.canonical_map(["谐音", "群聊梗"])
        result, matched = tag_catalog.reconcile(["谐音", "自造词"], table)
        self.assertEqual(result, ["谐音", "自造词"])
        self.assertEqual(matched, 1)

    def test_reconcile_keeps_original_tag_when_catalog_is_empty(self):
        result, matched = tag_catalog.reconcile(["谐音", "捏造"], {})
        self.assertEqual(result, ["谐音", "捏造"])
        self.assertEqual(matched, 0, "没有目录时不能假装匹配")

    def test_cache_round_trip_and_expiry(self):
        with tempfile.TemporaryDirectory(prefix="mw-tagcache-") as tmp:
            path = Path(tmp) / "tag_catalog.json"
            tag_catalog.write_cache(path, tag_catalog.dump_cache(["谐音"], total=12, now=1000.0))
            loaded = tag_catalog.load_cache(path, now=1000.0 + tag_catalog.CACHE_TTL - 1)
            self.assertEqual(loaded["tags"], ["谐音"])
            self.assertEqual(loaded["total"], 12)
            self.assertIsNone(
                tag_catalog.load_cache(path, now=1000.0 + tag_catalog.CACHE_TTL + 1),
                "过期缓存必须当成没有目录",
            )

    def test_broken_cache_is_treated_as_missing(self):
        with tempfile.TemporaryDirectory(prefix="mw-tagcache-") as tmp:
            path = Path(tmp) / "tag_catalog.json"
            path.write_text("{not json", encoding="utf-8")
            self.assertIsNone(tag_catalog.load_cache(path, now=1.0))
            path.write_text(json.dumps({"tags": [], "fetched_at": 1.0}), encoding="utf-8")
            self.assertIsNone(tag_catalog.load_cache(path, now=2.0), "空目录不能算有效缓存")
            path.write_text(json.dumps({"tags": ["谐音"]}), encoding="utf-8")
            self.assertIsNone(tag_catalog.load_cache(path, now=2.0), "缺 fetched_at 无法判断过期")

    def test_write_cache_never_raises_on_bad_target(self):
        with tempfile.TemporaryDirectory(prefix="mw-tagcache-") as tmp:
            blocker = Path(tmp) / "blocker"
            blocker.write_text("x", encoding="utf-8")
            tag_catalog.write_cache(blocker / "sub" / "tag_catalog.json", {"tags": ["谐音"]})


class ParseSummaryCatalogTests(unittest.TestCase):
    """目录只在「标签有没有依据」这一关起作用，不能把无依据的标签放进来。"""

    def test_tag_in_catalog_is_accepted_even_without_literal_evidence(self):
        table = tag_catalog.canonical_map(["谐音梗"])
        result = parse_summary(draft_json(["谐音梗"]), EVIDENCE, catalog=["谐音梗"])
        self.assertEqual(result.tags, ["谐音梗"], "目录里的分类名是站方认可的类别，可以放行")

    def test_tag_outside_catalog_still_needs_literal_evidence(self):
        result = parse_summary(draft_json(["谐音", "捏造"]), EVIDENCE, catalog=["谐音梗"])
        self.assertEqual(result.tags, ["谐音"], "目录外的标签必须逐字有据，凭空捏造的丢掉")

    def test_catalog_hit_rewrites_to_official_spelling(self):
        result = parse_summary(draft_json(["PUN"]), EVIDENCE + " PUN 在这里指双关。",
                               catalog=["pun"])
        self.assertEqual(result.tags, ["pun"], "命中目录就换成站方原名")

    def test_without_catalog_behaviour_is_unchanged(self):
        result = parse_summary(draft_json(["捏造"]), EVIDENCE)
        self.assertEqual(result.tags, [], "没有目录时维持旧行为：无证据标签一律丢")


class TagCatalogFetchTests(unittest.IsolatedAsyncioTestCase):
    """_tag_catalog 的取目录/降级/缓存路径。"""

    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-tagfetch-")
        self.root = Path(self.tmp.name)
        self.p = _new_probe(self.root)
        self.p._data_dir = self.root
        self.p._tag_cache = None
        self.requested = []

    async def asyncTearDown(self):
        self.tmp.cleanup()

    def api(self, payload=None, error=None):
        async def fake(url, params=None, **kwargs):
            self.requested.append((url, dict(params or {})))
            if error is not None:
                raise error
            return payload

        return fake

    async def test_successful_fetch_normalizes_and_caches(self):
        self.p._api_get = self.api({"items": [{"tag": "谐音"}, {"tag": " 谐音 "}], "count": 2})
        entry = await self.p._tag_catalog()
        self.assertTrue(entry["ok"])
        self.assertEqual(entry["names"], ["谐音"])
        self.assertEqual(entry["table"][tag_catalog.normalize_tag("谐音")], "谐音")
        self.assertEqual(self.requested[0][0],
                         _PROBE_GLOBALS["WIKI_ORIGIN"] + tag_catalog.TAGS_PATH)
        self.assertEqual(self.requested[0][1]["limit"], tag_catalog.TAGS_QUERY["limit"])
        cached = json.loads((self.root / tag_catalog.CACHE_FILE).read_text(encoding="utf-8"))
        self.assertEqual(cached["tags"], ["谐音"], "取到目录要落盘，重启后不用再打站方")

    async def test_second_call_hits_memory_cache(self):
        self.p._api_get = self.api({"items": [{"tag": "谐音"}]})
        await self.p._tag_catalog()
        await self.p._tag_catalog()
        self.assertEqual(len(self.requested), 1, "有效期内不许重复请求站方")

    async def test_failure_keeps_original_tags_and_explains(self):
        self.p._api_get = self.api(error=RuntimeError("boom"))
        entry = await self.p._tag_catalog()
        self.assertFalse(entry["ok"])
        self.assertEqual(entry["table"], {})
        self.assertIn("分类目录获取失败", entry["note"])
        self.assertIn("保留原标签", entry["note"], "必须说清降级后标签还是模型原词")
        self.assertFalse((self.root / tag_catalog.CACHE_FILE).exists(), "失败不能写缓存冒充成功")

    async def test_empty_payload_is_a_failure_not_an_empty_catalog(self):
        self.p._api_get = self.api({"items": []})
        entry = await self.p._tag_catalog()
        self.assertFalse(entry["ok"])
        self.assertIn("保留原标签", entry["note"])

    async def test_failure_is_negatively_cached_briefly(self):
        self.p._api_get = self.api(error=RuntimeError("boom"))
        await self.p._tag_catalog()
        await self.p._tag_catalog()
        self.assertEqual(len(self.requested), 1, "失败结果要短缓存，避免每次整理都去撞站方")

    async def test_disk_cache_is_used_before_network(self):
        tag_catalog.write_cache(
            self.root / tag_catalog.CACHE_FILE,
            tag_catalog.dump_cache(["谐音", "群聊梗"], total=2),
        )
        self.p._api_get = self.api(error=AssertionError("不该联网"))
        entry = await self.p._tag_catalog()
        self.assertTrue(entry["ok"])
        self.assertEqual(entry["names"], ["谐音", "群聊梗"])

    async def test_stale_disk_cache_triggers_refetch(self):
        tag_catalog.write_cache(
            self.root / tag_catalog.CACHE_FILE,
            tag_catalog.dump_cache(["旧标签"], total=1, now=1.0),
        )
        self.p._api_get = self.api({"items": [{"tag": "新标签"}]})
        entry = await self.p._tag_catalog()
        self.assertEqual(entry["names"], ["新标签"])


class SummarizeSearchTagWiringTests(unittest.IsolatedAsyncioTestCase):
    """_summarize_search 把目录结果挂到草稿上，供面板提示。"""

    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-tagwire-")
        self.root = Path(self.tmp.name)
        self.p = _new_probe(self.root)
        self.p._data_dir = self.root
        self.p._tag_cache = None

    async def asyncTearDown(self):
        self.tmp.cleanup()

    def provider(self, text):
        class Provider:
            async def text_chat(self, **_kwargs):
                return type("Resp", (), {"completion_text": text})()

        return Provider()

    async def test_hit_count_and_ok_flag_are_attached(self):
        self.p._tag_catalog = mock.AsyncMock(return_value={
            "names": ["谐音"], "table": {"谐音": "谐音"}, "ok": True, "note": "", "total": 1,
        })
        self.p._pick_gate_provider = lambda: self.provider(draft_json(["谐音"], ("群聊",)))
        result = await self.p._summarize_search("谐音", EVIDENCE)
        self.assertTrue(result, "正常摘要不该被丢掉")
        self.assertTrue(result.tag_catalog_ok)
        self.assertEqual(result.tag_matched, 1)
        self.assertEqual(result.tag_catalog_note, "")

    async def test_catalog_failure_is_reported_not_swallowed(self):
        note = "分类目录未取到；本次保留原标签，不按目录自造"
        self.p._tag_catalog = mock.AsyncMock(return_value={
            "names": [], "table": {}, "ok": False, "note": note, "total": None,
        })
        self.p._pick_gate_provider = lambda: self.provider(draft_json(["谐音"], ("群聊",)))
        result = await self.p._summarize_search("谐音", EVIDENCE)
        self.assertTrue(result)
        self.assertFalse(result.tag_catalog_ok)
        self.assertEqual(result.tag_catalog_note, note)
        self.assertEqual(result.tag_matched, 0)
        self.assertIn("谐音", result.tags, "取不到目录时模型原标签必须留着")


if __name__ == "__main__":
    unittest.main()
