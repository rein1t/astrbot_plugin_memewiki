"""卡30 B3：分类标签「有据才替换」——目录不可用/未命中一律保留原档案标签。

全部用真实生产函数 + 临时 SQLite + 离线 provider，不联网、不动真实库。
"""
from __future__ import annotations
import json
import unittest
from types import SimpleNamespace as NS
from unittest import mock

from test_archive_management import ArchiveManagementTests as Fixtures, SUMMARY, route


def _draft(tags, keywords=("群聊",), content_md=SUMMARY):
    """造一份模型输出：模拟真实返回的 JSON 文本。"""
    return json.dumps({"content_md": content_md, "tags": list(tags),
                       "keywords": list(keywords), "optional_evidence": {}}, ensure_ascii=False)


class TagPreserveTests(unittest.IsolatedAsyncioTestCase):
    setUp, asyncTearDown = Fixtures.setUp, Fixtures.asyncTearDown
    put, sql = Fixtures.put, Fixtures.sql

    def chat(self, text):
        """把 provider 换成固定回包，并记下模型到底看没看到目录清单。"""
        self.prompts = []
        async def _chat(**kw):
            self.prompts.append(kw.get("prompt") or "")
            return NS(completion_text=text)
        self.p._pick_gate_provider = lambda: NS(text_chat=_chat)

    def catalog(self, payload=None, error=None):
        """目录接口的离线替身：payload=None 表示「站方没给可用清单」。"""
        self.p._tag_cache = None
        if error is not None:
            async def _boom(*a, **kw):
                raise error
            self.p._api_get = _boom
        else:
            self.p._api_get = mock.AsyncMock(return_value=payload)

    OLD = "## 来源\n旧的来源说明，来自很早以前的群聊记录。\n## 用法\n旧的用法说明，只在老群里这么用。"

    def seed(self, term="测试词", tags=("古早梗", "谐音梗"), hint=None, source="search"):
        """放一条已有标签的档案，返回它的版本号。

        source 默认 search：人工稿（manual）本来就不许被自动整理覆盖，那是另一条规则。
        """
        self.put(term)
        version = self.p._archive_material(term)["version"]
        self.assertTrue(self.p._archive_commit(term, self.OLD if hint is None else hint, version,
                                               source, tags=list(tags)))
        return self.p._archive_material(term)["version"]

    def tags_of(self, term="测试词"):
        return self.p._archive_material(term)["tags"]

    async def preview(self, term="测试词", direction="整理一下", draft=None):
        material = self.p._archive_material(term)
        data = {"term": term, "direction": direction, "version": material["version"],
                "draft": material["hint"] if draft is None else draft}
        with route(self.p._api_archive_summarize, data):
            return await self.p._api_archive_summarize()

    async def test_catalog_unavailable_keeps_existing_tags_and_says_so(self):
        version = self.seed()
        self.catalog(None, error=RuntimeError("offline"))
        self.chat(_draft([]))
        payload = await self.preview()
        self.assertEqual(payload["status"], "ok")
        self.assertEqual(payload["tags"], ["古早梗", "谐音梗"])
        self.assertTrue(payload["tags_kept"])
        self.assertFalse(payload["tag_catalog_ok"])
        self.assertIn("沿用原档案标签", payload["message"])
        self.assertIn("分类目录获取失败", payload["message"])
        self.assertEqual(self.p._archive_material("测试词")["version"], version)

    async def test_catalog_empty_or_malformed_counts_as_unavailable(self):
        self.seed()
        for payload in ({"items": []}, {"items": "garbage"}, {}, None):
            self.catalog(payload)
            self.chat(_draft([]))
            result = await self.p._summarize_search("测试词", "群聊", "整理")
            self.assertFalse(getattr(result, "tag_catalog_ok", True))
            self.assertEqual(list(result.tags), [])
            self.assertIn("保留原档案标签", self.prompts[-1])

    async def test_rewrite_commit_keeps_tags_when_model_has_none(self):
        self.seed()
        self.catalog({"items": [{"tag": "谐音梗"}], "count": 1})
        self.chat(_draft([]))
        self.assertTrue(await self.p._archive_rewrite("测试词", "整理"))
        self.assertEqual(self.tags_of(), ["古早梗", "谐音梗"])
        self.assertEqual(self.p._archive_material("测试词")["keywords"], ["群聊"])

    async def test_grounded_tag_replaces_old_one(self):
        self.seed()
        self.catalog({"items": [{"tag": "谐音"}, {"tag": "谐音梗"}], "count": 2})
        self.put("材料词")
        self.p._archive_save_material("材料词", "群聊里谐音梗用来接梗 https://source.example/a", "search")
        self.chat(_draft(["谐音梗"]))
        payload = await self.preview("材料词")
        self.assertEqual(payload["tags"], ["谐音梗"])
        self.assertFalse(payload["tags_kept"])

    async def test_ungrounded_tag_is_dropped_and_old_tags_survive(self):
        self.seed()
        self.catalog({"items": [{"tag": "谐音梗"}], "count": 1})
        self.chat(_draft(["凭空分类"]))
        payload = await self.preview()
        self.assertEqual(payload["tags"], ["古早梗", "谐音梗"])
        self.assertTrue(payload["tags_kept"])
        self.assertEqual(payload["keywords"], ["群聊"])

    async def test_manual_save_can_still_clear_tags(self):
        self.seed()
        material = self.p._archive_material("测试词")
        data = {"term": "测试词", "version": material["version"], "hint": SUMMARY, "tags": [],
                "keywords": ["手动词"]}
        with route(self.p._api_archive_save, data):
            saved = await self.p._api_archive_save()
        self.assertEqual(saved["status"], "ok")
        self.assertEqual(self.tags_of(), [])
        self.assertEqual(self.p._archive_material("测试词")["keywords"], ["手动词"])

    async def test_background_search_summary_keeps_existing_tags(self):
        self.seed()
        self.catalog({"items": [], "count": 0})
        self.chat(_draft([]))
        await self.p._archive_search_summary("测试词", "群聊 谐音 https://source.example/b", "g1")
        self.assertEqual(self.tags_of(), ["古早梗", "谐音梗"])
        # 正文照样按这轮材料刷新，被保住的只有分类标签。
        # 材料里带 URL 时正文末尾会追加「## 参考链接」，所以只校验开头那两节。
        hint = self.p._archive_material("测试词")["hint"]
        self.assertTrue(hint.startswith(SUMMARY), hint[:80])
        self.assertNotIn("很早以前的群聊记录", hint)

    async def test_background_search_summary_still_stores_tags_for_new_entry(self):
        self.catalog({"items": [], "count": 0})
        self.chat(_draft(["谐音"], keywords=["群聊"]))
        await self.p._archive_search_summary("新词条", "群聊 谐音 https://source.example/new", "g1")
        self.assertEqual(self.tags_of("新词条"), ["谐音"])

    async def test_no_tags_column_and_broken_json_fall_back_to_empty(self):
        self.assertEqual(self.p._archive_tags_value("not json"), [])
        self.assertEqual(self.p._archive_tags_value(None), [])
        self.assertEqual(self.p._archive_tags_value('{"a": 1}'), [])
        self.assertEqual(self.p._archive_tags_value('["甲", "乙"]'), ["甲", "乙"])
        self.assertEqual(self.p._archive_effective_tags(None, []), [])
        self.assertEqual(self.p._archive_effective_tags(["旧"], "脏数据"), ["旧"])
        # 目录不可用/不完整时，材料里逐字有据的分类也不能替掉原标签。
        self.assertEqual(self.p._archive_effective_tags(["旧"], [" 新 ", ""]), ["旧"])
        # 目录完整可信时才换成本轮的有据分类。
        full = {"ok": True, "complete": True, "keys": {"新"}}
        self.assertEqual(self.p._archive_effective_tags(["旧"], [" 新 ", ""], full), ["新"])


    GROUNDED = "## 来源\n群聊里谐音梗接梗的老记录 https://source.example/old\n## 用法\n只在老群里这么用。"

    async def test_untrusted_catalog_keeps_existing_tags_even_when_tag_is_grounded(self):
        """目录取不到/为空/被窗口截断：材料里逐字有据的分类也不许顶掉原标签。"""
        version = self.seed(hint=self.GROUNDED)
        cases = (
            ("目录接口失败", None, RuntimeError("offline")),
            ("目录返回空 items", {"items": []}, None),
            ("目录被窗口截断", {"count": 4494, "items": [{"tag": "别的梗"}]}, None),
        )
        for label, payload, error in cases:
            with self.subTest(label):
                self.catalog(payload, error=error)
                self.chat(_draft(["谐音梗"]))
                result = await self.preview()
                self.assertEqual(result["status"], "ok", label)
                self.assertEqual(result["tags"], ["古早梗", "谐音梗"], label)
                self.assertTrue(result["tags_kept"], label)
                self.assertEqual(result["tags_reason"], "original_kept", label)
                self.assertIn("原档案标签", result["message"], label)
                self.assertEqual(self.p._archive_material("测试词")["version"], version, label)

    async def test_complete_catalog_allows_grounded_new_tag(self):
        """目录完整可信、只是没有能对上的规范名：允许按材料自造一次，不写白名单。"""
        self.seed(hint=self.GROUNDED)
        self.catalog({"items": [{"tag": "别的梗"}], "count": 1})
        self.chat(_draft(["谐音梗"]))
        result = await self.preview()
        self.assertEqual(result["tags"], ["谐音梗"])
        self.assertFalse(result["tags_kept"])
        self.assertEqual(result["tags_reason"], "catalog_full")
        self.assertTrue(result["tag_catalog_complete"])

    async def test_partial_catalog_match_is_still_usable(self):
        """目录被截断但已经取到有据规范匹配：该匹配照常可用。"""
        self.seed(hint=self.GROUNDED)
        self.catalog({"items": [{"tag": "谐音梗"}], "count": 4494})
        self.chat(_draft(["谐音梗"]))
        result = await self.preview()
        self.assertEqual(result["tags"], ["谐音梗"])
        self.assertFalse(result["tags_kept"])
        self.assertEqual(result["tags_reason"], "catalog_match")
        self.assertFalse(result["tag_catalog_complete"])
        self.assertIn("部分分类目录", result["message"])

    async def test_background_summary_keeps_tags_when_catalog_is_untrusted(self):
        """直写路径（_archive_put）同口径：目录不可用时前台搜索摘要也不许换标签。"""
        self.seed(hint=self.GROUNDED)
        self.catalog(None, error=RuntimeError("offline"))
        self.chat(_draft(["谐音梗"]))
        await self.p._archive_search_summary("测试词", "群聊 谐音梗 https://source.example/b", "g1")
        self.assertEqual(self.tags_of(), ["古早梗", "谐音梗"])


if __name__ == "__main__":
    unittest.main()
