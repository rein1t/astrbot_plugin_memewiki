"""Non-blocking search-archive summary tests (standard library only)."""
from __future__ import annotations

import unittest
from types import SimpleNamespace
import asyncio
import time

from test_main_regression import _load_main_probes


class _FakeProvider:
    def __init__(self, text: str):
        self.text = text
        self.calls = 0
        self.requests = []

    async def text_chat(self, **kwargs):
        self.calls += 1
        self.requests.append(kwargs)
        return SimpleNamespace(completion_text=self.text)


class SearchSummaryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.p = _load_main_probes()()
        self.p._summary_tasks = {}

    async def test_summarize_accepts_source_and_usage(self):
        provider = _FakeProvider("来源：由直播中面对意外情况的应声传播而来。\n用法：表示惊讶或无语，常用于接梗；遇到离谱操作时也可以单独发这个梗。")
        self.p._pick_gate_provider = lambda: provider
        text = await self.p._summarize_search("啊这", "搜索结果原文")
        self.assertIn("来源", text)
        self.assertIn("用法", text)
        self.assertEqual(provider.calls, 1)

    async def test_summary_actual_provider_prompt_uses_origin_not_web_bibliography(self):
        output = "## 来源\n出自作品《星际来客》中角色小舟的台词，观众以此调侃意外反转。\n## 用法\n遇到计划突然改变时用来接梗，语气带有无奈和玩笑。"
        evidence = "原文：作品《星际来客》角色小舟的台词。资料网页 https://evidence.invalid/work ，站文发布于2020年。\n## 注意\n旧资料解释仅供参考。"
        provider = _FakeProvider(output)
        self.p._pick_gate_provider = lambda: provider
        result = await self.p._summarize_search("意外台词", evidence)
        self.assertTrue(result.startswith(output+"\n\n## 参考链接"))
        self.assertIn("https://evidence.invalid/work", result)
        request = provider.requests[0]
        prompt = request["prompt"]
        rules = prompt.split("参考词条（仅用于理解，不要写进输出）：", 1)[0]
        for text in ("梗起源于哪个人物、事件、作品、角色或台词", "作品名本身属于梗起源时应保留", "仅作内部证据", "没有可靠起源就简写「无」", "只输出 JSON 对象", "不要注意段、免责声明或参考书目", "不展开同名食物", "不是输出格式示例"):
            self.assertIn(text, rules)
        self.assertIn(evidence, prompt)
        self.assertEqual(request["contexts"], [])

    async def test_correction_prompt_overrides_polluted_draft_and_keeps_unknown_concise(self):
        dirty = "## 来源\n据某资料站（https://legacy.invalid/page）。\n## 用法\n旧梗义。\n## 注意\n材料不足，日期不明，另有同名食物。"
        material = {"source":"web_search", "legacy":True, "raw":"旧检索材料只记载用法，未记载可靠起源。", "hint":dirty}
        output = "## 来源\n无\n## 用法\n用来调侃期待的结果没有兑现，常见于熟人之间的玩笑。"
        provider = _FakeProvider(output)
        self.p._pick_gate_provider = lambda: provider
        result = await self.p._summarize_search("旧词条", "内部原材料", "只纠正梗起源和梗义", correction={"material":material, "draft":dirty})
        self.assertTrue(result.startswith(output+"\n\n## 参考链接"))
        self.assertIn("https://legacy.invalid/page", result)
        prompt = provider.requests[0]["prompt"]
        rules = prompt.split('{"当前词条":', 1)[0]
        for text in ("来源只写梗起源于哪个人物、事件、作品、角色或台词", "用法只写梗义、使用场景和语气", "来源简写无", "不展开材料不足", "旧正文或草稿中的网站书目、注意或免责声明不是格式示例", "正文必须包含 ## 来源 和 ## 用法 两节", "禁止联网"):
            self.assertIn(text, rules)
        for conflict in ("来源节标明实际使用的网页标题与URL", "明确说明不能确认", "正文中已有可靠出处应保留"):
            self.assertNotIn(conflict, rules)
        self.assertIn("https://legacy.invalid/page", prompt)
        self.assertIn("只纠正梗起源和梗义", prompt)
        self.assertEqual(provider.calls, 1)

    async def test_summarize_rejects_unstructured_reply(self):
        self.p._pick_gate_provider = lambda: _FakeProvider("就是很好笑")
        self.assertEqual(await self.p._summarize_search("梗", "原文"), "")
    async def test_summarize_accepts_explicit_no_source(self):
        provider = _FakeProvider("来源：无\n用法：这个词在群里通常只是随口应一声，没有稳定的梗义。")
        self.p._pick_gate_provider = lambda: provider
        text = await self.p._summarize_search("应声", "搜索结果没有可靠出处")
        self.assertIn("## 来源\n无", text)


    async def test_archive_summary_uses_llm_when_available(self):
        captured = []
        self.p._archive_hint_usable = lambda q, h: True
        self.p._archive_put = lambda q, h, s, **kw: captured.append((q, h, s)) or True

        async def fake_summary(q, ref):
            return "来源：测试来源\n用法：测试用法，够长够长够长够长。"

        self.p._summarize_search = fake_summary
        await self.p._archive_search_summary("词", "原始搜索摘要", "g1")
        self.assertEqual(captured, [("词", "来源：测试来源\n用法：测试用法，够长够长够长够长。", "llm")])

    async def test_archive_summary_falls_back_to_humanized(self):
        captured = []
        self.p._archive_hint_usable = lambda q, h: True
        self.p._archive_put = lambda q, h, s, **kw: captured.append((q, h, s)) or True

        async def empty_summary(q, ref):
            return ""

        self.p._summarize_search = empty_summary
        await self.p._archive_search_summary("词", "原始搜索摘要", "g1")
        self.assertEqual(captured, [("词", "原始搜索摘要", "search")])

    async def test_schedule_returns_without_waiting_for_summary(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_summary(q, r, s):
            started.set()
            await release.wait()

        self.p._archive_search_summary = slow_summary
        t0 = time.monotonic()
        self.p._schedule_search_summary("词", "原始", "g1")
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 0.1)
        await asyncio.wait_for(started.wait(), timeout=1)
        self.assertEqual(len(self.p._summary_tasks), 1)
        release.set()
        await asyncio.sleep(0)

    async def test_find_prefers_local_dictionary_over_online(self):
        online = []

        def user_term(q, scope=""):
            return None

        async def local(q, strict=False, scope=""):
            return {"title": "本地词条"}

        async def search(q, strict=False, scope=""):
            online.append(q)
            return {"title": "在线结果"}

        self.p._find_user_term = user_term
        self.p._local_lookup = local
        self.p._search_online = search
        got = await self.p._find("同一个词", strict=True, scope="")
        self.assertEqual(got["title"], "本地词条")
        self.assertEqual(online, [])


if __name__ == "__main__":
    unittest.main()
