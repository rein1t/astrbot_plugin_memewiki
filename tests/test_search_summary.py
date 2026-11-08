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

    async def text_chat(self, **kwargs):
        self.calls += 1
        return SimpleNamespace(completion_text=self.text)


class SearchSummaryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.p = _load_main_probes()()
        self.p._summary_tasks = {}

    async def test_summarize_accepts_source_and_usage(self):
        provider = _FakeProvider("来源：萌娘百科、B 站\n用法：表示惊讶或无语，常用于接梗；遇到离谱操作时也可以单独发这个梗。")
        self.p._pick_gate_provider = lambda: provider
        text = await self.p._summarize_search("啊这", "搜索结果原文")
        self.assertIn("来源", text)
        self.assertIn("用法", text)
        self.assertEqual(provider.calls, 1)

    async def test_summarize_rejects_unstructured_reply(self):
        self.p._pick_gate_provider = lambda: _FakeProvider("就是很好笑")
        self.assertEqual(await self.p._summarize_search("梗", "原文"), "")
    async def test_summarize_accepts_explicit_no_source(self):
        provider = _FakeProvider("来源：无\n用法：这个词在群里通常只是随口应一声，没有稳定的梗义。")
        self.p._pick_gate_provider = lambda: provider
        text = await self.p._summarize_search("应声", "搜索结果没有可靠出处")
        self.assertIn("来源：无", text)


    async def test_archive_summary_uses_llm_when_available(self):
        captured = []
        self.p._archive_hint_usable = lambda q, h: True
        self.p._archive_put = lambda q, h, s: captured.append((q, h, s)) or True

        async def fake_summary(q, ref):
            return "来源：测试来源\n用法：测试用法，够长够长够长够长。"

        self.p._summarize_search = fake_summary
        await self.p._archive_search_summary("词", "原始搜索摘要", "g1")
        self.assertEqual(captured, [("词", "来源：测试来源\n用法：测试用法，够长够长够长够长。", "llm")])

    async def test_archive_summary_falls_back_to_humanized(self):
        captured = []
        self.p._archive_hint_usable = lambda q, h: True
        self.p._archive_put = lambda q, h, s: captured.append((q, h, s)) or True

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

        self.p._is_blocked = lambda q, s: False
        self.p._find_user_term = user_term
        self.p._local_lookup = local
        self.p._search_online = search
        got = await self.p._find("同一个词", strict=True, scope="")
        self.assertEqual(got["title"], "本地词条")
        self.assertEqual(online, [])


if __name__ == "__main__":
    unittest.main()
