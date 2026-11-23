"""新版 5 层闸门、AstrBot 4.30 搜索兼容、模型回退链与一键整理修复回归测试。"""
from __future__ import annotations

import asyncio
import contextlib
import json
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest import mock

from test_archive_management import Event, SUMMARY
from test_main_regression import Probe, archive_svc
from test_ranking import _new_probe

gate_mod = sys.modules["mw_archive_draft_test.gate"]
parse_summary = Probe._summarize_search.__globals__["parse_summary"]

ROOT = Path(__file__).resolve().parents[1]

MUST_REJECT_NEGATIVES = (
    ("早呀", "greeting"),
    ("哈喽", "greeting"),
    ("早上好", "greeting"),
    ("晚安", "greeting"),
    ("略略略", "greeting"),
    ("谁啊", "interrogative"),
    ("腊肠好不好吃", "interrogative"),
    ("蒋介石还是汪精卫", "interrogative"),
    ("现在看得见吗", "interrogative"),
    ("反重力能接gpt用吗", "interrogative"),
    ("所以说啥了", "interrogative"),
    ("今天吃了多少大白饭", "interrogative"),
    ("黄仁勋回归英伟达了吗", "interrogative"),
    ("用语音说一句早上好", "imperative"),
    ("发语音内容是早上好", "imperative"),
    ("把图发出来", "imperative"),
    ("教我焚决", "imperative"),
    ("背一遍洛神赋", "imperative"),
    ("申请查询贡献值", "imperative"),
    ("奶糖还在蔬之鲜群里呢", "interrogative"),
    ("tedt", "test_noise"),
    ("test", "test_noise"),
    ("如何评价华为车系", "imperative"),
    ("我昨天去吃火锅了", "daily_chat"),
    ("666", "repeat_digits"),
    ("笑死我了", "daily_chat"),
    ("外面下雨了", "daily_chat"),
    ("冷死了", "daily_chat"),
    ("想你了", "daily_chat"),
    ("真的假的", "daily_chat"),
    ("早就出了", "daily_chat"),
    ("吓死我了", "daily_chat"),
    ("看笑了", "daily_chat"),
    ("爽了", "daily_chat"),
    ("老了", "daily_chat"),
)

LONGER_MEME_POSITIVES = (
    "辣个是骂人的",
    "妈妈我要喝奶",
    "妈祖同意了",
    "一刀一刀燃烧刀",
    "吓我一跳我释放忍术",
    "楼上的下来搞核酸",
)

MUST_ALLOW_POSITIVES = (
    "原神起动",
    "感觉不如死亡回归",
    "尊嘟假嘟",
    "哈基米",
    "yyds",
    "kskbl",
    "飞八分钱",
    "大水理论",
    "阿一古是什么意思",
    "6657",
    "猛攻区",
)


def _probe_for_gate(root: Path):
    p = _new_probe(root)
    p._archive_path = root / "archive.db"
    p._gate_cache = {}
    p._hit_cache = {}
    p._miss_cache = {}
    p._cache = {}
    p._summary_tasks = {}
    p._archive_batch_job = None
    p._archive_batch_task = None
    return p


def _ensure_astrbot_textpart():
    mod_msg = types.ModuleType("astrbot.core.agent.message")
    class TextPart:
        def __init__(self, text: str = ""):
            self.text = text
            self.temp = False
        def mark_as_temp(self):
            self.temp = True
            return self
    mod_msg.TextPart = TextPart
    mod_agent = types.ModuleType("astrbot.core.agent")
    mod_agent.message = mod_msg
    return {"astrbot.core.agent": mod_agent, "astrbot.core.agent.message": mod_msg}


class GateLayerTests(unittest.TestCase):
    def test_must_reject_all_negative_samples_at_zero_llm_cost(self):
        for text, _expected_reason in MUST_REJECT_NEGATIVES:
            with self.subTest(text=text):
                d = gate_mod.evaluate(text, gate_mode="llm")
                self.assertEqual(d.action, "reject", f"{text} 必须被 L1/L2/L3 拦截，实际={d}")
                d_rules = gate_mod.evaluate(text, gate_mode="rules")
                self.assertEqual(d_rules.action, "reject", f"{text} 在 rules 模式也应拦截")

    def test_must_allow_all_positive_samples(self):
        for text in MUST_ALLOW_POSITIVES:
            with self.subTest(text=text):
                d_llm = gate_mod.evaluate(text, gate_mode="llm")
                self.assertNotEqual(d_llm.action, "reject", f"{text} 不应被规则误杀: {d_llm}")
                d_rules = gate_mod.evaluate(text, gate_mode="rules")
                self.assertEqual(d_rules.action, "allow", f"{text} 在 rules 模式应放行: {d_rules}")

        self.assertEqual(gate_mod.evaluate("原神起动").action, "allow")
        self.assertEqual(gate_mod.evaluate("感觉不如死亡回归").action, "allow")
        self.assertEqual(gate_mod.evaluate("尊嘟假嘟").action, "allow")
        ask_dec = gate_mod.evaluate("阿一古是什么意思")
        self.assertEqual((ask_dec.action, ask_dec.term), ("allow", "阿一古"))
        self.assertEqual(gate_mod.evaluate("yyds").action, "allow")
        self.assertEqual(gate_mod.evaluate("kskbl").action, "allow")
        self.assertEqual(gate_mod.evaluate("6657").action, "allow")

    def test_longer_meme_phrases_enter_gray_zone_not_rejected(self):
        for text in LONGER_MEME_POSITIVES:
            with self.subTest(text=text):
                d = gate_mod.evaluate(text, gate_mode="llm")
                self.assertNotEqual(d.action, "reject", f"{text} 不应被 L3 误杀: {d}")

    def test_prefix_hits_promote_gray_zone_to_direct_allow(self):
        d = gate_mod.evaluate("哈基米", prefix_hits=["哈基米音乐"], gate_mode="llm")
        self.assertEqual(d.action, "allow")
        self.assertGreaterEqual(d.score, 3)

    def test_worth_search_on_probe_delegates_to_gate(self):
        p = Probe()
        p.config = {"search": {"gate_mode": "llm", "search_max_chars": 10}}
        for text, _ in MUST_REJECT_NEGATIVES:
            self.assertIs(p._worth_search(text, text), False, text)
        self.assertIs(p._worth_search("原神起动", "原神起动"), True)
        self.assertIs(p._worth_search("阿一古是什么意思", "阿一古"), True)
        self.assertIsNone(p._worth_search("哈基米", "哈基米"))


class SearchCompatAndNoMissPollutionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-gate-search-")
        self.root = Path(self.tmp.name)
        self.p = _probe_for_gate(self.root)
        self.p.config = {
            "search": {"search_mode": "auto", "search_timeout": 2.0, "gate_mode": "llm"},
            "archive": {"archive_enable": True, "archive_miss_ttl_days": 3},
        }
        self.p.lookup = mock.AsyncMock(return_value="词库里没有收录「测试热词」。")

    async def asyncTearDown(self):
        self.tmp.cleanup()

    def _miss_rows(self) -> list[tuple[str, str]]:
        if not self.p._archive_path.exists():
            return []
        with contextlib.closing(self.p._archive_conn()) as conn:
            return conn.execute("SELECT term, status FROM archive").fetchall()

    async def test_astrbot_430_module_preferred_and_4x_fallback_works(self):
        class Tool430:
            async def call(self, shim, **kw):
                return f"430结果:{kw['query']}"

        class Tool4x:
            async def call(self, shim, **kw):
                return f"4x结果:{kw['query']}"

        mod_430 = types.ModuleType("astrbot.core.astr_agent_runtime.tools.web_search_tools")
        mod_430.DeepSeekWebSearchTool = Tool430
        pkg_rt_tools = types.ModuleType("astrbot.core.astr_agent_runtime.tools")
        pkg_rt_tools.web_search_tools = mod_430
        pkg_rt = types.ModuleType("astrbot.core.astr_agent_runtime")
        pkg_rt.tools = pkg_rt_tools

        mod_4x = types.ModuleType("astrbot.core.tools.web_search_tools")
        mod_4x.DeepSeekWebSearchTool = Tool4x
        pkg_tools = types.ModuleType("astrbot.core.tools")
        pkg_tools.web_search_tools = mod_4x

        self.p.context = NS(
            get_config=lambda **kw: {"provider_settings": {"web_search": True, "websearch_provider": "deepseek"}}
        )
        # 4.30 优先
        with mock.patch.dict(sys.modules, {
            "astrbot.core.astr_agent_runtime": pkg_rt,
            "astrbot.core.astr_agent_runtime.tools": pkg_rt_tools,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools": mod_430,
        }):
            status, text = await self.p._astrbot_search_status(Event("原神起动"), "原神起动")
        self.assertEqual((status, text), ("ok", "430结果:原神起动"))

        # 4.30 不存在时回退 4.x 旧路径
        with mock.patch.dict(sys.modules, {
            "astrbot.core.astr_agent_runtime": None,
            "astrbot.core.astr_agent_runtime.tools": None,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools": None,
            "astrbot.core.tools": pkg_tools,
            "astrbot.core.tools.web_search_tools": mod_4x,
        }):
            status, text = await self.p._astrbot_search_status(Event("原神起动"), "原神起动")
        self.assertEqual((status, text), ("ok", "4x结果:原神起动"))

    async def test_search_error_unavailable_timeout_never_pollute_miss_only_empty_writes_miss(self):
        # 1) 模块导入失败 -> unavailable，不写 miss
        self.p.context = NS(
            get_config=lambda **kw: {"provider_settings": {"web_search": True, "websearch_provider": "deepseek"}}
        )
        with mock.patch.dict(sys.modules, {
            "astrbot.core.astr_agent_runtime": None,
            "astrbot.core.astr_agent_runtime.tools": None,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools": None,
            "astrbot.core.tools": None,
            "astrbot.core.tools.web_search_tools": None,
        }):
            status, _ = await self.p._astrbot_search_status(Event("哈基米"), "哈基米")
            self.assertEqual(status, "unavailable")
            await self.p._network_stage(Event("哈基米"), "哈基米", "auto", time.time(), "g1")
        self.assertEqual(self._miss_rows(), [])

        # 2) web_search 关闭 -> unavailable，不写 miss
        self.p.context = NS(get_config=lambda **kw: {"provider_settings": {"web_search": False}})
        mod_430 = types.ModuleType("astrbot.core.astr_agent_runtime.tools.web_search_tools")
        pkg_rt_tools = types.ModuleType("astrbot.core.astr_agent_runtime.tools")
        pkg_rt_tools.web_search_tools = mod_430
        with mock.patch.dict(sys.modules, {
            "astrbot.core.astr_agent_runtime.tools": pkg_rt_tools,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools": mod_430,
        }):
            await self.p._network_stage(Event("飞八分钱"), "飞八分钱", "auto", time.time(), "g1")
        self.assertEqual(self._miss_rows(), [])

        # 3) 返回 "Error: ..." 或抛异常或超时 -> error，不写 miss
        class ErrorTool:
            async def call(self, shim, **kw):
                return "Error: upstream 502"
        mod_430.DeepSeekWebSearchTool = ErrorTool
        self.p.context = NS(
            get_config=lambda **kw: {"provider_settings": {"web_search": True, "websearch_provider": "deepseek"}}
        )
        with mock.patch.dict(sys.modules, {
            "astrbot.core.astr_agent_runtime.tools": pkg_rt_tools,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools": mod_430,
        }):
            status, _ = await self.p._astrbot_search_status(Event("大水理论"), "大水理论")
            self.assertEqual(status, "error")
            await self.p._network_stage(Event("大水理论"), "大水理论", "auto", time.time(), "g1")
        self.assertEqual(self._miss_rows(), [])

        # 4) 真搜了且返回空字符串 -> empty，才写 status='miss'
        class EmptyTool:
            async def call(self, shim, **kw):
                return "   "
        mod_430.DeepSeekWebSearchTool = EmptyTool
        with mock.patch.dict(sys.modules, {
            "astrbot.core.astr_agent_runtime.tools": pkg_rt_tools,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools": mod_430,
        }):
            status, _ = await self.p._astrbot_search_status(Event("不存在冷门词"), "不存在冷门词")
            self.assertEqual(status, "empty")
            await self.p._network_stage(Event("不存在冷门词"), "不存在冷门词", "auto", time.time(), "g1")
        self.assertEqual(self._miss_rows(), [("不存在冷门词", "miss")])


class FallbackChainAndSequentialPrefetchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-gate-llm-")
        self.root = Path(self.tmp.name)
        self.p = _probe_for_gate(self.root)
        self.p.config = {
            "search": {
                "search_mode": "auto",
                "gate_mode": "llm",
                "gate_provider_id": "primary",
                "fallback_provider_id": "backup",
                "gate_timeout": 0.5,
            },
            "archive": {"archive_enable": True},
        }

    async def asyncTearDown(self):
        self.tmp.cleanup()

    async def test_provider_chain_order_dedup_and_fallback(self):
        calls = []
        async def fail_chat(**kw):
            calls.append("primary")
            raise RuntimeError("primary down")
        async def ok_chat(**kw):
            calls.append("backup")
            return NS(completion_text='{"term": "哈基米", "lookup": true}')
        async def main_chat(**kw):
            calls.append("main")
            return NS(completion_text='{"term": "哈基米", "lookup": true}')

        providers = {
            "primary": NS(id="primary", text_chat=fail_chat),
            "backup": NS(id="backup", text_chat=ok_chat),
        }
        main_prov = NS(id="main", text_chat=main_chat)
        self.p.context = NS(
            get_provider_by_id=lambda pid: providers.get(pid),
            get_using_provider=lambda: main_prov,
        )
        allow, term = await self.p._gate_llm("哈基米", "哈基米")
        self.assertEqual((allow, term), (True, "哈基米"))
        self.assertEqual(calls, ["primary", "backup"])

        # 去重：gate == fallback == main 时只调一次
        self.p.config["search"]["gate_provider_id"] = "same"
        self.p.config["search"]["fallback_provider_id"] = "same"
        same_prov = NS(id="same", text_chat=fail_chat)
        self.p.context = NS(
            get_provider_by_id=lambda pid: same_prov,
            get_using_provider=lambda: same_prov,
        )
        calls.clear()
        self.p._gate_cache.clear()
        allow, term = await self.p._gate_llm("哈基米", "哈基米")
        self.assertEqual((allow, term), (False, ""))  # Fail-Closed
        self.assertEqual(calls, ["primary"])

    async def test_gate_llm_falls_back_to_main_and_fails_closed_when_all_timeout(self):
        calls = []
        async def slow_chat(**kw):
            calls.append("slow")
            await asyncio.sleep(0.2)
            return NS(completion_text='{"term": "哈基米", "lookup": true}')
        async def main_ok(**kw):
            calls.append("main")
            return NS(completion_text='{"term": "哈基米", "lookup": true}')

        self.p.config["search"]["gate_timeout"] = 0.05
        # _gate_timeout 最小夹紧到 0.3s，所以用 mock 模拟 TimeoutError
        async def timeout_chat(**kw):
            calls.append("timeout")
            raise asyncio.TimeoutError()
        async def err_chat(**kw):
            calls.append("err")
            raise ValueError("bad")
        self.p.context = NS(
            get_provider_by_id=lambda pid: NS(id=pid, text_chat=timeout_chat if pid == "primary" else err_chat),
            get_using_provider=lambda: NS(id="main", text_chat=main_ok),
        )
        allow, term = await self.p._gate_llm("哈基米", "哈基米")
        self.assertEqual((allow, term), (True, "哈基米"))
        self.assertEqual(calls, ["timeout", "err", "main"])

        # 全链路超时 -> Fail-Closed (False, "")
        calls.clear()
        self.p._gate_cache.clear()
        self.p.context = NS(
            get_provider_by_id=lambda pid: NS(id=pid, text_chat=timeout_chat),
            get_using_provider=lambda: NS(id="main", text_chat=timeout_chat),
        )
        allow, term = await self.p._gate_llm("哈基米", "哈基米")
        self.assertEqual((allow, term), (False, ""))
        self.assertEqual(len(calls), 3)

    async def test_prefetch_meme_judges_before_network_and_fails_closed_without_miss(self):
        net_calls = []
        async def fake_net(event, query, mode, now, scope=""):
            net_calls.append(query)
            return ""
        self.p._network_stage = fake_net
        self.p._lookup_fast = mock.AsyncMock(return_value="")
        self.p._prefix_candidates = lambda *a, **kw: []
        self.p.config["basic"] = {"inject_guidance": False}

        # 1) LLM 拒绝 -> 不得提前调 _network_stage
        async def deny_chat(**kw):
            return NS(completion_text='{"term": "", "lookup": false}')
        self.p.context = NS(
            get_provider_by_id=lambda pid: NS(id=pid, text_chat=deny_chat),
            get_using_provider=lambda: NS(id="main", text_chat=deny_chat),
        )
        with mock.patch.dict(sys.modules, _ensure_astrbot_textpart()):
            req = NS(extra_user_content_parts=[])
            await self.p.prefetch_meme(Event("大水理论"), req)
        self.assertEqual(net_calls, [])

        # 2) 全链路失败 -> Fail-Closed，不得调 _network_stage，也不得落盘 miss
        self.p._gate_cache.clear()
        self.p._miss_cache.clear()
        async def boom_chat(**kw):
            raise RuntimeError("all down")
        self.p.context = NS(
            get_provider_by_id=lambda pid: NS(id=pid, text_chat=boom_chat),
            get_using_provider=lambda: NS(id="main", text_chat=boom_chat),
        )
        with mock.patch.dict(sys.modules, _ensure_astrbot_textpart()):
            req = NS(extra_user_content_parts=[])
            await self.p.prefetch_meme(Event("飞八分钱"), req)
        self.assertEqual(net_calls, [])
        self.assertFalse(self.p._archive_path.exists())


class ArchiveSummaryAndBatchFixTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-gate-arc-")
        self.root = Path(self.tmp.name)
        self.p = _probe_for_gate(self.root)
        self.p.config = {
            "search": {"gate_provider_id": "primary", "fallback_provider_id": "backup"},
            "archive": {"archive_enable": True},
        }

    async def asyncTearDown(self):
        self.tmp.cleanup()

    def test_parse_summary_extracts_fenced_json_and_prose_json(self):
        payload = json.dumps({"content_md": SUMMARY, "tags": ["谐音"], "keywords": ["群聊"]}, ensure_ascii=False)
        fenced = f"```json\n{payload}\n```"
        res1 = parse_summary(fenced, "讨论区 谐音 群聊", strict=True)
        self.assertEqual(str(res1), SUMMARY)
        self.assertEqual(res1.tags, ["谐音"])

        prose = f"整理结果如下：\n{payload}\n以上。"
        res2 = parse_summary(prose, "讨论区 谐音 群聊", strict=True)
        self.assertEqual(str(res2), SUMMARY)

    async def test_summarize_search_uses_fallback_chain(self):
        payload = json.dumps({"content_md": SUMMARY, "tags": [], "keywords": []}, ensure_ascii=False)
        calls = []
        async def timeout_chat(**kw):
            calls.append("primary")
            raise asyncio.TimeoutError()
        async def backup_chat(**kw):
            calls.append("backup")
            return NS(completion_text=f"```json\n{payload}\n```")

        self.p.context = NS(
            get_provider_by_id=lambda pid: NS(id=pid, text_chat=timeout_chat if pid == "primary" else backup_chat),
            get_using_provider=lambda: NS(id="main", text_chat=backup_chat),
        )
        res = await self.p._summarize_search("测试词", "讨论区谐音原始材料")
        self.assertTrue(res.startswith("## 来源"))
        self.assertEqual(calls, ["primary", "backup"])

    def test_archive_batch_targets_filters_empty_miss_rows(self):
        self.p._archive_put("有效词", "旧正文材料", "search")
        self.p._archive_put("空miss词", "", "miss", status="miss")
        picked, skipped = self.p._archive_batch_targets(["有效词", "空miss词", "不存在词"])
        self.assertEqual(picked, ["有效词"])
        self.assertEqual(len(skipped), 2)
        reasons = {item["term"]: item["reason"] for item in skipped}
        self.assertIn("miss", reasons["空miss词"])
        self.assertIn("没有档案", reasons["不存在词"])

    async def test_archive_batch_run_distinguishes_timeout_unavailable_and_invalid(self):
        for term in ("超时词", "无模型词", "坏输出词"):
            self.p._archive_put(term, SUMMARY, "search")

        async def timeout_chat(**kw):
            raise asyncio.TimeoutError()

        async def bad_chat(**kw):
            return NS(completion_text="完全不合格")

        # 1) 超时
        self.p.context = NS(
            get_provider_by_id=lambda pid: NS(id=pid, text_chat=timeout_chat),
            get_using_provider=lambda: NS(id="main", text_chat=timeout_chat),
        )
        job1 = {"queue": ["超时词"], "index": 0, "done": [], "failed": [], "skipped": [], "direction": "核对", "cancel": False}
        await self.p._archive_batch_run(job1)
        self.assertIn("超时", job1["failed"][0]["reason"])

        # 2) 模型不可用
        self.p.context = NS(get_provider_by_id=lambda pid: None, get_using_provider=lambda: None)
        job2 = {"queue": ["无模型词"], "index": 0, "done": [], "failed": [], "skipped": [], "direction": "核对", "cancel": False}
        await self.p._archive_batch_run(job2)
        self.assertIn("不可用", job2["failed"][0]["reason"])

        # 3) 输出不合格
        self.p.context = NS(
            get_provider_by_id=lambda pid: NS(id=pid, text_chat=bad_chat),
            get_using_provider=lambda: NS(id="main", text_chat=bad_chat),
        )
        job3 = {"queue": ["坏输出词"], "index": 0, "done": [], "failed": [], "skipped": [], "direction": "核对", "cancel": False}
        await self.p._archive_batch_run(job3)
        self.assertIn("不合格", job3["failed"][0]["reason"])

    def test_schema_and_html_armed_highlight(self):
        schema = json.loads((ROOT / "_conf_schema.json").read_text(encoding="utf-8"))
        fb = schema["search"]["items"]["fallback_provider_id"]
        self.assertEqual(fb["type"], "string")
        self.assertEqual(fb["_special"], "select_provider")
        self.assertEqual(fb["default"], "")

        html = (ROOT / "views" / "slang" / "index.html").read_text(encoding="utf-8")
        self.assertIn("button.primary.armed", html)


if __name__ == "__main__":
    unittest.main()
