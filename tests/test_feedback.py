"""`/梗反馈`：拆词条名、生成新正文、确认后送审。

不联网、不写真实 plugin_data；`_wiki_request` 与模型都打桩。
"""

import asyncio
import sqlite3
import tempfile
import unittest
from pathlib import Path

from test_main_regression import Probe


def make_probe(tmp: str) -> Probe:
    p = Probe()
    p._data_dir = Path(tmp)
    p._db_path = p._data_dir / "memes.db"
    conn = sqlite3.connect(str(p._db_path))
    conn.executescript(
        "CREATE TABLE memes (title TEXT, slug TEXT, tags TEXT, usage TEXT,"
        " origin TEXT, other TEXT, summary TEXT)"
    )
    conn.execute(
        "INSERT INTO memes VALUES (?,?,?,?,?,?,?)",
        (
            "康神开播了",
            "kang-shen",
            "虚拟主播",
            "主播一开播就刷这句话。",
            "B 站切片",
            "",
            "",
        ),
    )
    conn.commit()
    conn.close()
    p._db = lambda: sqlite3.connect(str(p._db_path))
    p._titles_cache = None
    p._titles = ["康神开播了"]
    p._extras_ok = False
    p._feedback_pending = {}
    p._FEEDBACK_TTL = 300.0
    p._cards_dir = p._data_dir / "cards"
    p._credentials_path = p._data_dir / "credentials.json"
    p._submissions_path = p._data_dir / "submissions.db"
    p._is_self = lambda event: False
    p._aliases = {}
    p._aliases_groups = {}
    p._contribute_on = lambda scope="": True
    p._require_contrib = lambda scope="": ""
    p._read_credentials = lambda: {"token": "offline"}
    p._quota_count = lambda hours=24.0, uid="": 0
    p._quota_add = lambda kind, uid="": None
    p._submission_add = lambda *a, **k: None
    return p


def stub_detail(p, html):
    async def fake_api_get(url, params=None):
        return {"item": {"content_html": html}}

    p._api_get = fake_api_get
    return fake_api_get


class _Event:
    def __init__(self, text: str):
        self.message_str = text
        self.unified_msg_origin = "test:GroupMessage:1"

    def get_group_id(self):
        return "1"

    def get_sender_id(self):
        return "u1"

    def get_sender_name(self):
        return "小明"

    def is_admin(self):
        return True

    def plain_result(self, text):
        return ("plain", text)


def _collect(probe, text: str) -> list[str]:
    out = []

    async def run():
        async for item in probe.feedback_cmd(_Event(text)):
            out.append(item[1])

    asyncio.run(run())
    return out


class SplitTests(unittest.TestCase):
    def test_equals_form_gives_new_body(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            title, body, direct = p._feedback_split("康神开播了=这是改好的正文")
            self.assertEqual(title, "康神开播了")
            self.assertEqual(body, "这是改好的正文")
            self.assertTrue(direct)

    def test_space_form_matches_known_title(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            title, note, direct = p._feedback_split("康神开播了 这个用法过时了")
            self.assertEqual(title, "康神开播了")
            self.assertEqual(note, "这个用法过时了")
            self.assertFalse(direct)

    def test_unknown_title_falls_back_to_first_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            title, note, _direct = p._feedback_split("没收录的词 说明")
            self.assertEqual(title, "没收录的词")
            self.assertEqual(note, "说明")


class FlowTests(unittest.TestCase):
    def test_preview_then_confirm_submits_edit(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            calls = {}

            async def propose(data, note):
                calls["note"] = note
                return {"usage": "新用法：主播一开播，弹幕就刷「康神开播了」，现在也用来吐槽离谱场面。"}

            p._feedback_propose = propose

            async def fake_request(method, path, payload=None, **kwargs):
                calls["payload"] = payload
                return 202, {"request_id": "req-123456"}

            p._wiki_request = fake_request
            p._short_id = lambda rid: rid[:8]
            stub_detail(
                p,
                "<h2>来源</h2><p>B 站切片</p><h2>用法</h2><p>主播一开播就刷这句话。</p>",
            )

            out = _collect(p, "/梗反馈 康神开播了 现在不光是开播，翻车也会刷")
            joined = "\n".join(out)
            self.assertIn("将提交修改", joined)
            self.assertIn("改为：新用法", joined)
            self.assertIn("【用法】", joined)
            self.assertIn("回「确认」提交审核", joined)
            self.assertEqual(calls["note"], "现在不光是开播，翻车也会刷")

            out2 = _collect(p, "确认")
            self.assertTrue(any("已提交" in line for line in out2), out2)
            payload = calls["payload"]
            self.assertEqual(payload["kind"], "edit")
            self.assertEqual(payload["entry_slug"], "kang-shen")
            md = payload["changes"]["content_md"]
            self.assertIn("新用法：主播一开播", md)
            self.assertIn("## 来源", md)
            self.assertNotIn("主播一开播就刷这句话。", md)
            self.assertIn("康神开播了", payload["reason"] + payload["search_query"])

    def test_confirm_without_pending_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            out = _collect(p, "确认")
            self.assertTrue(any("没有待确认" in line for line in out))

    def test_direct_body_needs_twenty_chars(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            out = _collect(p, "/梗反馈 康神开播了=太短")
            self.assertTrue(any("至少 20 个字" in line for line in out), out)

    def test_unknown_entry_lists_near_titles(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._search_titles = lambda q, n=3: ["康神开播了"]
            out = _collect(p, "/梗反馈 康神 说明")
            self.assertTrue(any("词库里没有" in line for line in out), out)


class OriginFixTests(unittest.TestCase):
    def test_origin_only_fix_submits_origin_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            calls = {}

            async def propose(data, note):
                return {"origin": "《英雄联盟》亡灵战神塞恩的台词，不是瑟提的。"}

            p._feedback_propose = propose

            async def fake_request(method, path, payload=None, **kwargs):
                calls["payload"] = payload
                return 202, {"request_id": "req-abcdef"}

            p._wiki_request = fake_request
            p._short_id = lambda rid: rid[:8]
            stub_detail(
                p,
                "<h2>来源</h2><p>B 站切片</p><h2>用法</h2><p>主播一开播就刷这句话。</p>",
            )

            out = _collect(p, "/梗反馈 康神开播了 这句是塞恩的台词，不是瑟提的")
            joined = "\n".join(out)
            self.assertIn("【来源】", joined)
            self.assertNotIn("【用法】", joined)
            self.assertIn("改为：《英雄联盟》亡灵战神塞恩的台词", joined)

            _collect(p, "确认")
            changes = calls["payload"]["changes"]
            self.assertEqual(set(changes), {"content_md"})
            md = changes["content_md"]
            self.assertIn("塞恩", md)
            self.assertNotIn("B 站切片", md)
            self.assertIn("主播一开播就刷这句话。", md)


class ProposeParseTests(unittest.TestCase):
    def test_json_fence_keeps_only_changed_field(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)

            class _Resp:
                completion_text = '```json\n{"origin": "出自《英雄联盟》塞恩台词", "usage": "主播一开播就刷这句话。"}\n```'

            class _Provider:
                async def text_chat(self, **kwargs):
                    return _Resp()

            p._pick_gate_provider = lambda: _Provider()
            data = {"title": "康神开播了", "origin": "B 站切片", "usage": "主播一开播就刷这句话。"}
            out = asyncio.run(p._feedback_propose(data, "来源写错了"))
            self.assertEqual(out, {"origin": "出自《英雄联盟》塞恩台词"})

    def test_plain_text_falls_back_to_usage(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)

            class _Resp:
                completion_text = "这句现在也用来吐槽离谱场面，主播翻车时刷得最多，语气是起哄。"

            class _Provider:
                async def text_chat(self, **kwargs):
                    return _Resp()

            p._pick_gate_provider = lambda: _Provider()
            data = {"title": "康神开播了", "origin": "B 站切片", "usage": "主播一开播就刷这句话。"}
            out = asyncio.run(p._feedback_propose(data, "用法补一句"))
            self.assertIn("usage", out)
            self.assertNotIn("origin", out)


class ContentMdGuardTests(unittest.TestCase):
    def test_missing_old_text_refuses_to_submit(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            calls = {}

            async def propose(data, note):
                return {"usage": "换一段全新的说明，和站上原来的那句对不上。"}

            async def fake_request(method, path, payload=None, **kwargs):
                calls["payload"] = payload
                return 202, {"request_id": "req-1"}

            p._feedback_propose = propose
            p._wiki_request = fake_request
            stub_detail(p, "<h2>用法</h2><p>站上早就改成别的句子了。</p>")
            _collect(p, "/梗反馈 康神开播了 换一种说法")
            out = _collect(p, "确认")
            self.assertTrue(any("没找到原来的【用法】" in line for line in out), out)
            self.assertNotIn("payload", calls)

    def test_html_to_md_keeps_headings_lists_and_links(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            md = p._html_to_md(
                "<h2>来源</h2><p>出自 <a href=\"https://b23.tv/x\">B 站</a>。</p>"
                "<ol><li><strong>换头像</strong></li><li>配文</li></ol>"
            )
            self.assertIn("## 来源", md)
            self.assertIn("[B 站](https://b23.tv/x)", md)
            self.assertIn("1. **换头像**", md)
            self.assertIn("2. 配文", md)

    def test_md_replace_matches_numbered_list(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            md = "## 用法\n\n1. **换头像**：换个图就行。\n\n2. 配文：说一句暴富。\n"
            old = "- **换头像**：换个图就行。\n\n- 配文：说一句暴富。"
            out = p._md_replace(md, old, "整段换成新的说法。")
            self.assertIsNotNone(out)
            self.assertIn("整段换成新的说法。", out)
            self.assertNotIn("换头像", out)
            self.assertIn("## 用法", out)


class _WatchEvent:
    def is_admin(self):
        return True

    def __init__(self, text: str):
        self.message_str = text
        self.unified_msg_origin = "test:GroupMessage:1"
        self.stopped = False
        self.llm_off = False

    def get_group_id(self):
        return "1"

    def get_sender_id(self):
        return "u1"

    def get_sender_name(self):
        return "小明"

    def plain_result(self, text):
        return ("plain", text)

    def stop_event(self):
        self.stopped = True

    def should_call_llm(self, flag):
        self.llm_off = not flag


def _collect_watch(probe, text: str):
    ev = _WatchEvent(text)
    out = []

    async def run():
        async for item in probe._feedback_on_message(ev):
            out.append(item[1])

    asyncio.run(run())
    return out, ev


class WatchTests(unittest.TestCase):
    def _seed(self, p):
        scope = p._scope_of(_WatchEvent("x"))
        record = {
            "title": "康神开播了",
            "slug": "kang-shen",
            "usage_old": "旧用法",
            "usage_new": "主播一开播，弹幕就刷「康神开播了」，现在也用来吐槽离谱场面。",
            "origin_old": "",
            "origin_new": "",
            "note": "补一句",
            "reason": "群友反馈词条内容有问题：补一句",
        }
        p._feedback_keep(scope, "u1", record)
        stub_detail(p, "<h2>用法</h2><p>旧用法</p>")
        return scope

    def test_bare_confirm_submits(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            self._seed(p)
            calls = {}

            async def fake_request(method, path, payload=None, **kwargs):
                calls["payload"] = payload
                return 202, {"request_id": "req-xyz"}

            p._wiki_request = fake_request
            p._short_id = lambda rid: "req-xyz"
            out, ev = _collect_watch(p, "确认")
            self.assertTrue(any("已提交" in line for line in out), out)
            self.assertTrue(ev.stopped)
            md = calls["payload"]["changes"]["content_md"]
            self.assertIn("主播一开", md)
            self.assertNotIn("旧用法", md)

    def test_bare_cancel_drops_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            scope = self._seed(p)
            out, ev = _collect_watch(p, "取消")
            self.assertTrue(any("已取消" in line for line in out), out)
            self.assertTrue(ev.stopped)
            self.assertIsNone(p._feedback_take(scope, "u1"))

    def test_bare_confirm_without_pending_is_silent(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            out, ev = _collect_watch(p, "确认")
            self.assertEqual(out, [])
            self.assertFalse(ev.stopped)


if __name__ == "__main__":
    unittest.main()
