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
    p._aliases = {}
    p._aliases_groups = {}
    p._contribute_on = lambda scope="": True
    p._require_contrib = lambda scope="": ""
    p._quota_count = lambda hours=24.0, uid="": 0
    p._quota_add = lambda kind, uid="": None
    p._submission_add = lambda *a, **k: None
    return p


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
            self.assertIn("usage", payload["changes"])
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

            out = _collect(p, "/梗反馈 康神开播了 这句是塞恩的台词，不是瑟提的")
            joined = "\n".join(out)
            self.assertIn("【来源】", joined)
            self.assertNotIn("【用法】", joined)
            self.assertIn("改为：《英雄联盟》亡灵战神塞恩的台词", joined)

            _collect(p, "确认")
            changes = calls["payload"]["changes"]
            self.assertEqual(set(changes), {"origin"})
            self.assertIn("塞恩", changes["origin"])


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


if __name__ == "__main__":
    unittest.main()
