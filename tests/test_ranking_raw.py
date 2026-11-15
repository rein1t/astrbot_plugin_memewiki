"""梗榜只信 OneBot 原始群正文；不联网、不读取生产库。

设置 ASTRBOT_4294_SOURCE 可额外执行官方 4.29.4 真实适配器方法，
仅消息/组件壳和群资料、引用查询为 mock，不启动适配器或连接 QQ。
"""
from __future__ import annotations

import ast
import contextlib
import copy
import itertools
import logging
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace as NS

from test_main_regression import Probe
from test_ranking import _new_probe


def segment(kind, **data):
    return {"type": kind, "data": data}


def raw_message(text="正常梗", **fields):
    raw = dict(post_type="message", message_type="group", self_id=999,
               user_id=123, group_id=101, message_id=456,
               sender={"user_id": 123, "nickname": "昵称梗", "card": "耍起嘛"},
               group_name="群名梗", message=[segment("text", text=text)])
    raw.update(fields)
    return raw


class RankingEvent:
    def __init__(self, raw, gid="101", processed="耍起嘛: 普通问候"):
        self.message_obj = NS(raw_message=raw, message=[NS(type="Plain", text=processed)])
        self.message_str = processed
        self.gid = gid
        self.unified_msg_origin = f"aiocqhttp:GroupMessage:{gid}"

    def get_group_id(self):
        return self.gid

    def get_group_name(self):
        return "群名梗"

    def get_messages(self):
        return self.message_obj.message

    def get_sender_id(self):
        return "123"

    def get_self_id(self):
        return "999"


class RankingRawTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="memewiki-rank-raw-")
        self.addCleanup(self.tmp.cleanup)
        self.p = _new_probe(Path(self.tmp.name))
        self.p._titles = {t: str(n) for n, t in enumerate(
            ("耍起嘛", "正常梗", "群名梗", "昵称梗", "引用名梗", "梗", "6", "666"))}
        self.p._titles_cache = None
        self.p._titles_lower_cache = None
        self.p._trie, local = self.p._trie_terms_for("")
        self.p._trie_ready = True
        self.p._scope_tries = {f"aiocqhttp:GroupMessage:{gid}": local for gid in ("101", "202")}
        self.p._guess = {}
        self.p._is_blocked = lambda *a: False

    def hits(self):
        return {term: n for (_scope, term, _day), n in self.p._rank_buffer.items()}

    async def test_missing_raw_never_falls_back_to_message_str_or_plain(self):
        for text in ("耍起嘛: 普通问候", "@群友 耍起嘛(456) 普通问候", "耍起嘛"):
            for event in (RankingEvent(None, processed=text),
                          NS(message_str=text, get_group_id=lambda: "101",
                             unified_msg_origin="aiocqhttp:GroupMessage:101")):
                with self.subTest(text=text, event=type(event).__name__):
                    self.assertEqual(self.p._ranking_message_text(event), "")
                    await self.p._watch_group_message(event)
                    self.assertEqual(self.hits(), {})
        # 共用查询入口保留既有行为；本轮只收紧榜单。
        self.assertEqual(self.p._message_text(RankingEvent(None, processed="耍起嘛")), "耍起嘛")

    async def test_original_text_wins_over_processed_plain_and_sender_metadata(self):
        event = RankingEvent(raw_message())
        self.assertEqual(self.p._ranking_message_text(event), "正常梗")
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"正常梗": 1})
        await self.p._watch_group_message(RankingEvent(raw_message("耍起嘛")))
        self.assertEqual(self.hits(), {"正常梗": 1, "耍起嘛": 1})

    async def test_stt_and_other_derived_plain_are_not_original_body(self):
        for segments in ([segment("record", file="voice.amr")],
                         [segment("image", summary="耍起嘛")], []):
            event = RankingEvent(raw_message(message=segments), processed="耍起嘛")
            self.assertEqual(self.p._message_text(event), "耍起嘛")
            await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {})

    async def test_only_top_level_text_not_at_reply_forward_or_nested_payload(self):
        segments = [segment("text", text="普通问候")]
        for kind in ("at", "reply", "forward", "node", "json", "xml", "file", "image", "plain"):
            segments.append(segment(kind, text="耍起嘛", qq=666, name="昵称梗",
                                    content=[segment("text", text="引用名梗")],
                                    data={"text": "群名梗"}, sender={"card": "耍起嘛"}))
        event = RankingEvent(raw_message(message=segments))
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {})
        self.assertEqual(self.p._ranking_message_text(event).strip(), "普通问候")

    async def test_adjacent_text_continues_but_nontext_creates_boundary(self):
        event = RankingEvent(raw_message(message=[segment("text", text="耍"),
                                                 segment("text", text="起嘛"),
                                                 segment("at", qq=666),
                                                 segment("text", text="正常梗")]))
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"耍起嘛": 1, "正常梗": 1})
        self.p._rank_buffer.clear()
        event.message_obj.raw_message["message"] = [segment("text", text="耍"),
            segment("at", qq=666), segment("text", text="起嘛"),
            segment("text", text=" 66"), segment("image", file="x"), segment("text", text="6")]
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {})

    async def test_markdown_only_accepts_direct_string_body(self):
        for key in ("markdown", "content"):
            event = RankingEvent(raw_message(message=[segment("markdown", **{key: "正常梗"})]))
            await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"正常梗": 2})
        for data in ({"markdown": {"content": "耍起嘛"}}, {"content": ["耍起嘛"]},
                     {"markdown": None, "content": "耍起嘛"}, {"template_id": "耍起嘛"}):
            self.assertEqual(self.p._ranking_message_text(RankingEvent(
                raw_message(message=[{"type": "markdown", "data": data}]))), "")
        self.p._rank_buffer.clear()
        await self.p._watch_group_message(RankingEvent(raw_message(message=[
            segment("text", text="耍"), segment("markdown", content="起嘛")])))
        self.assertEqual(self.hits(), {})

    async def test_bad_raw_and_segments_fail_closed_without_partial_count(self):
        invalid = [None, "正常梗", [], NS(message=[segment("text", text="正常梗")])]
        base = raw_message()
        for key in ("post_type", "message_type", "user_id", "self_id", "group_id", "message"):
            value = copy.deepcopy(base)
            value.pop(key)
            invalid.append(value)
        for value in ("正常梗", {}, (segment("text", text="正常梗"),), None):
            invalid.append(raw_message(message=value))
        for bad in (None, "耍起嘛", [], {"data": {}}, {"type": "text"},
                    {"type": 4, "data": {}}, {"type": "", "data": {}},
                    {"type": "text", "data": []}, segment("text", text=None),
                    segment("text", text=666), segment("text", text=["耍起嘛"]),
                    {"type": "forward", "data": "耍起嘛"}):
            invalid.append(raw_message(message=[segment("text", text="正常梗"), bad]))
        for value in invalid:
            with self.subTest(raw=value):
                event = RankingEvent(value)
                self.assertEqual(self.p._ranking_message_text(event), "")
                await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {})

    async def test_private_self_notice_and_bad_identity_fail_closed(self):
        changes = [{"message_type": "private"}, {"post_type": "notice"},
                   {"post_type": "message_sent"}, {"post_type": "request"},
                   {"user_id": 999}, {"user_id": "0999"}]
        for key in ("user_id", "self_id", "group_id"):
            changes.extend({key: val} for val in (None, "", True, -1, 0, 1.2, [], "123x", "１", "1" * 21))
        for change in changes:
            with self.subTest(change=change):
                event = RankingEvent(raw_message(**change))
                self.assertEqual(self.p._ranking_message_text(event), "")
                await self.p._watch_group_message(event)
        mismatch = RankingEvent(raw_message(), gid="202")
        await self.p._watch_group_message(mismatch)
        self.assertEqual(self.hits(), {})
        missing_gid = RankingEvent(raw_message())
        missing_gid.get_group_id = lambda: None
        self.assertEqual(self.p._ranking_message_text(missing_gid), "")
        event_self = RankingEvent(raw_message())
        event_self.get_sender_id = lambda: "999"
        await self.p._watch_group_message(event_self)
        self.assertEqual(self.hits(), {})

    async def test_cq_qq_single_char_and_real_multi_digit_rules_remain(self):
        event = RankingEvent(raw_message(message=[
            segment("at", qq=666123, name="耍起嘛"),
            segment("text", text="正常梗 [CQ:at,qq=666123,name=耍起嘛] @666123 1666123 梗 6")]))
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"正常梗": 1})
        await self.p._watch_group_message(RankingEvent(raw_message("666")))
        self.assertEqual(self.hits(), {"正常梗": 1, "666": 1})
        for text in ("梗", "6", "６"):
            await self.p._watch_group_message(RankingEvent(raw_message(text)))
        self.assertEqual(self.hits(), {"正常梗": 1, "666": 1})

    async def test_command_length_quiz_and_disabled_ranking_guards_remain(self):
        for text in ("/梗 正常梗", "正常梗" * 30):
            await self.p._watch_group_message(RankingEvent(raw_message(text)))
        self.p._guess["aiocqhttp:GroupMessage:101"] = {"active": True}
        await self.p._watch_group_message(RankingEvent(raw_message()))
        self.p._guess.clear()
        self.p.config["ranking_enable"] = False
        await self.p._watch_group_message(RankingEvent(raw_message()))
        self.assertEqual(self.hits(), {})

    async def test_flush_group_isolation_and_existing_56_are_untouched(self):
        with contextlib.closing(self.p._community()) as conn, conn:
            conn.execute("INSERT INTO term_daily VALUES(?,?,?,?)",
                         ("aiocqhttp:GroupMessage:101", "耍起嘛", self.p._day_str(), 56))
            conn.execute("INSERT INTO term_meta VALUES(?,?,?,?,?)",
                         ("aiocqhttp:GroupMessage:101", "耍起嘛", 1, time.time(), 56))
        await self.p._watch_group_message(RankingEvent(None, processed="耍起嘛: 普通问候"))
        self.p._flush_stats_blocking()
        rows, total, _ = self.p._ranking_rows("aiocqhttp:GroupMessage:101", 7)
        self.assertEqual((rows[0]["term"], total), ("耍起嘛", 56))
        await self.p._watch_group_message(RankingEvent(raw_message("耍起嘛")))
        await self.p._watch_group_message(RankingEvent(raw_message("正常梗", group_id=202), gid="202"))
        self.p._flush_stats_blocking()
        self.assertEqual(self.p._ranking_rows("aiocqhttp:GroupMessage:101", 7)[1], 57)
        rows, total, _ = self.p._ranking_rows("aiocqhttp:GroupMessage:202", 7)
        self.assertEqual((rows[0]["term"], total), ("正常梗", 1))


@unittest.skipUnless(os.environ.get("ASTRBOT_4294_SOURCE"), "set ASTRBOT_4294_SOURCE for official 4.29.4 adapter integration")
class OfficialAdapterRankingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="memewiki-rank-adapter-")
        self.addCleanup(self.tmp.cleanup)
        self.p = _new_probe(Path(self.tmp.name))
        self.p._titles = {t: str(n) for n, t in enumerate(("耍起嘛", "正常梗", "昵称梗", "群名梗", "引用名梗", "666"))}
        self.p._titles_cache = None
        self.p._titles_lower_cache = None
        self.p._trie, local = self.p._trie_terms_for("")
        self.p._trie_ready = True
        self.p._scope_tries = {"aiocqhttp:GroupMessage:101": local}
        self.p._guess = {}
        self.p._is_blocked = lambda *a: False
        class Comp:
            def __init__(self, **kw): self.__dict__.update(kw)
        class Plain(Comp): type = "Plain"
        class At(Comp): type = "At"
        class Reply(Comp): type = "Reply"
        class Member:
            def __init__(self, uid, nick): self.user_id, self.nickname = uid, nick
        class Group:
            def __init__(self, gid): self.group_id = gid
        class RawEvent(dict):
            def __getattr__(self, key): return self[key]
            @classmethod
            def from_payload(cls, data): return cls(data)
        self.RawEvent, self.Plain = RawEvent, Plain
        path = Path(os.environ["ASTRBOT_4294_SOURCE"]) / "astrbot/core/platform/sources/aiocqhttp/aiocqhttp_platform_adapter.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        method = next(n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "_convert_handle_message_event")
        self.actions = []
        async def call_action(**kw):
            self.actions.append(kw)
            if kw["action"] == "get_group_member_info":
                return {"card": "耍起嘛", "nickname": "昵称梗"}
            if kw["action"] == "get_msg":
                return raw_message("耍起嘛", message_id=901,
                    sender={"user_id": 77, "card": "引用名梗"})
            raise AssertionError(kw)
        ns = dict(AstrBotMessage=Comp, MessageMember=Member, Group=Group,
                  MessageType=NS(GROUP_MESSAGE="group", FRIEND_MESSAGE="private"),
                  ComponentTypes={"text": Plain, "reply": Reply, "record": Comp},
                  At=At, Plain=Plain, Reply=Reply, Event=RawEvent, itertools=itertools,
                  time=time, logger=logging.getLogger("rank-raw-test"), ActionFailed=RuntimeError)
        exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec",
                     flags=__import__("__future__").annotations.compiler_flag), ns)
        Adapter = type("OfflineOfficialAdapter", (), {method.name: ns[method.name]})
        self.adapter = Adapter()
        self.adapter.bot = NS(call_action=call_action)

    async def convert(self, segments, **fields):
        raw = self.RawEvent(raw_message(message=segments, **fields))
        abm = await self.adapter._convert_handle_message_event(raw)
        event = RankingEvent(raw)
        event.message_obj, event.message_str = abm, abm.message_str
        return event

    def hits(self):
        return {term: n for (_scope, term, _day), n in self.p._rank_buffer.items()}

    async def test_real_adapter_sender_at_reply_vs_original_same_name(self):
        event = await self.convert([segment("at", qq=456), segment("reply", id=901),
                                    segment("text", text="普通问候")])
        self.assertEqual(event.message_obj.sender.nickname, "耍起嘛")
        self.assertIn("耍起嘛", event.message_str)
        self.assertTrue(any(getattr(c, "type", "") == "Reply" and c.text == "耍起嘛"
                            for c in event.message_obj.message))
        self.assertEqual(self.p._ranking_message_text(event).strip(), "普通问候")
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {})
        self.assertEqual({c["action"] for c in self.actions}, {"get_group_member_info", "get_msg"})
        event = await self.convert([segment("text", text="耍起嘛")])
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"耍起嘛": 1})
        event = await self.convert([segment("at", qq=456), segment("text", text="正常梗")])
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"耍起嘛": 1, "正常梗": 1})

    async def test_real_adapter_derived_stt_and_plain_overwrite_do_not_count(self):
        event = await self.convert([segment("record", file="mock.amr")])
        # 模拟已核宿主 STT 的处理后链；本测试不调用任何语音或模型服务。
        event.message_obj.message = [self.Plain(text="耍起嘛")]
        event.message_str = "耍起嘛"
        self.assertEqual(self.p._message_text(event), "耍起嘛")
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {})
        event = await self.convert([segment("text", text="正常梗")])
        event.message_obj.message = [self.Plain(text="耍起嘛")]
        event.message_str = "耍起嘛: 耍起嘛"
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"正常梗": 1})

    async def test_real_adapter_markdown_and_cq_are_still_scoped_body(self):
        event = await self.convert([segment("markdown", content="正常梗"),
            segment("text", text=" [CQ:at,qq=666123,name=耍起嘛] @666123 1666123")])
        self.assertIn("耍起嘛", event.message_str)
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"正常梗": 1})
        event = await self.convert([segment("text", text="666")], user_id=999)
        # 即使处理后发送者 getter 被其它代码改写，原始 self 消息仍被拦。
        await self.p._watch_group_message(event)
        self.assertEqual(self.hits(), {"正常梗": 1})


if __name__ == "__main__":
    unittest.main()
