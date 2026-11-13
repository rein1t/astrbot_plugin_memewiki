"""Offline quiz boundaries; optional official 4.29.4 dispatch-method integration.

Set ASTRBOT_4294_SOURCE to a read-only checkout of official AstrBot v4.29.4.
Only selected original methods are compiled, not a running adapter/provider.
"""
from __future__ import annotations

import ast
import asyncio
import enum
import os
import re
import traceback
import unittest
from collections import deque
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

from test_main_regression import MAIN_PATH, Probe
from test_quiz import SAMPLE


class ComponentType(str, enum.Enum):
    At = "At"
    Plain = "Plain"


class At:
    type = ComponentType.At

    def __init__(self, qq="bot"):
        self.qq = qq


class Plain:
    type = ComponentType.Plain

    def __init__(self, text):
        self.text = text


class Result:
    def __init__(self, text=""):
        self.chain = []
        self.text = text
        self.stopped = False

    def stop_event(self):
        self.stopped = True
        return self

    def is_stopped(self):
        return self.stopped


class Event:
    def __init__(self, text, uid="u2", scope="group:s", at=True):
        self.message_str = text
        self.uid, self.scope = uid, scope
        self.messages = ([At()] if at else []) + [Plain(text)]
        self.is_at_or_wake_command = at
        self.is_wake = at
        self._force_stopped = False
        self._result = None
        self._has_send_oper = False
        self.call_llm = False
        self._extras = {}
        self.unified_msg_origin = scope
        self.message_obj = NS(raw_message=None)
        self.trace = NS(record=Mock())

    def get_messages(self):
        return self.messages

    def get_self_id(self):
        return "bot"

    def get_sender_id(self):
        return self.uid

    def get_group_id(self):
        return self.scope.removeprefix("group:") if self.scope.startswith("group:") else ""

    def get_message_type(self):
        return "GroupMessage" if self.get_group_id() else "FriendMessage"

    def get_message_str(self):
        return self.message_str

    def is_private_chat(self):
        return not self.get_group_id()

    def get_platform_name(self):
        return "aiocqhttp"

    def is_button_interaction(self):
        return False

    def get_button_interaction(self):
        return None

    def get_extra(self, key=None, default=None):
        return self._extras if key is None else self._extras.get(key, default)

    def set_extra(self, key, value):
        self._extras[key] = value

    def stop_event(self):
        self._force_stopped = True
        self._result = Result().stop_event()

    def is_stopped(self):
        return self._force_stopped

    def get_result(self):
        return self._result

    def clear_result(self):
        self._result = None

    def plain_result(self, text):
        return Result(text)

    async def send(self, result):
        self._has_send_oper = True


def probe_for_events():
    p = Probe()
    p._guess = {}
    p._guess_judging = set()
    p._guess_last_end = {}
    p._guess_rounds = {}
    p._guess_recent = {}
    p._sender_identity = lambda e: (e.uid, "display name not sent to judge")
    p._guess_send = AsyncMock()
    p._cfg = lambda key, default=None: default
    p._guess_on = lambda scope: True
    p._guess_seconds = lambda: 30
    p._guess_entry = lambda scope: dict(SAMPLE)
    return p


def active(p, scope="group:s", deadline=100):
    state = {"answers": [], "deadline": deadline, "starter_uid": "u1",
             "event": Event("猜梗", "u1", scope), "row": dict(SAMPLE), "seconds": 30}
    p._guess[scope] = state
    return state


class BoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.p = probe_for_events()
        self.state = active(self.p)
        self.clock = patch("time.monotonic", return_value=99)
        self.clock.start()
        self.addCleanup(self.clock.stop)

    async def test_starter_consumed_and_deduplicated_for_scoring(self):
        for _ in range(2):
            e = Event("人类高质量男性求偶视频", "u1")
            await self.p._guess_on_message(e)
            self.assertTrue(e.is_stopped())
        self.assertEqual([a["uid"] for a in self.state["answers"]], ["u1"])
        self.p._guess_send.assert_awaited_once()
        self.assertEqual(self.p._guess_send.call_args.args[1].text, "记下了")

    async def test_non_at_other_at_private_and_empty_at_untouched(self):
        events = [Event("真的假的", at=False), Event("真的假的", scope="private:x"),
                  Event(""), Event("真的假的")]
        events[-1].messages[0] = At("another-user")
        at_all = Event("真的假的")
        at_all.messages[0] = At("all")
        events.append(at_all)
        events.append(Event("真的假的", uid="bot"))
        for e in events:
            # Active waking/reply/at-all is not equivalent to a real @bot.
            e.is_at_or_wake_command = True
            await self.p._guess_on_message(e)
            self.assertFalse(e.is_stopped())
        self.assertEqual(self.state["answers"], [])

    async def test_registered_and_unknown_commands_not_consumed(self):
        for text in ("/未知命令", "!另一指令", "梗积分", "猜梗", "梗昵称 测试"):
            e = Event(text)
            if not text.startswith(("/", "!")):
                e.set_extra("handlers_parsed_params", {"some.command": {}})
            await self.p._guess_on_message(e)
            self.assertFalse(e.is_stopped(), text)
        self.assertEqual(self.state["answers"], [])

    async def test_repeat_and_limits_are_consumed_and_other_users_isolated(self):
        for text in ("真的假的", "真的假的", "回答乙", "回答丙", "回答丁"):
            e = Event(text)
            await self.p._guess_on_message(e)
            self.assertTrue(e.is_stopped())
        self.assertEqual(len(self.state["answers"]), 3)
        e = Event("回答丁", uid="u3")
        await self.p._guess_on_message(e)
        self.assertEqual(len(self.state["answers"]), 4)
        self.assertEqual(self.p._guess_send.await_count, 2)
        self.state["answers"] *= 8
        e = Event("满额回答", uid="u4")
        await self.p._guess_on_message(e)
        self.assertTrue(e.is_stopped())
        self.assertEqual(len(self.state["answers"]), 32)

    async def test_starter_has_same_dedup_per_user_and_global_limits(self):
        for text in ("真的假的", "真的假的", "回答乙", "回答丙", "回答丁"):
            event = Event(text, uid="u1")
            await self.p._guess_on_message(event)
            self.assertTrue(event.is_stopped())
        self.assertEqual([a["uid"] for a in self.state["answers"]], ["u1"] * 3)
        # Reach the real 30-answer boundary with legal distinct players.
        for i in range(27):
            await self.p._guess_on_message(Event("有效作答", uid=f"player-{i}"))
        self.assertEqual(len(self.state["answers"]), 30)
        for uid in ("u1", "new-player"):
            event = Event("满额作答", uid=uid)
            await self.p._guess_on_message(event)
            self.assertTrue(event.is_stopped())
        self.assertEqual(len(self.state["answers"]), 30)

    async def test_scope_isolation_and_wrong_answer_is_still_answer(self):
        other = active(self.p, "group:other")
        await self.p._guess_on_message(Event("完全无关的作答"))
        self.assertEqual(len(self.state["answers"]), 1)
        self.assertEqual(other["answers"], [])
        self.assertEqual(self.p._judge_by_keywords(SAMPLE, self.state["answers"])[0]["score"], 0)

    async def test_exact_deadline_closed(self):
        for now in (100, 100.001):
            with patch("time.monotonic", return_value=now):
                e = Event("真的假的")
                await self.p._guess_on_message(e)
            self.assertFalse(e.is_stopped())
        self.assertEqual(self.state["answers"], [])
        with patch("time.monotonic", return_value=99.999):
            e = Event("真的假的")
            await self.p._guess_on_message(e)
        self.assertTrue(e.is_stopped())
        self.assertEqual(len(self.state["answers"]), 1)

    async def test_concurrent_duplicate_submissions_count_once(self):
        events = [Event("真的假的") for _ in range(8)]
        await asyncio.gather(*(self.p._guess_on_message(e) for e in events))
        self.assertEqual(len(self.state["answers"]), 1)
        self.assertTrue(all(e.is_stopped() for e in events))

    async def test_component_text_strips_all_mentions_before_judging(self):
        e = Event("假的 @别名(1234) 真人(99)")
        e.messages = [At(), Plain("真的假的"), At("1234")]
        await self.p._guess_on_message(e)
        self.assertEqual(self.state["answers"][0]["text"], "真的假的")

    async def test_prefetch_neither_leaks_nor_claims_to_cancel_llm(self):
        self.p._metric = Mock()
        for judging in (False, True):
            if judging:
                self.p._guess.clear()
                self.p._guess_judging.add("group:s")
            req = NS(system_prompt="unchanged", contexts=[])
            await self.p.prefetch_meme(Event("真的假的"), req)
            self.assertEqual(req.system_prompt, "unchanged")
            self.assertEqual(req.contexts, [])


class JudgeTests(unittest.IsolatedAsyncioTestCase):
    async def test_provider_absent_error_timeout_and_invalid_all_fall_back(self):
        answers = [{"uid": "private-id", "nick": "secret-name", "text": "真的假的", "ts": 1, "seq": 0}]
        for value in (None, RuntimeError("private-provider-error"), asyncio.TimeoutError(),
                      'garbage', '{"scores":[]}', '{"scores":[{"id":"A9","score":3}]}',
                      '{"scores":[{"id":"A1","score":"bad"}]}',
                      '{"scores":[{"id":"A1","score":true}]}'):
            p = probe_for_events()
            provider = None if value is None else NS(text_chat=AsyncMock())
            if provider:
                if isinstance(value, Exception):
                    provider.text_chat.side_effect = value
                else:
                    provider.text_chat.return_value = NS(completion_text=value)
            p._pick_judge_provider = lambda: provider
            result = await p._judge_round(SAMPLE, answers)
            self.assertEqual((result[0]["by"], result[0]["score"]), ("keyword", 3), value)
            if provider:
                sent = provider.text_chat.call_args.kwargs
                self.assertEqual(sent["contexts"], [])
                self.assertNotIn("private-id", sent["prompt"])
                self.assertNotIn("secret-name", sent["prompt"])
                self.assertIn(SAMPLE["origin"], sent["prompt"])

    async def test_valid_zero_is_not_misclassified_as_invalid(self):
        p = probe_for_events()
        provider = NS(text_chat=AsyncMock(return_value=NS(completion_text='{"scores":[{"id":"A1","score":0}]}')))
        p._pick_judge_provider = lambda: provider
        result = await p._judge_round(SAMPLE, [{"text": "真的假的"}])
        self.assertEqual((result[0]["by"], result[0]["score"]), ("llm", 0))

    async def test_public_question_does_not_contain_reference_answer(self):
        p = probe_for_events()
        spec, text = p._guess_quiz_spec(SAMPLE, 30)
        for reference in (SAMPLE["origin"], SAMPLE["usage"], "真的假的"):
            self.assertNotIn(reference, repr(spec))
            self.assertNotIn(reference, text)
        # The offline judge requires the reference; it must NOT enter ordinary-chat contexts.
        self.assertIn(SAMPLE["usage"], p._quiz_prompt(SAMPLE, []))


class RaceTests(unittest.IsolatedAsyncioTestCase):
    async def test_open_round_reserved_before_thread_and_timer_after_question(self):
        p = probe_for_events()
        entered, release = asyncio.Event(), asyncio.Event()

        async def delayed_pick(*args):
            entered.set()
            await release.wait()
            return dict(SAMPLE)

        rendered, render_release = asyncio.Event(), asyncio.Event()
        async def rich(*args):
            rendered.set()
            await render_release.wait()
            yield Result("题面")
        p._rich = rich
        p._guess_finish = AsyncMock()
        async def consume():
            return [x async for x in p.guess_cmd(Event("猜梗", "u1"))]
        with patch("asyncio.to_thread", side_effect=delayed_pick):
            task = asyncio.create_task(consume())
            await entered.wait()
            second = await consume()
            self.assertIn("没结束", second[0].text)
            release.set()
            await rendered.wait()
            self.assertTrue(p._guess["group:s"]["starting"])
            self.assertIsNone(p._guess["group:s"]["task"])
            p._guess_finish.assert_not_awaited()
            render_release.set()
            await task
        state = p._guess["group:s"]
        self.assertFalse(state["starting"])
        self.assertGreater(state["deadline"], __import__("time").monotonic())
        await state["task"]
        p._guess_finish.assert_awaited_once()
        self.assertEqual(len(p._guess_rounds["group:s"]), 1)

    async def test_cancelled_or_failed_open_releases_reservation(self):
        for fail in (False, True):
            p = probe_for_events()
            entered = asyncio.Event()
            async def rich(*args):
                entered.set()
                if fail:
                    raise RuntimeError("render failed")
                await asyncio.Event().wait()
                yield Result()
            p._rich = rich
            async def consume():
                return [x async for x in p.guess_cmd(Event("猜梗", "u1"))]
            task = asyncio.create_task(consume())
            await entered.wait()
            if not fail:
                task.cancel()
            with self.assertRaises((asyncio.CancelledError, RuntimeError)):
                await task
            self.assertEqual(p._guess, {})

    async def test_judging_blocks_new_round_until_result_published(self):
        p = probe_for_events()
        state = active(p, deadline=0)
        state["answers"] = [{"uid": "u2", "text": "真的假的", "ts": 1, "seq": 0}]
        entered, release = asyncio.Event(), asyncio.Event()
        async def judge(*args):
            entered.set()
            await release.wait()
            return []
        p._judge_round = judge
        p._guess_result_spec = lambda *args: ({}, "公布")
        p._want_image = lambda: False
        task = asyncio.create_task(p._guess_finish("group:s"))
        await entered.wait()
        self.assertIn("group:s", p._guess_judging)
        self.assertNotIn("group:s", p._guess)
        await p._guess_on_message(Event("判分期间迟到答案", uid="u3"))
        self.assertEqual(len(state["answers"]), 1)
        out = [x async for x in p.guess_cmd(Event("猜梗", "u1"))]
        self.assertIn("没结束", out[0].text)
        release.set()
        await task
        self.assertEqual(p._guess_judging, set())

    async def test_old_finish_does_not_remove_replacement_round(self):
        p = probe_for_events()
        active(p, deadline=0)
        replacement = {"starting": True}
        async def replace_at_sleep(*args):
            p._guess["group:s"] = replacement
        with patch("asyncio.sleep", side_effect=replace_at_sleep):
            await p._guess_finish("group:s")
        self.assertIs(p._guess["group:s"], replacement)
        p._guess_send.assert_not_awaited()


def official_class(root, relative, name, ns, methods=None):
    """Compile unchanged method bodies, excluding dependency-heavy imports/init."""
    path = root / relative
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == name)
    cls.bases, cls.keywords, cls.decorator_list = [], [], []
    if methods is not None:
        cls.body = [n for n in cls.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in methods]
    for node in cls.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            node.decorator_list = []
    module = ast.Module(body=[cls], type_ignores=[])
    # Framework 4.29 uses 3.11 typing; postpone annotations on project Python3.10.
    exec(compile(module, str(path), "exec", flags=__import__("__future__").annotations.compiler_flag), ns)
    return ns[name]


@unittest.skipUnless(os.environ.get("ASTRBOT_4294_SOURCE"), "set ASTRBOT_4294_SOURCE for official 4.29.4 AST dispatch integration")
class OfficialRouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(os.environ["ASTRBOT_4294_SOURCE"])
        self.p = probe_for_events()
        self.state = active(self.p, deadline=__import__("time").monotonic() + 30)
        self.calls = []
        class Empty: pass
        async def filter_handlers(event, handlers): return handlers
        async def call_handler(event, callback, **params):
            result = callback(event, **params)
            if hasattr(result, "__aiter__"):
                async for item in result:
                    event.set_result(item)
                    yield item
            else:
                await result
        self.ns = dict(re=re, enum=enum, logger=Mock(), At=At, AtAll=type("AtAll", (), {}),
                       Reply=Empty, ButtonInteraction=Empty, ButtonActionFilter=Empty,
                       PermissionTypeFilter=Empty, CommandGroupFilter=type("GroupFilter", (), {}),
                       RegexFilter=type("RegexFilter", (), {}), traceback=traceback,
                       MessageEventResult=Result, star_map={"plugin": NS(name="quiz", display_name="quiz")},
                       EventType=NS(AdapterMessageEvent=NS(name="AdapterMessageEvent")),
                       SessionPluginManager=NS(filter_handlers_by_session=filter_handlers),
                       FILTERS=[], USER_SESSIONS={}, call_handler=call_handler,
                       ProviderRequest=type("ProviderRequest", (), {}))
        official_class(self.root, "astrbot/core/platform/astr_message_event.py", "AstrMessageEvent", self.ns,
                       {"stop_event", "is_stopped", "set_result", "get_result", "clear_result", "should_call_llm"})
        base = self.ns["AstrMessageEvent"]
        self.Event = type("OfficialStopEvent", (Event,), {name: getattr(base, name) for name in
                          ("stop_event", "is_stopped", "set_result", "get_result", "clear_result", "should_call_llm")})
        cmd = official_class(self.root, "astrbot/core/star/filter/command.py", "CommandFilter", self.ns,
                             {"filter", "custom_filter_ok", "get_complete_command_names"})
        self.ns["MessageType"] = NS(GROUP_MESSAGE="GroupMessage", FRIEND_MESSAGE="FriendMessage", OTHER_MESSAGE="OtherMessage")
        self.ns["MESSAGE_TYPE_2_EVENT_MESSAGE_TYPE"] = {}
        # Execute the original ALL flag and mapping too, not an always-true filter stub.
        path = self.root / "astrbot/core/star/filter/event_message_type.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        nodes = [n for n in tree.body if not isinstance(n, ast.ImportFrom) and not isinstance(n, ast.Import)]
        self.ns["HandlerFilter"] = object
        exec(compile(ast.Module(nodes, type_ignores=[]), str(path), "exec", flags=__import__("__future__").annotations.compiler_flag), self.ns)
        all_filter = self.ns["EventMessageTypeFilter"](self.ns["EventMessageType"].ALL)
        def command_filter(name):
            f = cmd()
            f._cmpl_cmd_names = [name]
            f.custom_filter_list = []
            f.validate_and_convert_params = lambda params, types: {}
            f.handler_params = {}
            return f
        async def command(event):
            self.calls.append("command")
            event.stop_event()
        # Execute the plugin's actual registered guess_watch callback/decorator.
        class PluginFilter:
            def event_message_type(inner, flag, **kwargs):
                def decorate(fn):
                    self.watch_priority = kwargs.get("priority", 0)
                    return fn
                return decorate
        plugin_tree = ast.parse(MAIN_PATH.read_text(encoding="utf-8"))
        watch = next(n for n in ast.walk(plugin_tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "guess_watch")
        watch_ns = {"filter": PluginFilter(), "_EVENT_ALL": self.ns["EventMessageType"].ALL}
        exec(compile(ast.Module([watch], type_ignores=[]), str(MAIN_PATH), "exec", flags=__import__("__future__").annotations.compiler_flag), watch_ns)
        async def watcher(event): await watch_ns["guess_watch"](self.p, event)
        def handler(name, callback, filters, priority):
            return NS(handler=callback, handler_full_name=name, handler_name=name,
                      handler_module_path="plugin", event_filters=filters,
                      extras_configs={"priority": priority}, event_type=NS(name="AdapterMessageEvent"))
        self.handlers = [handler("watch", watcher, [all_filter], self.watch_priority),
                         handler("command", command, [command_filter("梗积分")], 0),
                         handler("alias-command", command, [command_filter("梗帮助")], 0)]
        self.ns["star_handlers_registry"] = NS(get_handlers_by_event_type=lambda *a, **kw:
                                                sorted(self.handlers, key=lambda h: -h.extras_configs["priority"]))
        waking = official_class(self.root, "astrbot/core/pipeline/waking_check/stage.py", "WakingCheckStage", self.ns, {"process"})()
        waking.ctx = NS(astrbot_config={"admins_id": [], "wake_prefix": ["/"], "plugin_set": ["*"]})
        waking.ignore_bot_self_message = waking.disable_builtin_commands = waking.ignore_at_all = False
        waking.friend_message_needs_wake_prefix = False
        waking._umo_auto_name_recorder = NS(schedule=Mock())
        star = official_class(self.root, "astrbot/core/pipeline/process_stage/method/star_request.py", "StarRequestSubStage", self.ns, {"process"})()
        process = official_class(self.root, "astrbot/core/pipeline/process_stage/stage.py", "ProcessStage", self.ns, {"process"})()
        async def agent(event):
            self.calls.append("normal-llm")
            yield None
        process.ctx = NS(astrbot_config={"provider_settings": {"enable": True}})
        process.star_request_sub_stage = star
        process.agent_sub_stage = NS(process=agent)
        self.waking, self.process = waking, process

    async def route(self, event):
        # Waking is an async coroutine in 4.29.4, process is an async generator.
        await self.waking.process(event)
        if not event.is_stopped():
            async for _ in self.process.process(event):
                pass

    async def test_screenshot_starter_does_not_reach_ordinary_llm(self):
        e = self.Event("人类高质量男性求偶视频", "u1")
        await self.route(e)
        self.assertTrue(e.is_stopped())
        self.assertEqual([a["uid"] for a in self.state["answers"]], ["u1"])
        self.assertEqual(self.calls, [])
        self.assertGreater(self.watch_priority, 0)

    async def test_other_player_wrong_answer_still_only_quiz(self):
        e = self.Event("无关答案")
        await self.route(e)
        self.assertTrue(e.is_stopped())
        self.assertEqual(len(self.state["answers"]), 1)
        self.assertEqual(self.calls, [])

    async def test_actual_prefix_strip_command_and_alias_not_swallowed(self):
        for priority in (100, -100):
            self.handlers[0].extras_configs["priority"] = priority
            for text in ("/梗积分", "/梗帮助"):
                self.calls.clear()
                e = self.Event(text)
                await self.route(e)
                self.assertEqual(e.message_str, text[1:])
                self.assertTrue(e.get_extra("handlers_parsed_params"))
                self.assertEqual(self.calls, ["command"])
        self.assertEqual(self.state["answers"], [])

    async def test_non_at_keeps_original_non_llm_group_route(self):
        e = self.Event("真的假的", at=False)
        await self.route(e)
        self.assertEqual(self.state["answers"], [])
        self.assertEqual(self.calls, [])

    async def test_should_call_llm_false_alone_does_not_cancel_default(self):
        e = self.Event("普通唤醒", scope="group:another")
        e.should_call_llm(False)
        await self.route(e)
        self.assertEqual(self.calls, ["normal-llm"])


if __name__ == "__main__":
    unittest.main()
