"""Quiz output/default acceptance: production lifecycle, controlled clock, no network."""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock

from PIL import Image
from test_main_regression import Probe, ROOT
import test_quiz_lifecycle as lifecycle


class OutputEvent(lifecycle.SendEvent):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.results = []

    def image_result(self, path):
        result = lifecycle.Chain()
        result.kind, result.path = "image", path
        result.chain = [NS(text="", image_path=path)]
        return result

    async def send(self, message):
        await super().send(message)  # accesses .chain, rejects a bare list
        self.results.append(message)


class QuizOutputTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = lifecycle.QuizLifecycleTests.asyncSetUp
    asyncTearDown = lifecycle.QuizLifecycleTests.asyncTearDown
    start = lifecycle.QuizLifecycleTests.start
    deadline = lifecycle.QuizLifecycleTests.deadline

    async def run_output(self, mode, uid=None, broken=False):
        self.Event = getattr(self, "OutputEvent", OutputEvent)
        self.p._want_image = Probe._want_image.__get__(self.p)
        self.p._cfg = lambda key, default=None: mode if key == "reply_mode" else default
        self.p._pick_judge_provider = Mock(side_effect=AssertionError("no provider for empty answers")) if uid is None else lambda: None
        with tempfile.TemporaryDirectory(prefix="card30-output-") as tmp:
            self.p._cards_dir = Path(tmp)
            real_render = self.p._render_doc
            renderer = Mock(side_effect=RuntimeError("test render failure") if broken else real_render)
            self.p._render_doc = renderer
            event, state = await self.start()
            # Verify answer body cannot leak before the owned deadline.
            self.assertFalse(event.results)
            if uid is not None:
                await self.p._guess_on_message(self.Event("真的假的", uid, "group:123"))
                self.assertEqual([a["uid"] for a in state["answers"]], [uid])
            renderer.reset_mock()
            await self.deadline()
            await asyncio.wait_for(state["task"], 2)
            self.assertNotIn("group:123", self.p._guess)
            self.assertNotIn("group:123", self.p._guess_judging)
            result = event.results[-1]
            if mode == "image" and not broken:
                self.assertEqual(getattr(result, "kind", "text"), "image")
                renderer.assert_called_once()
                kind, spec = renderer.call_args.args
                self.assertEqual(kind, "quiz_result")
                answer = self.p._entry_text(state["row"], for_llm=False, full=True)
                self.assertIn(answer, [s.get("text") for s in spec["sections"]])
                self.assertEqual(any(s.get("title") == "排名" for s in spec["sections"]), uid is not None)
                with Image.open(result.path) as image:
                    self.assertEqual(image.format, "PNG")
                    self.assertEqual(image.width, 900)
            else:
                self.assertNotEqual(getattr(result, "kind", "text"), "image")
                self.assertIn("标准答案", result.text)
                self.assertIn(self.p._entry_text(state["row"], for_llm=False, full=True), result.text)
                if mode == "text":
                    renderer.assert_not_called()
                else:
                    renderer.assert_called_once()
            self.assertTrue(result.chain)
            if uid is None:
                self.p._pick_judge_provider.assert_not_called()
                self.p._guess_score_save.assert_not_called()
            else:
                self.p._guess_score_save.assert_called_once()
                ranked = self.p._guess_score_save.call_args.args[1]
                self.assertEqual(ranked[0]["uid"], uid)
                self.assertEqual(ranked[0]["total"], 3)

    async def test_empty_image(self):
        await self.run_output("image")

    async def test_empty_text(self):
        await self.run_output("text")

    async def test_empty_render_failure(self):
        await self.run_output("image", broken=True)

    async def test_starter_image(self):
        await self.run_output("image", "u1")

    async def test_starter_text(self):
        await self.run_output("text", "u1")

    async def test_starter_render_failure(self):
        await self.run_output("image", "u1", broken=True)

    async def test_other_image(self):
        await self.run_output("image", "u2")

    async def test_other_text(self):
        await self.run_output("text", "u2")

    async def test_other_render_failure(self):
        await self.run_output("image", "u2", broken=True)

    async def check_duration_boundary(self, seconds, config):
        del self.p._guess_seconds  # production runtime fallback, not fixture's explicit 30
        self.p._cfg = Probe._cfg.__get__(self.p)
        self.p.config = config
        event, state = await self.start(seconds=seconds)
        self.assertEqual(state["seconds"], seconds)
        self.assertIn(str(seconds), self.question.text)
        self.clock.advance(seconds / 2 - 0.001)
        self.assertFalse(event.sent)
        self.clock.advance(0.001)
        self.assertEqual(await asyncio.wait_for(self.clock.requests.get(), 1), seconds / 2)
        self.assertTrue(event.sent)
        self.assertFalse(any("标准答案" in text for text in event.sent))
        self.clock.advance(seconds / 2 - 0.001)
        valid = self.Event("真的假的", "u1", "group:123")
        await self.p._guess_on_message(valid)
        self.assertTrue(valid.is_stopped())
        self.clock.advance(0.001)
        late = self.Event("回答乙", "u1", "group:123")
        await self.p._guess_on_message(late)
        self.assertFalse(late.is_stopped())
        await asyncio.wait_for(state["task"], 2)
        self.assertEqual(len(state["answers"]), 1)
        self.assertNotIn("group:123", self.p._guess)
        self.assertFalse(self.p._guess_judging)
    async def test_default_60_midpoint_deadline_and_boundary(self):
        await self.check_duration_boundary(60, {})

    async def test_explicit_30_midpoint_deadline_and_boundary(self):
        await self.check_duration_boundary(30, {"game": {"guess_seconds": 30}})

    async def test_starter_persists_hashed_score_and_top(self):
        with tempfile.TemporaryDirectory(prefix="card30-score-") as tmp:
            self.p._data_dir = Path(tmp)
            self.p._community_path = Path(tmp) / "community.db"
            self.p._guess_score_save = Probe._guess_score_save.__get__(self.p)
            event, state = await self.start()
            await self.p._guess_on_message(self.Event("真的假的", "u1", "group:123"))
            await self.deadline()
            await asyncio.wait_for(state["task"], 2)
            top = self.p._guess_top("group:123", 10)
            self.assertEqual([(r["uid"], r["score"], r["rounds"]) for r in top],
                             [(self.p._guess_hash("group:123", "u1"), 3, 1)])
            self.assertNotIn("u1", Path(self.p._community_path).read_bytes().decode("latin1"))


@unittest.skipUnless(os.environ.get("ASTRBOT_4294_SOURCE"),
                     "set ASTRBOT_4294_SOURCE for official image/text send method integration")
class OfficialQuizOutputTests(QuizOutputTests):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        root = Path(os.environ["ASTRBOT_4294_SOURCE"])
        empty_types = {name: type(name, (), {}) for name in
                       ("Node", "Nodes", "File", "At", "ActionRow", "Button")}
        ns = dict(Plain=lifecycle.Plain, Event=dict, MessageChain=lifecycle.Chain,
                  asyncio=asyncio, **empty_types)
        official = lifecycle.official_class(root,
            "astrbot/core/platform/sources/aiocqhttp/aiocqhttp_message_event.py",
            "AiocqhttpMessageEvent", ns,
            {"send_message", "_parse_onebot_json", "_dispatch_send"})

        async def segment_to_dict(segment):
            # External component serialization is a stub, not a real QQ upload.
            if hasattr(segment, "image_path"):
                return {"type": "image", "data": {"file": segment.image_path}}
            return {"type": "text", "data": {"text": segment.text}}

        official.send_message = classmethod(official.send_message)
        official._dispatch_send = classmethod(official._dispatch_send)
        official._parse_onebot_json = staticmethod(official._parse_onebot_json)
        official._from_segment_to_dict = staticmethod(segment_to_dict)

        class OfficialOutputEvent(OutputEvent):
            async def send(self, message):
                async def record(**payload):
                    expected = "image" if getattr(message, "kind", "text") == "image" else "text"
                    assert payload["message"][0]["type"] == expected, payload
                    if expected == "image":
                        assert Path(payload["message"][0]["data"]["file"]).is_file()
                await official.send_message(NS(send_group_msg=record), message,
                                            is_group=True, session_id=self.get_group_id())
                await super().send(message)
        self.OutputEvent = OfficialOutputEvent


class QuizDefaultsTests(unittest.TestCase):
    def test_runtime_default_invalid_and_explicit_range(self):
        for value, expected in ((None, 60), ("bad", 60), ("", 60), (0, 60), ("30", 30), (30, 30), (15, 15), (300, 300), (1, 15), (301, 300)):
            with self.subTest(value=value):
                p = Probe()
                p._cfg = lambda key, default=None: value
                self.assertEqual(p._guess_seconds(), expected)

    def test_nested_old_top_config_and_shared_reply_mode(self):
        cases = [({}, 60, True),
                 ({"guess_seconds": 30, "reply_mode": "text"}, 30, False),
                 ({"game": {"guess_seconds": 30}}, 30, True),
                 ({"guess_seconds": 30, "game": {"guess_seconds": "90"},
                   "reply_mode": "text", "basic": {"reply_mode": "image"}}, 90, True),
                 ({"reply_mode": "image", "basic": {"reply_mode": "text"}}, 60, False)]
        for config, seconds, image in cases:
            with self.subTest(config=config):
                p = Probe()
                p.config = config
                self.assertEqual(p._guess_seconds(), seconds)
                self.assertEqual(p._want_image(), image)

    def test_schema_default_is_60(self):
        schema = json.loads((ROOT / "_conf_schema.json").read_text(encoding="utf-8"))
        self.assertEqual(schema["game"]["items"]["guess_seconds"]["default"], 60)
