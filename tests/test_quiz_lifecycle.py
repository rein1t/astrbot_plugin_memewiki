"""Real quiz generator -> owned timer -> result send, with a controlled monotonic clock.

No provider/network/server is used. Optional ASTRBOT_4294_SOURCE runs the exact
4.29.4 aiocqhttp send/parse/dispatch methods against a recording transport; it
is method integration, not an installed AstrBot/QQ adapter integration test.
"""
from __future__ import annotations

import asyncio
import os
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

from test_main_regression import Probe
from test_quiz_routing import Event, Plain, official_class, probe_for_events


class Chain:
    def __init__(self, text=""):
        self.chain = [Plain(text)]
        self.text = text


class SendEvent(Event):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.sent = []
        self.fail_send = False

    def plain_result(self, text):
        return Chain(text)

    async def send(self, message):
        # Same required object boundary as AstrBot MessageChain. Do not accept
        # a bare list (the previous fixtures silently accepted that mistake).
        text = "".join(segment.text for segment in message.chain)
        if self.fail_send:
            raise RuntimeError("transport rejected test message")
        self.sent.append(text)


class Clock:
    def __init__(self):
        self.now = 100.0
        self.waiters = []
        self.requests = asyncio.Queue()

    def monotonic(self):
        return self.now

    async def sleep(self, delay):
        future = asyncio.get_running_loop().create_future()
        self.waiters.append((self.now + delay, future))
        self.requests.put_nowait(delay)
        await future

    def advance(self, seconds):
        self.now += seconds
        for deadline, future in self.waiters:
            if deadline <= self.now and not future.done():
                future.set_result(None)


class QuizLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.p = probe_for_events()
        del self.p._guess_send  # exercise production send, never AsyncMock it
        self.p._want_image = lambda: False
        self.p._guess_names = lambda *a: {}
        self.p._guess_score_save = Mock()
        original_entry = self.p._guess_entry
        self.p._guess_entry = lambda scope: dict(note="", other="", extra=[], slug="",
                                                  **original_entry(scope))
        self.p._pick_judge_provider = lambda: None
        self.clock = Clock()
        self.tasks = []
        ns = Probe._guess_finish.__globals__
        self.logger = Mock()
        self.patches = [patch.dict(ns, time=NS(monotonic=self.clock.monotonic,
                                               time=lambda: 100000.0, time_ns=lambda: 100000000000000),
                                   asyncio=NS(**{name: getattr(asyncio, name) for name in
                                               ('create_task', 'to_thread', 'wait_for',
                                                'CancelledError', 'TimeoutError', 'gather')},
                                              sleep=self.clock.sleep), logger=self.logger)]
        self.patches[0].start()
        self.addCleanup(self.patches[0].stop)
        self.Event = SendEvent

    async def asyncTearDown(self):
        for task in self.tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def start(self, scope="group:123", before_resume=None, seconds=30):
        event = self.Event("猜梗", "u1", scope)
        generator = self.p.guess_cmd(event)
        question = await anext(generator)
        self.question = question
        self.assertTrue(question.chain)
        state = self.p._guess[scope]
        self.assertTrue(state['starting'])
        self.assertIsNone(state['task'])
        self.assertEqual(state['deadline'], 0)
        if before_resume:
            await before_resume(state)
        # The framework resumes the generator after yielding the question.
        with self.assertRaises(StopAsyncIteration):
            await anext(generator)
        self.assertFalse(state['starting'])
        self.assertEqual(state['deadline'], self.clock.now + seconds)
        self.tasks.append(state['task'])
        self.assertEqual(await asyncio.wait_for(self.clock.requests.get(), 1), seconds / 2)
        return event, state

    async def deadline(self, seconds=30):
        self.clock.advance(seconds / 2)
        self.assertEqual(await asyncio.wait_for(self.clock.requests.get(), 1), seconds / 2)
        self.clock.advance(seconds / 2)

    async def settled(self, event, state, scope="group:123", nobody=False):
        await asyncio.wait_for(state['task'], 1)
        self.assertNotIn(scope, self.p._guess)
        self.assertNotIn(scope, self.p._guess_judging)
        self.assertTrue(any(('这局没人作答' if nobody else '猜梗结果') in
                            text for text in event.sent),
                        f"settlement missing; sent={event.sent!r}; warnings={self.logger.warning.call_args_list!r}")

    async def test_no_answers_timer_sends_standard_answer(self):
        event, state = await self.start()
        await self.deadline()
        await self.settled(event, state, nobody=True)
        self.p._guess_score_save.assert_not_called()
        self.logger.warning.assert_not_called()

    async def test_only_starter_answer_scores_and_saves(self):
        event, state = await self.start()
        answer = self.Event('真的假的', 'u1', 'group:123')
        await self.p._guess_on_message(answer)
        self.assertTrue(answer.is_stopped())
        self.assertEqual([a['uid'] for a in state['answers']], ['u1'])
        self.assertEqual(event.sent, ["记下了"])
        await self.deadline()
        await self.settled(event, state)
        self.p._guess_score_save.assert_called_once()
        self.assertEqual(self.p._guess_score_save.call_args.args[1][0]['uid'], 'u1')

    async def answer(self):
        event, state = await self.start()
        ignored = self.Event('真的假的', 'u2', 'group:123', at=False)
        await self.p._guess_on_message(ignored)
        self.assertFalse(ignored.is_stopped())
        command = self.Event('/别的命令', 'u2', 'group:123')
        await self.p._guess_on_message(command)
        self.assertFalse(command.is_stopped())
        valid = self.Event('真的假的', 'u2', 'group:123')
        await self.p._guess_on_message(valid)
        self.assertTrue(valid.is_stopped())
        self.assertEqual(len(state['answers']), 1)
        return event, state

    async def test_valid_answer_no_provider_finishes_and_saves(self):
        event, state = await self.answer()
        await self.deadline()
        await self.settled(event, state)
        self.p._guess_score_save.assert_called_once()

    async def test_provider_exception_falls_back_and_finishes(self):
        self.p._pick_judge_provider = lambda: NS(text_chat=AsyncMock(side_effect=RuntimeError('test provider failure')))
        event, state = await self.answer()
        await self.deadline()
        await self.settled(event, state)
        self.assertTrue(self.logger.info.called)

    async def test_real_timeout_cancels_pending_provider_and_clears_judging(self):
        entered, cancelled = asyncio.Event(), asyncio.Event()
        async def pending(**kwargs):
            entered.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()
        self.p._pick_judge_provider = lambda: NS(text_chat=pending)
        original = asyncio.wait_for
        deadlines = []
        async def short_timeout(awaitable, timeout):
            deadlines.append(timeout)
            return await original(awaitable, 0.01)
        with patch.dict(Probe._judge_round.__globals__, asyncio=NS(wait_for=short_timeout,
                        TimeoutError=asyncio.TimeoutError, CancelledError=asyncio.CancelledError,
                        sleep=self.clock.sleep, to_thread=asyncio.to_thread)):
            # guess_cmd also needs create_task in this shared namespace.
            Probe._judge_round.__globals__['asyncio'].create_task = asyncio.create_task
            event, state = await self.answer()
            await self.deadline()
            await asyncio.wait_for(entered.wait(), 1)
            self.assertIn('group:123', self.p._guess_judging)
            await self.settled(event, state)
        self.assertTrue(cancelled.is_set())
        self.assertEqual(deadlines, [8])
        self.logger.info.assert_called_with('[memewiki] 猜梗判分超时，改用本地关键词评分')

    async def test_external_cancel_during_judging_cancels_provider(self):
        entered, cancelled = asyncio.Event(), asyncio.Event()
        async def pending(**kwargs):
            entered.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()
        self.p._pick_judge_provider = lambda: NS(text_chat=pending)
        event, state = await self.answer()
        await self.deadline()
        await asyncio.wait_for(entered.wait(), 1)
        state['task'].cancel()
        with self.assertRaises(asyncio.CancelledError):
            await state['task']
        self.assertTrue(cancelled.is_set())
        self.assertNotIn('group:123', self.p._guess_judging)
        self.assertFalse(any(marker in text for text in event.sent
                             for marker in ('猜梗结果', '标准答案', '排名', '这局没人')))
        self.p._guess_score_save.assert_not_called()

    async def test_send_failure_does_not_leak_state_or_unhandled_task(self):
        event, state = await self.start()
        event.fail_send = True
        await self.deadline()
        await asyncio.wait_for(state['task'], 1)
        self.assertNotIn('group:123', self.p._guess)
        self.assertFalse(self.p._guess_judging)
        self.assertTrue(self.logger.warning.called)
        self.assertIsNone(state['task'].exception())

    async def test_replacement_and_cross_group_are_not_removed_by_old_timer(self):
        event, state = await self.start()
        other, other_state = await self.start('group:456')
        replacement = {'replacement': True}
        self.p._guess['group:123'] = replacement
        await self.deadline()
        await asyncio.gather(state['task'], other_state['task'])
        self.assertIs(self.p._guess['group:123'], replacement)
        self.assertNotIn('group:456', self.p._guess)
        self.assertFalse(any('标准答案' in text for text in event.sent))
        self.assertTrue(any('标准答案' in text for text in other.sent))


@unittest.skipUnless(os.environ.get('ASTRBOT_4294_SOURCE'),
                     'set ASTRBOT_4294_SOURCE for original 4.29.4 send integration')
class OfficialSendLifecycleTests(QuizLifecycleTests):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        root = Path(os.environ['ASTRBOT_4294_SOURCE'])
        # Supply only imported types and the external transport boundary. The
        # original send_message/parse/dispatch bodies below remain unchanged.
        empty_types = {name: type(name, (), {}) for name in
                       ('Node', 'Nodes', 'File', 'At', 'ActionRow', 'Button')}
        ns = dict(Plain=Plain, Event=dict, MessageChain=Chain, asyncio=asyncio, **empty_types)
        official = official_class(root,
            'astrbot/core/platform/sources/aiocqhttp/aiocqhttp_message_event.py',
            'AiocqhttpMessageEvent', ns,
            {'send_message', '_parse_onebot_json', '_dispatch_send'})
        async def segment_to_dict(segment):
            return {'type': 'text', 'data': {'text': segment.text}}
        official.send_message = classmethod(official.send_message)
        official._dispatch_send = classmethod(official._dispatch_send)
        official._parse_onebot_json = staticmethod(official._parse_onebot_json)
        official._from_segment_to_dict = staticmethod(segment_to_dict)
        class OfficialEvent(SendEvent):
            async def send(self, message):
                async def record(**payload):
                    if self.fail_send:
                        raise RuntimeError('transport rejected test message')
                    self.sent.append(''.join(seg['data']['text'] for seg in payload['message']))
                await official.send_message(NS(send_group_msg=record), message,
                                            is_group=True, session_id=self.get_group_id())
        self.Event = OfficialEvent
