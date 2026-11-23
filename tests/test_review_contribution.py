"""投稿独审回归：真实临时 SQLite，远端 HTTP 完全用桩。"""
from __future__ import annotations

import asyncio
import contextlib
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from test_archive_management import Event, SUMMARY, collect
from test_ranking import _new_probe


VIDEO = "BV1xx411c7mD"
TITLE = "审查用新梗"


@contextlib.asynccontextmanager
async def response(status, payload, during_read=None):
    async def text():
        if during_read is not None:
            await during_read()
        return json.dumps(payload)

    yield SimpleNamespace(status=status, text=text)


class ContributionReviewTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="mw-review-contribution-")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        p = self.p = _new_probe(root)
        p._archive_path = root / "archive.db"
        p._submissions_path = root / "submissions.db"
        p._feedback_pending = {}
        p.config.update(archive_enable=True, contribute_enable=True, contribute_admin_only=True)
        p._scope_of = lambda event: event.scope
        p._sender_identity = lambda event: (event.uid, "tester")
        p._read_credentials = lambda: {"token": "offline"}
        p._credential_state = lambda: {
            "connected": True, "token_invalid": False, "expired": False, "expires_in_days": 30
        }
        p._local_match = mock.Mock(return_value=None)
        p._public_lookup = mock.AsyncMock(return_value=("miss", None))
        self.request = mock.Mock(side_effect=AssertionError("unexpected HTTP request"))
        self.session = SimpleNamespace(request=self.request)
        p._get_session = mock.AsyncMock(return_value=self.session)
        patcher = mock.patch.dict(
            p._wiki_request.__func__.__globals__,
            {"aiohttp": SimpleNamespace(ClientTimeout=lambda **kw: kw)},
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def rows(self, sql, args=()):
        with contextlib.closing(self.p._submissions_conn()) as conn, conn:
            return [tuple(row) for row in conn.execute(sql, args)]

    async def submit_video(self, reason="原始理由"):
        return await self.p._submit_video(VIDEO, reason, "g1", "u1", "command")

    async def test_feedback_denies_before_lookup_or_llm_and_cannot_confirm(self):
        p = self.p
        p._feedback_split = mock.Mock()
        p._feedback_propose = mock.AsyncMock()
        p._feedback_send_core = mock.AsyncMock()
        p._is_self = lambda event: False
        for text in ("/梗反馈 测试词 用法错了", "/梗反馈 确认", "确认"):
            with self.subTest(text=text):
                p._feedback_keep("g1", "u1", {"title": "测试词"})
                event = Event(text, admin=False)
                method = p.feedback_cmd if text.startswith("/") else p._feedback_on_message
                self.assertEqual(await collect(method(event)), [("text", p._refuse_manage())])
                self.assertIsNotNone(p._feedback_take("g1", "u1"))
        p._feedback_split.assert_not_called()
        p._feedback_propose.assert_not_awaited()
        p._feedback_send_core.assert_not_awaited()
        self.request.assert_not_called()

    async def test_keyword_user_and_global_quota_stop_before_lookup(self):
        p = self.p
        p.config.update(contribute_admin_only=False, contribute_daily_per_user=1)
        p._title_exists = lambda title: title == "测试词"
        p._slug_of = mock.Mock(return_value="test-slug")
        p._quota_add("create", "u1")
        result = await collect(p.contribute_keyword_cmd(Event("/梗关键词 测试词=新关键词", admin=False)))
        self.assertIn("上限 1 条", result[0][1])
        with contextlib.closing(p._submissions_conn()) as conn, conn:
            conn.executemany(
                "INSERT INTO quota(kind, ts, uid) VALUES ('create', ?, 'other')",
                [(time.time(),)] * 99,
            )
        result = await collect(p.contribute_keyword_cmd(Event("/梗关键词 测试词=新关键词", uid="u2")))
        self.assertIn("100 条/天", result[0][1])
        p._slug_of.assert_not_called()
        p._public_lookup.assert_not_awaited()
        self.request.assert_not_called()
        self.assertEqual(p._quota_count(), 100)

    async def test_upload_uses_shared_create_core_and_offloads_sqlite(self):
        p = self.p
        p._contrib_create_core = mock.AsyncMock(wraps=p._contrib_create_core)
        self.request.side_effect = lambda *a, **kw: response(202, {"request_id": "offline-review-id"})
        connection_threads = []
        open_submissions = p._submissions_conn

        def traced_conn():
            connection_threads.append(threading.get_ident())
            return open_submissions()

        p._submissions_conn = traced_conn
        result = await collect(p.contribute_upload_cmd(Event(f"/梗上传 {TITLE}={SUMMARY}")))
        self.assertIn("等待审核", result[0][1])
        p._contrib_create_core.assert_awaited_once()
        params = p._contrib_create_core.await_args.kwargs
        self.assertEqual((params["title"], params["body"], params["source"]), (TITLE, SUMMARY, "command"))
        self.assertTrue(connection_threads)
        self.assertNotIn(threading.get_ident(), connection_threads)
        self.assertEqual(self.rows("SELECT title,kind,source,content_md FROM submissions"),
                         [(TITLE, "create", "command", SUMMARY)])
        self.assertEqual(self.rows("SELECT kind,uid FROM quota"), [("create", "u1")])

    async def test_create_checks_archive_version_again_immediately_before_post(self):
        p = self.p
        self.assertTrue(p._archive_put(TITLE, SUMMARY, "search"))
        version = p._archive_material(TITLE)["version"]

        async def updated_session():
            await asyncio.to_thread(p._archive_put, TITLE, SUMMARY + " 更新。", "search")
            return self.session

        p._get_session.side_effect = updated_session
        result, status = await p._contrib_create_core(
            TITLE, SUMMARY, "g1", "来自档案", "u1", "panel", archive_term=TITLE, version=version,
        )
        self.assertEqual(status, 409)
        self.assertIn("更新", result["message"])
        p._public_lookup.assert_awaited_once_with(TITLE)
        self.request.assert_not_called()
        self.assertEqual(self.rows("SELECT * FROM submissions"), [])
        self.assertEqual(p._quota_count(), 0)

    async def test_video_busy_final_gate_drops_only_its_own_unissued_reservation(self):
        self.p._quota_add("video", "u1")
        existing = self.rows("SELECT rowid,kind,ts,uid FROM quota")
        with self.p._term_permit("不相关档案") as allowed:
            self.assertTrue(allowed)
            result, status = await self.submit_video()
        self.assertEqual(status, 409)
        self.assertIn("锁忙", result["message"])
        self.p._get_session.assert_awaited_once()
        self.request.assert_not_called()
        self.assertEqual(self.rows("SELECT * FROM video_operations"), [])
        self.assertEqual(self.rows("SELECT rowid,kind,ts,uid FROM quota"), existing)

    async def test_video_post_does_not_hold_recycle_lock_and_ambiguous_send_stays_pending(self):
        p = self.p
        self.assertTrue(p._archive_put(VIDEO, SUMMARY, "search"))
        deleted = []

        async def delete_while_http_waits():
            deleted.extend(await asyncio.to_thread(p._archive_delete, [VIDEO], True))

        self.request.side_effect = lambda *a, **kw: response(503, {}, delete_while_http_waits)
        result, status = await self.submit_video()
        self.assertEqual(deleted, [VIDEO])
        self.assertEqual(status, 502)
        self.assertIn("未知", result["message"])
        self.request.assert_called_once()
        headers = self.request.call_args.kwargs["headers"]
        self.assertEqual(self.rows("SELECT idem_key,reason,status,request_id FROM video_operations"),
                         [(headers["Idempotency-Key"], "原始理由", "pending", "")])
        self.assertEqual(self.rows("SELECT kind,uid FROM quota"), [("video", "u1")])

    async def test_video_busy_retry_keeps_previous_unknown_reservation(self):
        p = self.p
        with mock.patch.object(p, "_wiki_request", new=mock.AsyncMock(return_value=(0, {}))):
            self.assertEqual((await self.submit_video())[1], 502)
        existing_op = self.rows("SELECT * FROM video_operations")
        existing_quota = self.rows("SELECT rowid,kind,ts,uid FROM quota")
        with p._term_permit("不相关档案") as allowed:
            self.assertTrue(allowed)
            self.assertEqual((await self.submit_video("不要采用这个新理由"))[1], 409)
        self.request.assert_not_called()
        self.assertEqual(self.rows("SELECT * FROM video_operations"), existing_op)
        self.assertEqual(self.rows("SELECT rowid,kind,ts,uid FROM quota"), existing_quota)
