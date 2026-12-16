"""v2.1.1 评审修复回归：凭证竞态/异步卸载、状态并发、黑话锁、榜单后台任务、猜梗个人积分。"""
from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from test_main_regression import Probe, _service_module
from test_archive_management import Event, collect
from test_ranking import _new_probe
from test_review_commands import bare_probe

_GLOBALS = Probe._api_terms_save.__globals__
lookup_svc = _service_module("lookup_svc")
quiz_svc = _service_module("quiz_svc")


def request_body(payload):
    request = SimpleNamespace(get_json=mock.AsyncMock(return_value=payload))
    return mock.patch.dict(_GLOBALS, {"request": request, "jsonify": lambda obj: obj})


def request_args(**args):
    request = SimpleNamespace(args=args)
    return mock.patch.dict(_GLOBALS, {"request": request, "jsonify": lambda obj: obj})


def make_cred_probe(root: str) -> Probe:
    p = Probe()
    p._data_dir = Path(root)
    p._credentials_path = Path(root) / "credentials.json"
    p._write_credentials({"token": "old-token", "token_invalid": False, "client_id": "cid", "expires_at": ""})
    return p


class CredentialGuardTests(unittest.TestCase):
    def test_mark_token_invalid_only_marks_matching_or_legacy_token(self):
        with tempfile.TemporaryDirectory(prefix="mw-cred-guard-") as root:
            p = make_cred_probe(root)
            p._mark_token_invalid("stale-old-token")
            saved = json.loads(p._credentials_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["token"], "old-token")
            self.assertFalse(saved.get("token_invalid", False))
            p._mark_token_invalid("old-token")
            self.assertTrue(json.loads(p._credentials_path.read_text(encoding="utf-8"))["token_invalid"])

    def test_mark_token_invalid_without_failed_token_keeps_legacy_behavior(self):
        with tempfile.TemporaryDirectory(prefix="mw-cred-legacy-") as root:
            p = make_cred_probe(root)
            p._mark_token_invalid()
            self.assertTrue(json.loads(p._credentials_path.read_text(encoding="utf-8"))["token_invalid"])


class CredentialRaceTests(unittest.IsolatedAsyncioTestCase):
    async def test_old_request_401_does_not_kill_rotated_new_token(self):
        with tempfile.TemporaryDirectory(prefix="mw-cred-race-") as root:
            p = make_cred_probe(root)
            p._submission_by_prefix = lambda prefix: [
                {"request_id": "req-1", "checked_at": 0, "kind": "create", "title": "旧词条"}
            ]
            seen_tokens = []

            async def first_wiki(method, path, payload=None, *, token="", **kwargs):
                seen_tokens.append(token)
                # 旧请求还在路上时管理员轮换成功：文件里已经是 new-token。
                p._write_credentials(
                    {"token": "new-token", "token_invalid": False, "client_id": "cid", "expires_at": ""}
                )
                return 401, {"detail": "old token revoked"}

            p._wiki_request = first_wiki
            with request_args(request_id="req-1"):
                result, status = await p._api_contrib_request()
            self.assertEqual(status, 401)
            self.assertEqual(seen_tokens, ["old-token"])
            saved = json.loads(p._credentials_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["token"], "new-token")
            self.assertFalse(saved.get("token_invalid", False), "旧请求的 401 不得误杀刚轮换的新 token")

            async def second_wiki(method, path, payload=None, *, token="", **kwargs):
                seen_tokens.append(token)
                return 401, {"detail": "new token revoked"}

            p._wiki_request = second_wiki
            with request_args(request_id="req-1"):
                result, status = await p._api_contrib_request()
            self.assertEqual(status, 401)
            self.assertEqual(seen_tokens, ["old-token", "new-token"])
            saved = json.loads(p._credentials_path.read_text(encoding="utf-8"))
            self.assertTrue(saved["token_invalid"], "当前 token 自己收到 401 仍应标记失效")


class CredentialOffloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_credential_io_and_mark_run_off_event_loop_thread(self):
        loop_thread = threading.get_ident()
        with tempfile.TemporaryDirectory(prefix="mw-cred-offload-") as root:
            p = make_cred_probe(root)
            read_threads, write_threads, state_threads, mark_threads = [], [], [], []
            real_read, real_write = p._read_credentials, p._write_credentials
            real_state, real_mark = p._credential_state, p._mark_token_invalid

            def read():
                read_threads.append(threading.get_ident())
                return real_read()

            def write(data):
                write_threads.append(threading.get_ident())
                real_write(data)

            def state():
                state_threads.append(threading.get_ident())
                return real_state()

            def mark(failed_token=""):
                mark_threads.append(threading.get_ident())
                real_mark(failed_token)

            p._read_credentials = read
            p._write_credentials = write
            p._credential_state = state
            p._mark_token_invalid = mark

            async def rotate_ok(*args, **kwargs):
                return 200, {"token": "rotated-token", "expires_at": "2099-01-01T00:00:00+00:00"}

            p._wiki_request = rotate_ok
            with mock.patch.dict(_GLOBALS, {"jsonify": lambda obj: obj}):
                result = await p._api_contrib_rotate()
            self.assertEqual(result["status"], "ok")
            self.assertEqual(json.loads(p._credentials_path.read_text(encoding="utf-8"))["token"], "rotated-token")

            async def connect_ok(*args, **kwargs):
                return 201, {"token": "brand-new", "client_id": "cid", "expires_at": "2099-01-01T00:00:00+00:00"}

            p._wiki_request = connect_ok
            request = SimpleNamespace(
                get_json=mock.AsyncMock(return_value={
                    "client_id": "cid", "name": "测试出口", "contact": "tester@example.com"
                })
            )
            with mock.patch.dict(_GLOBALS, {"request": request, "jsonify": lambda obj: obj}):
                result = await p._api_contrib_connect()
            self.assertEqual(result["status"], "ok")
            self.assertEqual(json.loads(p._credentials_path.read_text(encoding="utf-8"))["token"], "brand-new")

            async def rotate_401(*args, **kwargs):
                return 401, {}

            p._wiki_request = rotate_401
            with mock.patch.dict(_GLOBALS, {"jsonify": lambda obj: obj}):
                result, status = await p._api_contrib_rotate()
            self.assertEqual(status, 401)
            self.assertTrue(json.loads(p._credentials_path.read_text(encoding="utf-8"))["token_invalid"])

            for name, threads in (("read", read_threads), ("write", write_threads),
                                  ("state", state_threads), ("mark", mark_threads)):
                self.assertTrue(threads, name)
                self.assertNotIn(loop_thread, threads, f"{name} 仍在事件循环线程里同步执行")


class StatePersistTests(unittest.IsolatedAsyncioTestCase):
    def _probe(self, root: str) -> Probe:
        p = Probe()
        p._state_path = Path(root) / "settings.json"
        p._state_write_lock = threading.Lock()
        p._state = {}
        return p

    async def test_set_setting_and_persist_state_concurrent_without_blocking_or_loss(self):
        with tempfile.TemporaryDirectory(prefix="mw-state-") as root:
            p = self._probe(root)
            p._state = {"seed": 1}
            entered = threading.Event()
            release = threading.Event()
            snapshots = []
            original = _GLOBALS["_write_text"]

            def slow_write(path, text):
                snapshots.append(json.loads(text))
                if len(snapshots) == 1:
                    entered.set()
                    if not release.wait(5):
                        raise TimeoutError("settings test writer timed out")
                original(path, text)

            first = None
            second = None
            watchdog = threading.Timer(5.0, release.set)
            watchdog.start()
            with mock.patch.dict(_GLOBALS, {"_write_text": slow_write}):
                try:
                    first = asyncio.create_task(p._persist_state())
                    self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                    # 工作线程卡在第一次写盘时，事件循环上的 _set_setting 必须立即成功。
                    started = time.monotonic()
                    p._set_setting("g1", "reply_style", "plain")
                    p._set_setting("", "manage_admin_only", True)
                    self.assertLess(time.monotonic() - started, 1.0,
                                    "_set_setting 被写盘阻塞，事件循环卡住")
                    second = asyncio.create_task(p._persist_state())
                    await asyncio.sleep(0)
                    self.assertFalse(second.done())
                    await asyncio.wait_for(asyncio.sleep(0.01), 1)
                finally:
                    watchdog.cancel()
                    release.set()
                    pending = [t for t in (first, second) if t is not None]
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
            expected = {
                "seed": 1,
                "groups": {"g1": {"reply_style": "plain"}},
                "manage_admin_only": True,
            }
            self.assertEqual(snapshots[-1], expected)
            self.assertEqual(json.loads(p._state_path.read_text(encoding="utf-8")), expected)

    def test_worker_save_state_serialization_is_locked_against_set_setting(self):
        with tempfile.TemporaryDirectory(prefix="mw-state-race-") as root:
            p = self._probe(root)
            p._state = {"seed": 1}
            entered = threading.Event()
            release = threading.Event()
            snapshot = []
            real_dumps = lookup_svc.json.dumps

            def slow_dumps(obj, *args, **kwargs):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("slow dumps timed out")
                text = real_dumps(obj, *args, **kwargs)
                snapshot.append(json.loads(text))
                return text

            fake_json = SimpleNamespace(dumps=slow_dumps)
            errors = []
            setter_started = threading.Event()
            setter_done = threading.Event()

            def run_save():
                try:
                    p._save_state()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            def run_setter():
                setter_started.set()
                try:
                    p._set_setting("", "reply_style", "meme")
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
                finally:
                    setter_done.set()

            watchdog = threading.Timer(5.0, release.set)
            watchdog.start()
            try:
                with mock.patch.object(lookup_svc, "json", fake_json):
                    worker = threading.Thread(target=run_save, daemon=True)
                    worker.start()
                    self.assertTrue(entered.wait(5))
                    setter = threading.Thread(target=run_setter, daemon=True)
                    setter.start()
                    self.assertTrue(setter_started.wait(5))
                    time.sleep(0.1)
                    self.assertTrue(setter.is_alive(),
                                    "_set_setting 在 worker json.dumps 期间未被快照锁挡住")
                    release.set()
                    worker.join(5)
                    setter.join(5)
                    self.assertFalse(worker.is_alive())
                    self.assertFalse(setter.is_alive())
            finally:
                watchdog.cancel()
                release.set()
            self.assertEqual(errors, [])
            self.assertEqual(snapshot, [{"seed": 1}])
            self.assertEqual(p._state["reply_style"], "meme")
            self.assertEqual(json.loads(p._state_path.read_text(encoding="utf-8")), {"seed": 1})


class TermsLockTests(unittest.IsolatedAsyncioTestCase):
    async def test_terms_save_and_delete_get_bucket_only_under_lock(self):
        p = Probe()
        p._terms_lock = asyncio.Lock()
        p._save_user_terms = mock.Mock()
        p._invalidate_term_cache = mock.Mock()
        bucket = {}
        lock_states = []

        def bucket_for(scope):
            lock_states.append(p._terms_lock.locked())
            return bucket

        p._terms_bucket = bucket_for
        with request_body({"name": "测试黑话", "meaning": "测试含义", "scope": "g1"}):
            result = await p._api_terms_save()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(lock_states, [True])
        self.assertIn("测试黑话", bucket)
        self.assertEqual(p._save_user_terms.call_count, 1)

        with request_body({"name": "测试黑话", "scope": "g1"}):
            result = await p._api_terms_delete()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(lock_states, [True, True])
        self.assertNotIn("测试黑话", bucket)
        self.assertEqual(p._save_user_terms.call_count, 2)


class RankingBackgroundTaskTests(unittest.IsolatedAsyncioTestCase):
    async def test_buffer_ranking_keeps_strong_reference_and_cleans_up(self):
        with tempfile.TemporaryDirectory(prefix="mw-bg-") as root:
            p = Probe()
            p._data_dir = Path(root)
            p._community_path = Path(root) / "community.db"
            p._rank_buffer = {("g1", f"旧梗{i}", "2026-01-01"): 1 for i in range(200)}
            p._group_seen_buffer = {}
            p._metrics = {}
            p._stats_flushing = False
            trie = Probe._TermTrie()
            trie.add("正常梗")
            p._trie_snapshot = lambda scope: (trie, None)
            p._alias_target = lambda *_: ""
            p._is_blocked = lambda *_: False
            started = asyncio.Event()
            release = asyncio.Event()

            async def flush():
                started.set()
                await release.wait()

            p._flush_stats = flush
            p._buffer_ranking("g1", "正常梗")
            tasks = p._bg_tasks
            self.assertEqual(len(tasks), 1)
            task = next(iter(tasks))
            self.assertFalse(task.done())
            await asyncio.wait_for(started.wait(), 1)
            release.set()
            await asyncio.wait_for(task, 1)
            await asyncio.sleep(0)
            self.assertNotIn(task, tasks)

    async def test_terminate_cancels_and_clears_background_flush_tasks(self):
        p, _ns = bare_probe()
        p._stats_task = p._cleanup_task = p._sync_task = p._session = None
        p._reap_sync_procs = mock.AsyncMock()
        p._sync_state = {"running": False}
        p._archive_batch_job = None
        p._archive_batch_task = None
        p._summary_tasks = {}
        p._sync_manual_task = None
        started = asyncio.Event()

        async def stuck():
            started.set()
            await asyncio.Future()

        task = asyncio.create_task(stuck())
        p._bg_tasks = {task}
        await asyncio.wait_for(started.wait(), 1)
        await p.terminate()
        self.assertTrue(task.cancelled())
        self.assertEqual(p._bg_tasks, set())

    async def test_failed_flush_rollback_tolerates_missing_first_seen(self):
        with tempfile.TemporaryDirectory(prefix="mw-rollback-") as root:
            p = Probe()
            p._data_dir = Path(root)
            p._community_path = Path(root) / "community.db"
            p._rank_buffer = {}
            p._metrics = {}
            p._stats_flushing = False
            p._group_seen_buffer = {
                "g1": {"first_seen": 7.0, "last_seen": 9.0, "msg_count": 1, "label": "群"}
            }

            def broken():
                # 刷盘失败回滚时，缓冲里已有一条并发写入的旧记录，且缺 first_seen。
                p._group_seen_buffer["g1"] = {"msg_count": 1, "last_seen": 5.0}
                raise sqlite3.OperationalError("temporary failure")

            p._community = broken
            await asyncio.to_thread(p._flush_stats_blocking)
            merged = p._group_seen_buffer["g1"]
            self.assertEqual(merged["msg_count"], 2)
            self.assertEqual(merged["first_seen"], 7.0)
            self.assertEqual(merged["last_seen"], 9.0)


class GuessScoreVisibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_personal_score_visible_beyond_top_ten_and_not_duplicated(self):
        with tempfile.TemporaryDirectory(prefix="mw-guess-score-") as root:
            p = Probe()
            p._data_dir = Path(root)
            p._community_path = Path(root) / "community.db"
            p._state = {}
            p.config = {}
            scope = "group:g1"
            p._scope_of = lambda event: scope
            p._sender_identity = lambda event: ("u11", "第十一名")
            conn = p._community()
            try:
                with conn:
                    for i in range(1, 11):
                        conn.execute(
                            "INSERT INTO guess_score(scope, uid, name, score, rounds, best, last_ts)"
                            " VALUES(?, ?, ?, ?, ?, ?, ?)",
                            (scope, p._guess_hash(scope, f"u{i}"), f"玩家{i}", 100 - i, 3, 50, 1000.0 + i),
                        )
                    conn.execute(
                        "INSERT INTO guess_score(scope, uid, name, score, rounds, best, last_ts)"
                        " VALUES(?, ?, ?, ?, ?, ?, ?)",
                        (scope, p._guess_hash(scope, "u11"), "第十一名", 5, 2, 4, 1001.0),
                    )
            finally:
                conn.close()

            def event_for(uid):
                p._sender_identity = lambda event: (uid, uid)
                return SimpleNamespace(message_str="/梗积分", plain_result=lambda text: text)

            outputs = [
                item async for item in quiz_svc.guess_score_cmd(p, event_for("u11"), asyncio=asyncio)
            ]
            text = outputs[0]
            self.assertIn("你：第十一名  5 分 / 2 局 / 最高 4 分", text)
            self.assertIn("10. 玩家10  90 分 / 3 局", text)
            self.assertNotIn("11. ", text)

            outputs = [
                item async for item in quiz_svc.guess_score_cmd(p, event_for("u1"), asyncio=asyncio)
            ]
            text = outputs[0]
            self.assertIn("你：玩家1  99 分 / 3 局 / 最高 50 分", text)
            self.assertEqual(text.count("你："), 1)

            outputs = [
                item async for item in quiz_svc.guess_score_cmd(p, event_for("nobody"), asyncio=asyncio)
            ]
            self.assertNotIn("你：", outputs[0])


class EmptyTokenGuardTests(unittest.IsolatedAsyncioTestCase):
    """复核返工：二次读取短暂失败得到空 token 时不得发无鉴权请求或误标有效凭证。"""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="mw-empty-token-")
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        p = self.p = _new_probe(root)
        p._archive_path = root / "archive.db"
        p._submissions_path = root / "submissions.db"
        p._scope_of = lambda event: event.scope
        p._sender_identity = lambda event: (event.uid, "tester")
        p.config.update(contribute_enable=True, contribute_admin_only=False)
        self.calls = []
        self.writes = []
        self.read_calls = 0
        self.valid_credentials = {"token": "good-token", "token_invalid": False, "expires_at": ""}

        def read():
            self.read_calls += 1
            if self.read_calls == 2:
                # _require_contrib 首次读到有效凭证后，请求前二次读取短暂 I/O 失败。
                return {}
            return dict(self.valid_credentials)

        p._read_credentials = read
        p._write_credentials = lambda data: self.writes.append(dict(data))

    def install_wiki(self, response):
        async def wiki(method, path, payload=None, **kwargs):
            token = kwargs.get("token", "")
            self.calls.append((method, path, payload, token, kwargs))
            if not token:
                return 401, {}
            return response

        self.p._wiki_request = wiki

    def rows(self, sql, args=()):
        with contextlib.closing(self.p._submissions_conn()) as conn:
            return [tuple(row) for row in conn.execute(sql, args)]

    def assert_rejected_before_network(self):
        self.assertEqual(self.calls, [], "空 token 不得发出无 Authorization 的站方请求")
        self.assertEqual(self.writes, [], "空 token 不得误标当前有效凭证")
        self.assertEqual(self.read_calls, 2, "拒绝路径不得再触发 _mark_token_invalid 的凭证重读")

    async def test_create_core_rejects_empty_second_read_and_recovers(self):
        p = self.p
        p._terms_recycled = lambda terms: False
        p._validate_contribution = lambda title, body: ""
        p._contrib_quota_block = lambda uid: ""
        p._local_match = lambda title, scope: None
        p._public_lookup = mock.AsyncMock(return_value=("miss", {}))
        p._submission_add = mock.Mock()
        p._quota_add = mock.Mock()
        self.install_wiki((202, {"request_id": "rid-create"}))
        result, status = await p._contrib_create_core(
            "新词条", "正文" * 30, "g1", "来自档案", "u1", "command"
        )
        self.assertEqual(status, 503)
        self.assertEqual(result["status"], "error")
        self.assertIn("凭证", result["message"])
        self.assert_rejected_before_network()
        p._submission_add.assert_not_called()
        p._quota_add.assert_not_called()

        result, status = await p._contrib_create_core(
            "新词条", "正文" * 30, "g1", "来自档案", "u1", "command"
        )
        self.assertEqual(status, 200)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.calls[0][3], "good-token")
        p._submission_add.assert_called_once()
        p._quota_add.assert_called_once()

    async def test_submit_video_empty_token_keeps_pending_and_retry_reuses_key(self):
        p = self.p
        p._terms_recycled = lambda terms: False
        self.install_wiki((202, {"request_id": "rid-video"}))
        result, status = await p._submit_video("BV1xx411c7mD", "原理由", "g1", "u1", "command")
        self.assertEqual(status, 503)
        self.assertEqual(result["status"], "error")
        self.assertIn("凭证", result["message"])
        self.assertIn("保留", result["message"])
        self.assert_rejected_before_network()

        ops = self.rows("SELECT video, reason, idem_key, status, request_id FROM video_operations")
        self.assertEqual(len(ops), 1)
        video, reason, idem, op_status, request_id = ops[0]
        self.assertEqual((video, reason, op_status, request_id), ("BV1xx411c7mD", "原理由", "pending", ""))
        self.assertTrue(idem)
        self.assertEqual(p._quota_count(), 1)
        self.assertEqual(self.rows("SELECT COUNT(*) FROM submissions")[0][0], 0)

        result, status = await p._submit_video("BV1xx411c7mD", "新理由", "g1", "u1", "command")
        self.assertEqual(status, 200)
        self.assertIn("已受理", result["message"])
        self.assertEqual(len(self.calls), 1)
        _method, _path, payload, token, kwargs = self.calls[0]
        self.assertEqual(token, "good-token")
        self.assertEqual(payload, {"video": "BV1xx411c7mD", "reason": "原理由"})
        self.assertEqual(kwargs["idem"], idem)
        self.assertEqual(p._quota_count(), 1)
        self.assertEqual(
            self.rows("SELECT status, request_id FROM video_operations"),
            [("queued", "rid-video")],
        )

    async def test_keyword_command_rejects_empty_second_read_and_recovers(self):
        p = self.p
        p._title_exists = lambda title: title == "测试词"
        p._slug_of = lambda title: "test-slug"
        p._terms_recycled = lambda terms: False
        p._public_lookup = mock.AsyncMock(return_value=("hit", {"title": "测试词", "keywords": ["旧词"]}))
        p._submission_add = mock.Mock()
        p._quota_add = mock.Mock()
        self.install_wiki((202, {"request_id": "rid-keyword"}))

        out = await collect(p.contribute_keyword_cmd(Event("/梗关键词 测试词=新关键词")))
        self.assertEqual(len(out), 1)
        self.assertIn("凭证", out[0][1])
        self.assertIn("没有提交", out[0][1])
        self.assert_rejected_before_network()
        p._submission_add.assert_not_called()
        p._quota_add.assert_not_called()

        out = await collect(p.contribute_keyword_cmd(Event("/梗关键词 测试词=新关键词")))
        self.assertEqual(len(out), 1)
        self.assertIn("已提交", out[0][1])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.calls[0][3], "good-token")
        p._submission_add.assert_called_once()
        p._quota_add.assert_called_once()

    async def test_status_command_rejects_empty_second_read_and_recovers(self):
        p = self.p
        p._submission_by_prefix = lambda prefix: [
            {"request_id": "abc12345", "checked_at": 0, "kind": "create", "title": "测试词"}
        ]
        p._submission_update = mock.Mock()
        self.install_wiki((200, {"status": "approved"}))

        out = await collect(p.contribute_status_cmd(Event("/梗投稿 状态 abc123")))
        self.assertEqual(len(out), 1)
        self.assertIn("凭证", out[0][1])
        self.assert_rejected_before_network()
        p._submission_update.assert_not_called()

        out = await collect(p.contribute_status_cmd(Event("/梗投稿 状态 abc123")))
        self.assertEqual(len(out), 1)
        self.assertIn("已通过", out[0][1])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.calls[0][0], "GET")
        self.assertEqual(self.calls[0][3], "good-token")
        p._submission_update.assert_called_once()

    async def test_feedback_command_rejects_empty_second_read_and_recovers(self):
        p = self.p
        p._terms_recycled = lambda terms: False
        p._submission_add = mock.Mock()
        p._quota_add = mock.Mock()
        self.install_wiki((202, {"request_id": "rid-feedback"}))
        record = {"title": "测试词", "slug": "test-slug", "reason": "理由", "scope": "g1"}

        out = await collect(p._feedback_submit(Event("确认"), "g1", "u1", record))
        self.assertEqual(len(out), 1)
        self.assertIn("凭证", out[0][1])
        self.assertIn("没有提交", out[0][1])
        self.assert_rejected_before_network()
        p._submission_add.assert_not_called()
        p._quota_add.assert_not_called()

        out = await collect(p._feedback_submit(Event("确认"), "g1", "u1", record))
        self.assertEqual(len(out), 1)
        self.assertIn("反馈已提交", out[0][1])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.calls[0][3], "good-token")
        p._submission_add.assert_called_once()
        p._quota_add.assert_called_once()


if __name__ == "__main__":
    unittest.main()
