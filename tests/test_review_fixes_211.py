"""v2.1.1 评审修复回归：凭证竞态/异步卸载、状态并发、黑话锁、榜单后台任务、猜梗个人积分。"""
from __future__ import annotations

import asyncio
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


if __name__ == "__main__":
    unittest.main()
