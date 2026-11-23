"""命令、配置与热重载回归：AST 加载生产方法，不启动进程或插件。"""
from __future__ import annotations

import ast
import asyncio
import builtins
import contextlib
import importlib
import json
import re
import sys
import tempfile
import threading
import time
import unittest
from collections import deque
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock


ROOT = Path(__file__).resolve().parents[1]
package = type(sys)("mw_review_commands_test")
package.__path__ = [str(ROOT)]
sys.modules[package.__name__] = package
quiz_svc = importlib.import_module(package.__name__ + ".services.quiz_svc")
sync_svc = importlib.import_module(package.__name__ + ".services.sync_svc")
community_svc = importlib.import_module(package.__name__ + ".services.community_svc")
contrib_svc = importlib.import_module(package.__name__ + ".services.contrib_svc")
lookup_svc = importlib.import_module(package.__name__ + ".services.lookup_svc")
webui_svc = importlib.import_module(package.__name__ + ".services.webui_svc")
TREE = ast.parse((ROOT / "main.py").read_text(encoding="utf-8"))
MEME_WIKI = next(n for n in TREE.body if isinstance(n, ast.ClassDef) and n.name == "MemeWiki")
CONSTANTS = {"_LEGACY_CONFIG", "_LEGACY_MISSING", "SYNC_SUMMARY_PREFIX"}
CLASS_CONSTANTS = {"_WAKE_WORDS", "_AT_MENTION", "_EDGE_CHARS"}
METHODS = set("""
    __init__ _api_sync _run_sync _run_sync_process _run_sync_process_blocking
    _track_sync_handle _untrack_sync_handle _kill_sync_tree initialize terminate
    _cfg _flat_config _migrate_flat_config _truthy _setting _group_setting _group_settings
    _manage_only _may_manage _refuse_manage slang_cmd meme_cmd _clip _entry_text
    _guess_on guess_cmd _guess_ranking _cleanup_all _wake_words _strip_mentions _clean_text
""".split())


def selected_assign(node, names):
    return isinstance(node, ast.Assign) and any(
        isinstance(t, ast.Name) and t.id in names for t in node.targets
    )


def probe_type(**globals_):
    class Star:
        def __init__(self, context):
            self.context = context

        _load_state = _migrate_legacy_data = _load_local_index = lambda self: None
        _register_web_apis = lambda self: None
        _load_slang = _load_user_terms = lambda self: {}

    async def json_body(request):
        return await request.get_json(silent=True)

    nodes = [n for n in TREE.body if selected_assign(n, CONSTANTS)]
    nodes.extend(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                 and n.name in {"_day_str", "_source_video_line"})
    body = []
    for node in MEME_WIKI.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in METHODS:
            cloned = ast.parse(ast.unparse(node)).body[0]
            cloned.decorator_list = [
                d for d in cloned.decorator_list
                if isinstance(d, ast.Name) and d.id in {"staticmethod", "classmethod"}
            ]
            body.append(cloned)
        elif selected_assign(node, CLASS_CONSTANTS):
            body.append(node)
    nodes.append(ast.ClassDef(name="Probe", bases=[ast.Name(id="Star", ctx=ast.Load())],
                              keywords=[], decorator_list=[], body=body, type_params=[]))
    # These fakes intercept the local imports too; no process API is real, even if a regression
    # passes zero/negative IDs to getpgid or takes the wrong platform branch.
    fake_os = NS(name="posix", environ={}, getpid=Mock(return_value=2),
                 getpgid=Mock(return_value=900), getpgrp=Mock(return_value=2), killpg=Mock())
    fake_signal = NS(SIGKILL=9)

    def import_stub(name, *args, **kwargs):
        if name == "os":
            return fake_os
        if name == "signal":
            return fake_signal
        return builtins.__import__(name, *args, **kwargs)

    ns = dict(
        __builtins__={**vars(builtins), "__import__": import_stub}, Star=Star,
        asyncio=asyncio, contextlib=contextlib, re=re, time=time, threading=threading,
        os=fake_os, Path=Path, deque=deque, BUNDLED_DB_PATH=Path("unused"), logger=Mock(),
        subprocess=NS(PIPE=-1, STDOUT=-2, Popen=Mock(), run=Mock()),
        SYNC_SCRIPT=NS(exists=lambda: True), SYNC_HARD_TIMEOUT=10.0,
        jsonify=lambda payload: payload, request=NS(get_json=AsyncMock(return_value={"full": True})),
        _json_body=json_body, quiz_svc=quiz_svc, sync_svc=sync_svc, community_svc=community_svc,
        contrib_svc=contrib_svc, lookup_svc=lookup_svc, webui_svc=webui_svc,
    )
    ns.update(globals_)
    exec(compile(ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[])),
                 str(ROOT / "main.py"), "exec"), ns)
    return ns["Probe"], ns


def bare_probe(**globals_):
    cls, ns = probe_type(**globals_)
    return object.__new__(cls), ns


def fake_process(pid=900, returncode=None):
    return NS(pid=pid, returncode=returncode, kill=Mock(), wait=AsyncMock(return_value=0),
              communicate=AsyncMock())


class SyncTreeTests(unittest.TestCase):
    def test_invalid_pids_do_not_touch_process_apis(self):
        p, ns = bare_probe()
        for pid in (None, 0, -9, "not a pid"):
            with self.subTest(pid=pid):
                proc = fake_process(pid)
                p._kill_sync_tree(proc)
                proc.kill.assert_not_called()
        ns["os"].getpgid.assert_not_called()
        ns["os"].getpgrp.assert_not_called()
        ns["os"].killpg.assert_not_called()
        ns["subprocess"].run.assert_not_called()

    def test_reaped_posix_leader_still_kills_its_group(self):
        p, ns = bare_probe()
        ns["os"].getpgid.side_effect = ProcessLookupError
        proc = fake_process(returncode=0)
        p._kill_sync_tree(proc)
        ns["os"].getpgid.assert_called_once_with(proc.pid)
        ns["os"].killpg.assert_called_once_with(proc.pid, 9)
        proc.kill.assert_not_called()

    def test_unsafe_group_or_failed_group_kill_uses_process_fallback(self):
        p, ns = bare_probe()
        fake_os = ns["os"]
        for pgid in (0, 1, fake_os.getpgrp.return_value):
            with self.subTest(pgid=pgid):
                fake_os.getpgid.return_value = pgid
                proc = fake_process()
                p._kill_sync_tree(proc)
                fake_os.killpg.assert_not_called()
                proc.kill.assert_called_once_with()
        fake_os.getpgid.return_value = 900
        fake_os.killpg.side_effect = PermissionError
        proc = fake_process()
        p._kill_sync_tree(proc)
        proc.kill.assert_called_once_with()


class AsyncCommandTests(unittest.IsolatedAsyncioTestCase):
    async def test_pending_panel_sync_is_not_replaced_and_cancel_resets_state(self):
        ready = asyncio.Event()
        proc = fake_process()

        async def communicate():
            ready.set()
            await asyncio.Future()

        proc.communicate.side_effect = communicate
        spawn = AsyncMock(return_value=proc)
        p, ns = bare_probe(asyncio=NS(**{**vars(asyncio), "create_subprocess_exec": spawn}))
        p._sync_lock = asyncio.Lock()
        p._sync_manual_task = None
        p._sync_state = {"running": False, "log": deque()}
        p._sync_cmd = Mock(return_value=["fake-sync"])
        self.assertEqual(await p._api_sync(), {"status": "started", "full": True})
        task = p._sync_manual_task
        self.assertFalse(p._sync_lock.locked(), "the first request has not been scheduled")
        self.assertEqual(await p._api_sync(), ({"status": "busy"}, 409))
        self.assertIs(p._sync_manual_task, task)
        await asyncio.wait_for(ready.wait(), 1)
        self.assertTrue(p._sync_state["running"])
        self.assertTrue(spawn.await_args.kwargs["start_new_session"])
        ns["os"].getpgid.side_effect = ProcessLookupError
        proc.returncode = 0  # the leader exited, but the group can still have children
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(p._sync_state["running"])
        self.assertGreater(p._sync_state["finished_at"], 0)
        self.assertFalse(p._sync_lock.locked())
        self.assertEqual(p._sync_procs, [])
        self.assertIsNone(p._sync_proc)
        ns["os"].killpg.assert_called_once_with(proc.pid, 9)
        proc.wait.assert_awaited_once_with()

    async def test_sync_cancel_while_spawning_still_reaps_late_process_group(self):
        spawning, released = asyncio.Event(), asyncio.Event()
        proc = fake_process(returncode=0)

        async def spawn(*args, **kwargs):
            spawning.set()
            await released.wait()
            return proc

        p, ns = bare_probe(asyncio=NS(**{**vars(asyncio), "create_subprocess_exec": spawn}))
        ns["os"].getpgid.side_effect = ProcessLookupError
        task = asyncio.create_task(p._run_sync_process(["fake-sync"], {}))
        await asyncio.wait_for(spawning.wait(), 1)
        task.cancel()
        released.set()
        with self.assertRaises(asyncio.CancelledError):
            await task
        ns["os"].killpg.assert_called_once_with(proc.pid, 9)
        proc.wait.assert_awaited_once_with()
        proc.communicate.assert_not_awaited()
        self.assertEqual(p._sync_gen, 1)

    async def test_stale_popen_thread_uses_same_orphan_group_cleanup(self):
        p, ns = bare_probe()
        proc = fake_process(returncode=0)
        proc.communicate = Mock(return_value=("", None))
        ns["subprocess"].Popen.return_value = proc
        ns["os"].getpgid.side_effect = ProcessLookupError
        p._sync_gen = 1
        self.assertEqual(await asyncio.to_thread(p._run_sync_process_blocking,
                                                 ["fake-sync"], {}, 0), (-1, ""))
        ns["os"].killpg.assert_called_once_with(proc.pid, 9)
        proc.communicate.assert_called_once_with(timeout=10)
        self.assertTrue(ns["subprocess"].Popen.call_args.kwargs["start_new_session"])
        self.assertEqual(p._sync_procs, [])

    async def test_hot_reload_cancels_cleanup_active_and_judging_tasks(self):
        cleanup_started, judging_started = asyncio.Event(), asyncio.Event()

        async def offload(func, *args, **kwargs):
            if func is p._cleanup_all:
                cleanup_started.set()
                await asyncio.Future()
            return func(*args, **kwargs)

        async def wait_round():
            await asyncio.Future()

        async def judge(scope):
            p._guess_judging.add(scope)
            p._guess.pop(scope)
            judging_started.set()
            await asyncio.Future()

        async def render(*args):
            yield "question"

        p, _ = bare_probe(asyncio=NS(**{**vars(asyncio), "to_thread": offload}))
        p._stats_task, p._cleanup_task, p._sync_task, p._session = (None,) * 4
        p._stats_loop = wait_round
        p._migrate_flat_config = AsyncMock()
        p._cleanup_all = Mock(side_effect=AssertionError("do not open the community DB"))
        p._reap_sync_procs = AsyncMock()
        p._scope_of = lambda e: e.scope
        p._sender_identity = lambda e: ("u1", "玩家")
        p._guess = {}
        p._guess_judging = set()
        p._guess_last_end, p._guess_recent, p._guess_rounds = {}, {}, {}
        p.config, p._state = {}, {}
        p._guess_entry = Mock(return_value={"title": "离线题"})
        p._guess_seconds = lambda: 30
        p._guess_quiz_spec = lambda *_: ({}, "question")
        p._guess_finish, p._rich = judge, render
        await p.initialize()
        await asyncio.wait_for(cleanup_started.wait(), 1)
        cleanup = p._cleanup_task
        await p.initialize()
        self.assertIs(p._cleanup_task, cleanup)
        event = NS(message_str="/猜梗", scope="group:judging")
        self.assertEqual([x async for x in p.guess_cmd(event)], ["question"])
        await asyncio.wait_for(judging_started.wait(), 1)
        self.assertNotIn(event.scope, p._guess)
        judging, = p._guess_tasks
        active = asyncio.create_task(wait_round())
        p._guess["group:active"] = {"task": active}
        await p.terminate()
        self.assertTrue(all(task.cancelled() for task in (cleanup, active, judging)))
        self.assertIsNone(p._cleanup_task)
        self.assertEqual((p._guess, p._guess_judging, p._guess_tasks), ({}, set(), set()))
        self.assertEqual([x async for x in p.guess_cmd(event)], [])
        p._guess_entry.assert_called_once()

    async def test_private_implicit_global_slang_checks_configured_permissions(self):
        p, _ = bare_probe()
        p.config, p._state, p._user_terms = {}, {}, {}
        p._scope_of = lambda _event: ""
        p._sender_identity = lambda _event: ("u1", "小明")
        p._terms_lock = asyncio.Lock()
        p._save_user_terms = Mock()
        p._invalidate_term_cache = Mock()
        event = NS(message_str="/黑话 瓜果 自定义含义", plain_result=lambda text: text,
                   is_admin=Mock(return_value=False))
        self.assertEqual([x async for x in p.slang_cmd(event)], [p._refuse_manage()])
        self.assertEqual(p._user_terms, {})
        p._save_user_terms.assert_not_called()
        p.config = {"community": {"manage_admin_only": False}}
        self.assertIn("全局", (await anext(p.slang_cmd(event))))
        self.assertEqual(p._user_terms["瓜果"]["meaning"], "自定义含义")
        p._save_user_terms.assert_called_once()

    async def test_flat_config_migration_keeps_native_saver_and_is_idempotent(self):
        class Config(dict):
            save_config_async = AsyncMock(return_value=True)

        cls, _ = probe_type()
        config = Config(inject_budget_chars=1800, reply_style="plain",
                        basic={"inject_budget_chars": 1200, "reply_style": "meme"})
        with tempfile.TemporaryDirectory() as temp:
            cls._resolve_data_dir = lambda self: Path(temp)
            p = cls(NS(), config)
        self.assertIs(p.config, config)
        self.assertIs(p._raw_config, config)
        await p._migrate_flat_config()
        await p._migrate_flat_config()
        self.assertEqual(config["basic"], {"inject_budget_chars": 1800, "reply_style": "meme"})
        self.assertEqual((config["inject_budget_chars"], config["reply_style"]), (1200, "joke"))
        config.save_config_async.assert_awaited_once_with()

    async def test_full_multiword_title_and_valid_sync_guidance(self):
        p, _ = bare_probe()
        p._scope_of = lambda e: "group:test"
        p._sender_identity = lambda e: ("u1", "玩家")
        p._guess, p._guess_judging = {}, set()
        p._local_exact = Mock(return_value={"reason": "标题"})
        p._pick_data = lambda *_: {"title": "Absolute Cinema"}

        async def reply(_event, data):
            yield data["title"]

        p._entry_reply = reply
        event = NS(message_str="/MeMe Absolute Cinema", plain_result=lambda text: text)
        self.assertEqual([x async for x in p.meme_cmd(event, "Absolute")], ["Absolute Cinema"])
        p._local_exact.assert_called_once_with("Absolute Cinema", "group:test")
        p.config, p._state, p._guess_last_end, p._guess_rounds = {}, {}, {}, {}
        p._guess_entry = Mock(return_value=None)
        event.message_str = "/猜梗"
        rows = [x async for x in p.guess_cmd(event)]
        self.assertIn("WebUI", rows[0])
        self.assertIn("「同步」", rows[0])
        self.assertNotIn("/梗同步", rows[0])


class ConfigAndTextTests(unittest.TestCase):
    def test_guess_setting_precedence_and_ranking_retention(self):
        p, _ = bare_probe()
        p.config = {"game": {"guess_enable": False}, "community": {"ranking_keep_days": 14}}
        p._state = {}
        self.assertFalse(p._guess_on("group:1"))
        p._state["guess"] = True
        self.assertTrue(p._guess_on("group:1"))
        p._state["groups"] = {"group:1": {"guess": False}}
        self.assertFalse(p._guess_on("group:1"))
        self.assertTrue(p._guess_on("group:2"))
        p._cleanup_community = Mock()
        p._cleanup_all()
        p._cleanup_community.assert_called_once_with(14)
        p.config["community"]["ranking_keep_days"] = 1
        p._cleanup_all()
        p._cleanup_community.assert_called_with(7)
        p.config.clear()
        p._cleanup_all()
        p._cleanup_community.assert_called_with(400)

    def test_schema_keeps_invisible_legacy_keys(self):
        schema = json.loads((ROOT / "_conf_schema.json").read_text(encoding="utf-8"))
        for key, default in (("inject_budget_chars", 1200), ("reply_style", "joke")):
            with self.subTest(key=key):
                self.assertIs(schema[key]["invisible"], True)
                self.assertEqual(schema[key]["default"], default)
        legacy_style = schema["reply_style"]
        self.assertEqual(legacy_style["type"], "string")
        self.assertEqual(legacy_style["options"], schema["basic"]["items"]["reply_style"]["options"])

    def test_lite_text_has_newlines_and_uses_current_host_wake_prefix(self):
        p, _ = bare_probe()
        data = {"title": "题名", "usage": "用法", "tags": ["标签"]}
        self.assertEqual(p._entry_text(data, lite=True).splitlines(),
                         ["【梗百科】题名", "标签：标签", "【怎么用 / 怎么接】", "用法"])
        cfg = {"wake_prefix": ["小", "小助手", "!", " ", None]}
        p.context = NS(get_config=lambda: cfg)
        self.assertEqual(p._clean_text("小助手：题名"), "题名")
        self.assertEqual(p._wake_words(), ("小助手", "小"))
        self.assertEqual(p._clean_text("鲸鱼的传说"), "鲸鱼的传说")
        cfg["wake_prefix"] = "helper"
        self.assertEqual(p._clean_text("helper 题名"), "题名")
        self.assertEqual(p._clean_text("helperword"), "helperword")
        p._WAKE_WORDS = ("覆盖",)
        self.assertEqual(p._clean_text("覆盖 题名"), "题名")
        self.assertEqual(p._clean_text("helper 题名"), "helper 题名")

    def test_speed_bonus_uses_earliest_qualified_answer_not_best_answer_time(self):
        p, _ = bare_probe()
        early = {"uid": "a", "score": 2, "ts": 10, "seq": 1}
        fastest_competitor = {"uid": "b", "score": 2, "ts": 10, "seq": 2}
        best = {"uid": "a", "score": 3, "ts": 20, "seq": 3}
        ranked = p._guess_ranking([best, fastest_competitor, early])
        self.assertEqual(ranked, [{**best, "total": 4}, {**fastest_competitor, "total": 2}])
        self.assertEqual(p._guess_ranking([early, best]), [{**best, "total": 3}])
