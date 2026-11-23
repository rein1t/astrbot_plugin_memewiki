"""别名写盘、POST 形状、字体和标签目录的离线回归。"""
from __future__ import annotations

import asyncio
import json
import os
import stat
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from test_main_regression import Probe


_GLOBALS = Probe._tag_catalog.__globals__
_TAGS = _GLOBALS["tag_catalog"]


def request_body(payload):
    request = SimpleNamespace(get_json=mock.AsyncMock(return_value=payload))
    return mock.patch.dict(_GLOBALS, {"request": request, "jsonify": lambda obj: obj})


class JsonBodyTests(unittest.IsolatedAsyncioTestCase):
    async def test_top_level_non_object_is_empty(self):
        obj = {"k": "v"}
        for payload in (None, [], [1], "x", True, 1, obj):
            with self.subTest(payload=payload):
                request = SimpleNamespace(get_json=mock.AsyncMock(return_value=payload))
                result = await Probe._json_body(request)
                self.assertEqual(result, payload if payload is obj else {})
                request.get_json.assert_awaited_once_with(silent=True)

    async def test_upload_rejects_non_list_before_processing(self):
        p = Probe()
        p._alias_pending = mock.Mock()
        for payload in ([], {"targets": "标题"}, {"targets": 1}, {"targets": {"x": "y"}}):
            with self.subTest(payload=payload), request_body(payload):
                result, status = await p._api_alias_upload()
                self.assertEqual(status, 400)
                self.assertEqual(result["status"], "error")
        p._alias_pending.assert_not_called()

    async def test_report_error_is_only_detailed_in_logs(self):
        p = Probe()
        p._render_annual_report = mock.Mock(side_effect=OSError("DETAIL-DO-NOT-RETURN"))
        logger = mock.Mock()
        with request_body({"scope": "g1", "year": 2026}), mock.patch.dict(_GLOBALS, {"logger": logger}):
            result, status = await p._api_report()
        self.assertEqual(status, 500)
        self.assertNotIn("DETAIL-DO-NOT-RETURN", result["message"])
        self.assertIn("DETAIL-DO-NOT-RETURN", str(logger.warning.call_args))


class AliasPersistenceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        p = self.p = Probe()
        p._aliases_lock = asyncio.Lock()
        p._aliases = {"叫法": {"target": "原词"}}
        p._aliases_groups = {"g1": {"叫法": {"target": "原词"}}}
        p._scope_tries = {}
        p._trie_building = set()
        p._invalidate_term_cache = mock.Mock()
        p._invalidate_recycle_index = mock.Mock()

    async def test_both_delete_routes_share_lock_and_offload_one_save(self):
        p = self.p
        loop_thread = threading.get_ident()
        saved = []

        def save():
            saved.append((threading.get_ident(), p._aliases_lock.locked()))

        p._save_aliases = save
        with request_body({"alias": "叫法", "scope": "g1"}):
            results = await asyncio.gather(p._api_alias_delete(), p._api_aliases_delete())
        ok = [item for item in results if isinstance(item, dict)]
        miss = [item for item in results if isinstance(item, tuple)]
        self.assertEqual(len(ok), 1)
        self.assertEqual(ok[0]["status"], "ok")
        self.assertEqual([item[1] for item in miss], [404])
        self.assertNotIn("叫法", p._aliases_groups["g1"])
        self.assertIn("叫法", p._aliases)
        self.assertEqual(len(saved), 1)
        self.assertNotEqual(saved[0][0], loop_thread)
        self.assertTrue(saved[0][1])

    async def test_save_uses_reloaded_group_bucket(self):
        p = self.p
        loop = asyncio.get_running_loop()
        entered = asyncio.Event()
        release = threading.Event()
        old = p._aliases_groups["g1"]
        saved = []

        def load():
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise TimeoutError("reload test did not release")
            p._aliases_groups = {"g1": {"另一个": {"target": "目标"}}}

        p._load_local_index = load
        p._title_exists = lambda term: term == "目标"
        p._save_aliases = lambda: saved.append(dict(p._aliases_groups["g1"]))
        reload = asyncio.create_task(p._reload_db())
        save = None
        try:
            await asyncio.wait_for(entered.wait(), 5)
            with request_body({"alias": "新叫法", "target": "目标", "scope": "g1"}):
                save = asyncio.create_task(p._api_aliases_save())
                await asyncio.sleep(0)
                self.assertFalse(save.done())
                self.assertEqual(saved, [])
                release.set()
                result = await asyncio.wait_for(save, 5)
        finally:
            release.set()
            await asyncio.gather(reload, *([save] if save is not None else []), return_exceptions=True)
        self.assertNotIn("新叫法", old)
        self.assertEqual(result["count"], 2)
        self.assertEqual(saved[0]["新叫法"]["target"], "目标")

    async def test_cancelled_delete_keeps_lock_until_worker_finishes(self):
        p = self.p
        loop = asyncio.get_running_loop()
        entered = asyncio.Event()
        release = threading.Event()
        steps = []

        def save():
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise TimeoutError("save test did not release")
            steps.append("saved")

        p._save_aliases = save
        p._load_local_index = lambda: steps.append("reloaded")
        reload = None
        with request_body({"alias": "叫法"}):
            delete = asyncio.create_task(p._api_alias_delete())
            try:
                await asyncio.wait_for(entered.wait(), 5)
                delete.cancel()
                await asyncio.sleep(0)
                delete.cancel()
                reload = asyncio.create_task(p._reload_db())
                await asyncio.sleep(0)
                self.assertTrue(p._aliases_lock.locked())
                self.assertFalse(reload.done())
                self.assertEqual(steps, [])
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await delete
                await asyncio.wait_for(reload, 5)
            finally:
                release.set()
                await asyncio.gather(delete, *([reload] if reload is not None else []), return_exceptions=True)
        self.assertEqual(steps, ["saved", "reloaded"])
        p._invalidate_term_cache.assert_called()

    async def test_upload_does_not_lock_while_waiting_or_overwrite_a_new_target(self):
        p = self.p
        p._aliases["仍待投稿"] = {"target": "原词"}
        p._slug_of = lambda _target: "offline"
        p._title_exists = lambda term: term in ("原词", "新目标")
        p._terms_recycled = mock.Mock(return_value=False)
        p._submission_add = mock.Mock()
        p._quota_add = mock.Mock()
        p._save_aliases = mock.Mock()
        posted = asyncio.Event()
        release = asyncio.Event()

        async def request(method, *_args, **_kwargs):
            if method == "GET":
                return 200, {"items": [{"title": "原词", "aliases": []}]}
            posted.set()
            await release.wait()
            return 202, {"request_id": "offline-queued"}

        p._wiki_request = mock.AsyncMock(side_effect=request)
        upload = asyncio.create_task(p._alias_upload_core(
            "g1", "u1", {"原词": ["叫法", "仍待投稿"]}, "FAKE-OFFLINE",
        ))
        try:
            await asyncio.wait_for(posted.wait(), 5)
            with request_body({"alias": "叫法", "target": "新目标"}):
                edited = await asyncio.wait_for(p._api_aliases_save(), 5)
            self.assertEqual(edited["status"], "ok")
        finally:
            release.set()
            result = await asyncio.wait_for(upload, 5)
        self.assertEqual(result["ok"], 1)
        self.assertEqual(p._aliases["叫法"]["target"], "新目标")
        self.assertNotIn("upload", p._aliases["叫法"])
        self.assertEqual(p._aliases["仍待投稿"]["upload"]["request_id"], "offline-queued")
        self.assertEqual(p._save_aliases.call_count, 2)


class AtomicWritesTests(unittest.TestCase):
    def test_concurrent_text_writes_use_distinct_same_directory_temps(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "设置.json"
            original = _GLOBALS["_replace_with_retry"]
            barrier = threading.Barrier(2, timeout=5)

            def replace(tmp, target):
                barrier.wait()
                original(tmp, target)

            payloads = ['{"昵称":"第一个"}\n', '{"昵称":"第二个"}\n']
            with mock.patch.dict(_GLOBALS, {"_replace_with_retry": mock.Mock(side_effect=replace)}):
                with ThreadPoolExecutor(max_workers=2) as pool:
                    list(pool.map(lambda text: Probe._write_text(path, text), payloads))
                sources = [Path(call.args[0]) for call in _GLOBALS["_replace_with_retry"].call_args_list]
            self.assertEqual(len(set(sources)), 2)
            self.assertTrue(all(source.parent == path.parent for source in sources))
            self.assertIn(path.read_bytes(), [text.encode("utf-8") for text in payloads])
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_credentials_temp_is_exclusive_and_private_at_creation(self):
        p = Probe()
        with tempfile.TemporaryDirectory() as root:
            path = p._credentials_path = Path(root) / "credentials.json"
            private_at_open = []
            original_open = os.open

            def check_open(name, flags, mode=0o777, **kwargs):
                if flags & os.O_EXCL:
                    private_at_open.append((flags, mode))
                return original_open(name, flags, mode, **kwargs)

            old_replace = _GLOBALS["_replace_with_retry"]

            def check_replace(tmp, dst):
                if os.name == "posix":
                    self.assertEqual(stat.S_IMODE(Path(tmp).stat().st_mode), 0o600)
                old_replace(tmp, dst)

            with mock.patch.object(os, "open", side_effect=check_open), mock.patch.dict(
                _GLOBALS, {"_replace_with_retry": check_replace},
            ):
                p._write_credentials({"token": "OFFLINE-TEST-TOKEN"})
            self.assertTrue(private_at_open[0][0] & os.O_CREAT)
            self.assertEqual(private_at_open[0][1], 0o600)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"token": "OFFLINE-TEST-TOKEN"})
            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_save_state_serializes_json_and_write(self):
        p = Probe()
        with tempfile.TemporaryDirectory() as root:
            p._state_path = Path(root) / "settings.json"
            p._state_write_lock = threading.Lock()
            p._state = {"first": 1}
            entered = threading.Event()
            second = threading.Event()
            release = threading.Event()
            snapshots = []
            original = _GLOBALS["_write_text"]

            def write(path, text):
                snapshots.append(json.loads(text))
                if len(snapshots) == 1:
                    entered.set()
                    if not release.wait(5):
                        raise TimeoutError("first settings writer timed out")
                original(path, text)

            def second_save():
                second.set()
                p._save_state()

            with mock.patch.dict(_GLOBALS, {"_write_text": write}), ThreadPoolExecutor(max_workers=2) as pool:
                first_job = pool.submit(p._save_state)
                try:
                    self.assertTrue(entered.wait(5))
                    p._state["second"] = 2
                    second_job = pool.submit(second_save)
                    self.assertTrue(second.wait(5))
                    self.assertTrue(p._state_write_lock.locked())
                    self.assertEqual(snapshots, [{"first": 1}])
                finally:
                    release.set()
                first_job.result(timeout=5)
                second_job.result(timeout=5)
            expected = {"first": 1, "second": 2}
            self.assertEqual(snapshots[-1], expected)
            self.assertEqual(json.loads(p._state_path.read_text(encoding="utf-8")), expected)

    def test_tag_cache_temp_cleanup_and_windows_replace_retries(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "tag_catalog.json"
            path.write_text("old", encoding="utf-8")
            original = Path.replace
            seen = []

            def busy_then_success(tmp, target):
                seen.append(tmp)
                if len(seen) < 4:
                    raise PermissionError("busy")
                return original(tmp, target)

            # Replace only this module's platform reference (not global os.name/Path).
            windows = SimpleNamespace(name="nt")
            payload = _TAGS.dump_cache(["标签"], total=1, now=1000.0)
            with mock.patch.object(_TAGS, "os", windows), mock.patch.object(Path, "replace", busy_then_success), mock.patch.object(
                _TAGS, "time", SimpleNamespace(sleep=mock.Mock()),
            ):
                _TAGS.write_cache(path, payload)
            self.assertEqual(len(seen), 4)
            self.assertEqual(len(set(seen)), 1)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), payload)
            with mock.patch.object(Path, "replace", side_effect=OSError("stop")):
                _TAGS.write_cache(path, {"tags": ["不应覆盖"]})
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), payload)
            self.assertEqual(list(path.parent.iterdir()), [path])


class CacheTests(unittest.TestCase):
    def test_font_cache_is_keyed_and_bounded(self):
        loader = Probe._load_font
        loader.cache_clear()
        self.addCleanup(loader.cache_clear)
        with mock.patch.object(_GLOBALS["ImageFont"], "truetype", side_effect=lambda *args: object()) as load:
            original = loader("font-a", 12)
            self.assertIs(original, loader("font-a", 12))
            self.assertIsNot(original, loader("font-a", 14))
            self.assertIsNot(original, loader("font-b", 12))
            self.assertEqual(load.call_count, 3)
            for i in range(35):
                loader(f"other-{i}", 12)
            self.assertEqual(loader.cache_info().currsize, 32)
            self.assertIsNot(original, loader("font-a", 12))

    def test_sweep_removes_expired_entries_and_caps_all_five_caches(self):
        p = Probe()
        p._miss_cache = {}
        p._gate_cache = {}
        p._hit_cache = {}
        p._report_cache_lock = threading.Lock()
        p._cfg = lambda *args: 10
        wall = 100000.0
        monotonic = 500.0
        cases = (
            ("_cand_online", wall, p._CAND_ONLINE_MAX),
            ("_feedback_pending", wall - p._FEEDBACK_TTL, p._FEEDBACK_PENDING_MAX),
            ("_contrib_confirm", monotonic, p._CONTRIB_CONFIRM_MAX),
            ("_pending_confirm", wall, p._PENDING_CONFIRM_MAX),
            ("_report_cache", wall - 600, p._REPORT_CACHE_MAX),
        )
        for name, cutoff, maximum in cases:
            table = {i: (cutoff + i + 1, None) for i in range(maximum + 2)}
            table["expired"] = (cutoff - 1, None)
            setattr(p, name, table)
        with mock.patch.dict(_GLOBALS, {"time": SimpleNamespace(monotonic=lambda: monotonic)}):
            p._cache_sweep(wall)
        for name, _cutoff, maximum in cases:
            with self.subTest(cache=name):
                table = getattr(p, name)
                self.assertEqual(set(table), set(range(2, maximum + 2)))

    def test_feedback_insertion_is_bounded_without_prefetch(self):
        p = Probe()
        p._feedback_pending = {}
        with mock.patch.dict(_GLOBALS, {"time": SimpleNamespace(time=lambda: 1000.0)}):
            for i in range(p._FEEDBACK_PENDING_MAX + 10):
                p._feedback_keep("g1", str(i), {})
        self.assertEqual(len(p._feedback_pending), p._FEEDBACK_PENDING_MAX)
        self.assertNotIn("g1|0", p._feedback_pending)


class TagCatalogConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_cold_reads_coalesce_and_disk_runs_in_worker(self):
        p = Probe()
        loop_thread = threading.get_ident()
        entered = asyncio.Event()
        release = asyncio.Event()
        io_threads = []

        async def fetch(*args):
            entered.set()
            await release.wait()
            return {"items": [{"tag": "标签"}], "count": 1}

        def record(function):
            def call(*args):
                io_threads.append(threading.get_ident())
                return function(*args)
            return call

        p._api_get = mock.AsyncMock(side_effect=fetch)
        with tempfile.TemporaryDirectory() as root:
            p._data_dir = Path(root)
            with mock.patch.object(_TAGS, "load_cache", side_effect=record(_TAGS.load_cache)), mock.patch.object(
                _TAGS, "write_cache", side_effect=record(_TAGS.write_cache),
            ):
                calls = [asyncio.create_task(p._tag_catalog()) for _ in range(8)]
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                finally:
                    release.set()
                results = await asyncio.wait_for(asyncio.gather(*calls), 5)
            self.assertEqual(json.loads((p._data_dir / _TAGS.CACHE_FILE).read_text(encoding="utf-8"))["tags"], ["标签"])
        self.assertTrue(all(result["names"] == ["标签"] and result["ok"] for result in results))
        self.assertEqual(p._api_get.await_count, 1)
        self.assertEqual(len(io_threads), 2)
        self.assertNotIn(loop_thread, io_threads)
