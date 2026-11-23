"""Offline coverage for schema initialization, recycle snapshots and worker races."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from test_main_regression import Probe


def storage(root):
    p = Probe()
    p._archive_path = root / "search_archive.db"
    p._community_path = root / "community.db"
    p._submissions_path = root / "submissions.db"
    return p


class StorageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="memewiki-review-storage-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.p = storage(self.root)

    def test_three_schemas_initialize_once_even_after_writes(self):
        schemas = (
            ("_archive_conn", "_init_archive_schema", "archive", "archive_recycle"),
            ("_community", "_init_community_schema", "term_daily", "metric_daily"),
            ("_submissions_conn", "_init_submissions_schema", "submissions", "quota"),
        )
        for open_name, init_name, table, written in schemas:
            with self.subTest(table=table):
                open_db = getattr(self.p, open_name)
                init = getattr(self.p, init_name)

                def check_read(_):
                    with closing(open_db()) as db:
                        self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
                        self.assertEqual(db.execute("PRAGMA synchronous").fetchone()[0], 1)
                        self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)

                with mock.patch.object(self.p, init_name, wraps=init) as migrate:
                    with ThreadPoolExecutor(max_workers=4) as pool:
                        list(pool.map(check_read, range(8)))
                    with closing(open_db()) as db, db:
                        db.execute(f"INSERT INTO {written} VALUES(?,?,?)", ("x", "1", 0))
                    check_read(None)
                    migrate.assert_called_once()

    def test_legacy_archive_is_backfilled_and_replacement_is_initialized(self):
        path = self.p._archive_path
        legacy_sql = ("CREATE TABLE archive(term TEXT PRIMARY KEY, hint TEXT, source TEXT, status TEXT,"
                      " created_at REAL, updated_at REAL, hits INTEGER)")
        for idx in range(2):
            with self.subTest(idx=idx):
                incoming = self.root / f"legacy-{idx}.db"
                with closing(sqlite3.connect(incoming)) as db, db:
                    db.execute(legacy_sql)
                    db.execute("INSERT INTO archive VALUES(?,?,?,?,?,?,?)", ("测试词", str(idx), "search", "ok", 0, 0, 0))
                incoming.replace(path)
                with closing(self.p._archive_conn()) as db:
                    self.assertEqual(db.execute(
                        "SELECT raw_hint, original_source, material_kind FROM archive"
                    ).fetchone(), (str(idx), "search", "legacy"))

    def test_failed_migration_closes_and_does_not_cache(self):
        opened = []

        def failing(db):
            opened.append(db)
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE aborted (id INTEGER)")
            raise sqlite3.OperationalError("test migration failure")

        with mock.patch.object(self.p, "_init_archive_schema", side_effect=failing):
            with self.assertRaisesRegex(sqlite3.OperationalError, "test migration failure"):
                self.p._archive_conn()
        with self.assertRaises(sqlite3.ProgrammingError):
            opened[0].execute("SELECT 1")
        with closing(self.p._archive_conn()) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='aborted'").fetchone())
            self.assertEqual(db.execute("SELECT COUNT(*) FROM archive").fetchone()[0], 0)

    def test_verified_full_list_can_hide_delisted_terms_without_losing_fallback(self):
        p = self.p
        p._db_path = self.root / "runtime.db"
        p._bundled_db_path = self.root / "bundle.db"
        for path in (p._db_path, p._bundled_db_path):
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("CREATE TABLE memes(title TEXT PRIMARY KEY)")
                db.executemany("INSERT INTO memes VALUES(?)", ((str(i),) for i in range(201)))
        with closing(sqlite3.connect(p._db_path)) as db, db:
            db.execute("DELETE FROM memes WHERE title='200'")
        self.assertEqual(p._pick_readable_db_path(), p._bundled_db_path)
        with closing(sqlite3.connect(p._db_path)) as db, db:
            db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT)")
            db.execute("INSERT INTO meta VALUES('full_list_verified','1')")
        self.assertEqual(p._pick_readable_db_path(), p._db_path)
        with closing(sqlite3.connect(p._db_path)) as db, db:
            db.execute("DELETE FROM memes WHERE CAST(title AS INT) < 11")
        self.assertEqual(p._pick_readable_db_path(), p._bundled_db_path)

    def test_tombstone_snapshot_refreshes_when_another_connection_writes_wal(self):
        g = Probe._recycle_tombstones.__globals__
        with closing(self.p._archive_conn()) as writer, mock.patch.dict(
            g, {"read_tombstones": mock.Mock(wraps=g["read_tombstones"])}
        ):
            self.assertFalse(self.p._recycled("新回收词"))
            self.assertFalse(self.p._recycled("另一个词"))
            g["read_tombstones"].assert_called_once()
            with writer:
                writer.execute("INSERT INTO archive_recycle VALUES(?,?,?)", ("新回收词", "{}", 1.0))
            self.assertTrue(self.p._recycled("新回收词"))
            self.assertFalse(self.p._recycled("另一个词"))
            self.assertEqual(g["read_tombstones"].call_count, 2)

    def test_recycle_equivalences_rebuild_only_when_invalidated(self):
        p = self.p
        p._aliases = {"主别名": "标题"}
        p._aliases_groups = {"g1": {"群别名": "主别名"}}
        p._alias_index = {"上游别名": ["标题"]}
        p._recycle_title_slugs = {"标题": "upstream-title"}
        with mock.patch.object(p, "_build_recycle_index", wraps=p._build_recycle_index) as build:
            keys = {"主别名", "群别名", "上游别名", "标题", "upstreamtitle"}
            self.assertEqual(p._recycle_keys("群别名"), keys)
            self.assertEqual(p._recycle_keys("upstream-title"), keys)
            build.assert_called_once()
            p._aliases["主别名"] = "新标题"
            p._invalidate_recycle_index()
            self.assertEqual(p._recycle_keys("群别名"), {"主别名", "群别名", "新标题"})
            self.assertEqual(build.call_count, 2)

    def test_numeric_and_symbol_archive_keys_do_not_collide_or_disappear(self):
        for term in ("66", "666", ">_<"):
            self.assertTrue(self.p._archive_put(term, "材料", "search"))
        self.assertEqual(self.p._archive_delete(["666", ">_<"], by_name=True), ["666", ">_<"])
        self.assertTrue(self.p._recycled("６６６"))
        self.assertTrue(self.p._recycled(">_<"))
        self.assertFalse(self.p._recycled("66"))
        self.assertIsNotNone(self.p._archive_get("66"))

    def test_legacy_archive_key_fallback_is_read_only_and_respects_tombstones(self):
        p = self.p
        p._title_exists = lambda _: False
        self.assertTrue(p._archive_put("666", "历史正文", "search"))

        row = p._archive_get("666666")
        self.assertIsNotNone(row)
        self.assertEqual((row["term"], row["hint"]), ("666", "历史正文"))
        with closing(p._archive_conn()) as db:
            self.assertEqual(db.execute("SELECT term, hint, hits FROM archive").fetchall(),
                             [("666", "历史正文", 0)])

        self.assertTrue(p._archive_put("666666", "新键正文", "search"))
        self.assertEqual(p._archive_get("666666")["hint"], "新键正文")
        self.assertEqual(p._archive_delete(["666666"], by_name=True), ["666666"])
        self.assertIsNone(p._archive_get("666666"))
        self.assertEqual(p._archive_get("666")["hint"], "历史正文")

    def test_batch_selection_keeps_order_deduplicates_and_opens_once(self):
        self.p._archive_put("666", "材料", "search")
        self.p._archive_put("普通词", "材料", "search")
        with mock.patch.object(self.p, "_archive_conn", wraps=self.p._archive_conn) as open_db:
            terms, skipped = self.p._archive_batch_targets(
                ["666", *[f"未收录-{n}" for n in range(901)], "普通词", "666"]
            )
        self.assertEqual(terms, ["666", "普通词"])
        self.assertEqual(len(skipped), 901)
        open_db.assert_called_once()


class StorageAsyncTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory(prefix="memewiki-review-async-")
        self.addCleanup(temp.cleanup)
        self.p = storage(Path(temp.name))

    async def test_dashboard_renders_real_unignored_miss_in_worker(self):
        p = self.p
        now = time.time()
        with closing(p._archive_conn()) as db, db:
            db.executemany(
                "INSERT INTO archive(term,status,created_at,updated_at,searches,ignored_until) VALUES(?,?,?,?,?,?)",
                [("未收录词", "miss", now, now, 3, 0), ("已忽略", "miss", now, now, 40, now + 300)],
            )
        p._metrics, p._state, p._sync_state = {}, {}, {}
        p.config = {}
        p._readable_db_path = lambda: None
        p._ranking_rows = lambda *_: ([], 0, 0)
        p._group_label = p._custom_group_label = lambda scope: ""
        original = p._archive_miss_top
        loop_thread = threading.get_ident()

        def in_worker(*args):
            self.assertNotEqual(threading.get_ident(), loop_thread)
            return original(*args)

        p._archive_miss_top = in_worker
        with mock.patch.dict(Probe._api_stats.__globals__, {
            "request": SimpleNamespace(args={}), "jsonify": lambda data: data,
        }):
            result = await p._api_stats()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["archive"]["miss"], 2)
        self.assertEqual(result["miss_top"], [{"term": "未收录词", "searches": 3, "updated_at": now}])

    async def test_two_batch_posts_create_one_job_while_first_waits_for_sql(self):
        p = self.p
        entered, release = threading.Event(), threading.Event()
        park = asyncio.Event()
        p._archive_pending_count = lambda: 1
        p.config = {"archive_enable": True}

        def targets(selectors):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release selection")
            return ["一条档案"], []

        p._archive_batch_targets = mock.Mock(side_effect=targets)
        p._archive_batch_run = mock.AsyncMock(side_effect=park.wait)
        async def run_job(_job):
            await park.wait()
        p._archive_batch_run.side_effect = run_job
        env = {"request": SimpleNamespace(get_json=mock.AsyncMock(return_value={})), "jsonify": lambda data: data}
        with mock.patch.dict(Probe._api_archive_summarize_batch.__globals__, env):
            first = asyncio.create_task(p._api_archive_summarize_batch())
            second = asyncio.create_task(p._api_archive_summarize_batch())
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                release.set()
                responses = await asyncio.wait_for(asyncio.gather(first, second), timeout=5)
                self.assertEqual(sum(isinstance(item, dict) and item["running"] for item in responses), 1)
                self.assertIn(409, [item[1] for item in responses if isinstance(item, tuple)])
                p._archive_batch_targets.assert_called_once()
                p._archive_batch_run.assert_awaited_once()
            finally:
                release.set()
                park.set()
                await asyncio.gather(first, second, return_exceptions=True)
                if getattr(p, "_archive_batch_task", None):
                    await p._archive_batch_task

    async def test_batch_rejects_more_than_1000_before_querying(self):
        self.p._archive_batch_targets = mock.Mock()
        req = SimpleNamespace(get_json=mock.AsyncMock(return_value={"terms": ["词"] * 1001}))
        with mock.patch.dict(Probe._api_archive_summarize_batch.__globals__, {
            "request": req, "jsonify": lambda data: data,
        }):
            data, status = await self.p._api_archive_summarize_batch()
        self.assertEqual(status, 400)
        self.assertIn("1000", data["message"])
        self.p._archive_batch_targets.assert_not_called()

    async def test_slow_failed_flush_does_not_hold_memory_lock_and_merges_new_counts(self):
        p = self.p
        p._rank_buffer, p._group_seen_buffer, p._metrics = {}, {}, {}
        p._stats_flushing = False
        trie = Probe._TermTrie()
        trie.add("正常梗")
        p._trie_snapshot = lambda scope: (trie, None)
        p._alias_target = lambda *_: ""
        p._is_blocked = lambda *_: False
        event = SimpleNamespace(get_group_name=lambda: "群名")

        def record():
            p._buffer_ranking("g1", "正常梗")
            p._note_group_seen("g1", event)
            p._metric("prefetch.total")

        entered, release = threading.Event(), threading.Event()

        def blocked():
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release db")
            raise sqlite3.OperationalError("temporary failure")

        record()
        with mock.patch.object(p, "_community", side_effect=blocked):
            flush = asyncio.create_task(asyncio.to_thread(p._flush_stats_blocking))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                self.assertTrue(p._ranking_lock().acquire(blocking=False))
                p._ranking_lock().release()
                record()
            finally:
                release.set()
                await flush
        await asyncio.to_thread(p._flush_stats_blocking)
        with closing(p._community()) as db:
            self.assertEqual(db.execute("SELECT hits FROM term_daily").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT msg_count FROM group_meta").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT value FROM metric_daily").fetchone()[0], 2)
