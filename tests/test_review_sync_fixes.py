"""离线回归：同步冷启/缩水、回收短锁、故障保守处理与打包同源。"""
from __future__ import annotations

import asyncio
import contextlib
import io
import json
import sqlite3
import sys
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import correction_source
import recycle_guard
from scripts import pack_data, sync_memes


def entry(n):
    return {"title": f"词{n}", "slug": f"word-{n}", "updated_at": "2026-11-22"}


@contextlib.contextmanager
def db(path):
    with contextlib.closing(sqlite3.connect(path)) as conn, conn:
        yield conn


class TempDataCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="mw-review-sync-")
        self.addCleanup(tmp.cleanup)
        self.data = Path(tmp.name)
        self.details = self.data / "details"
        self.details.mkdir()
        self.archive = self.data / "search_archive.db"
        self.items = self.data / "items.json"
        self.out = self.data / "memes.db"
        self.enter_log = contextlib.redirect_stdout(io.StringIO())
        self.enter_log.__enter__()
        self.addCleanup(self.enter_log.__exit__, None, None, None)

    def write_items(self, entries, *, incomplete=False):
        self.items.write_text(json.dumps({"items": entries, "incomplete": incomplete}), encoding="utf-8")

    def item_payload(self):
        return json.loads(self.items.read_text(encoding="utf-8"))

    def run_sync(self, *args):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0", *args]
        with mock.patch.object(sys, "argv", argv):
            return sync_memes.main()

    def run_pack(self, *args, bundled=None):
        argv = ["pack_data.py", "--source", str(self.data), "--out", str(self.out), *args]
        with mock.patch.object(sys, "argv", argv), mock.patch.object(
                pack_data, "_baseline_candidates", return_value=[self.out] + ([bundled] if bundled else [])):
            return pack_data.main()

    def put_tombstones(self, *terms):
        with recycle_guard.recycle_lock(self.archive, retries=0), db(self.archive) as conn:
            conn.execute("CREATE TABLE IF NOT EXISTS archive_recycle(term TEXT PRIMARY KEY)")
            conn.executemany("INSERT INTO archive_recycle VALUES (?)", [(term,) for term in terms])

    def build_baseline(self, path, rows, *, with_extra_slug=False):
        with db(path) as conn:
            conn.execute("CREATE TABLE memes(title TEXT PRIMARY KEY, slug TEXT, usage TEXT)")
            conn.executemany("INSERT INTO memes VALUES (?, ?, ?)", [row[:3] for row in rows])
            extra_slug = ", slug TEXT" if with_extra_slug else ""
            conn.execute(f"CREATE TABLE extras(title TEXT PRIMARY KEY, bvid TEXT{extra_slug})")
            cols = "?, ?, ?" if with_extra_slug else "?, ?"
            conn.executemany(f"INSERT INTO extras VALUES ({cols})", [(row[0], *row[3:]) for row in rows])


class TombstoneTests(TempDataCase):
    def test_normalization_and_legacy_raw_recovery(self):
        key = recycle_guard.recycle_key
        self.assertEqual([key(v) for v in ("６６", "666", "6666", "哈哈", "哈哈哈", "哈哈哈哈")],
                         ["66", "666", "6666", "哈哈", "哈哈哈", "哈哈哈哈"])
        self.assertEqual(key("Ａｂ／AB"), "ab")
        self.assertEqual(key(" ＞ _ ＜ "), ">_<")
        self.assertEqual(key("  "), "")
        self.assertFalse(recycle_guard.recycled_in_db(self.archive, ("???",)))
        self.put_tombstones("？？？", "666")
        with db(self.archive) as conn:
            conn.execute("CREATE TABLE archive_recycle_keys(key TEXT PRIMARY KEY, term TEXT)")
            conn.executemany("INSERT INTO archive_recycle_keys VALUES (?, ?)", [("6", "666"), ("旧别名", "666")])
        self.assertEqual(recycle_guard.read_tombstones(self.archive), {"???", "666", "旧别名"})
        self.assertFalse(recycle_guard.recycled_in_db(self.archive, ("6", "66", "6666")))

    def test_read_errors_fail_closed_but_are_not_permanent_deletion(self):
        self.archive.write_bytes(b"not a database")
        with self.assertRaises(sqlite3.DatabaseError):
            recycle_guard.read_tombstones(self.archive)
        self.assertTrue(recycle_guard.recycled_in_db(self.archive, ("正常词",)))
        with mock.patch.object(sync_memes, "api_get", side_effect=AssertionError("fail closed")):
            run = sync_memes.fetch_details(self.data, {"正常词": "ok"}, 0)
        self.assertEqual(run.unresolved, {"ok"})
        self.assertFalse(run.settled)
        self.assertEqual(run.stopped, 1)

    def test_detail_scan_reuses_one_snapshot(self):
        titles = {it["title"]: it["slug"] for it in map(entry, range(60))}
        for slug in titles.values():
            (self.details / (slug + ".json")).write_text("{}", encoding="utf-8")
        with mock.patch.object(sync_memes, "read_tombstones", wraps=recycle_guard.read_tombstones) as read, \
             mock.patch.object(sync_memes, "api_get", side_effect=AssertionError("缓存已齐")):
            self.assertEqual(sync_memes.fetch_details(self.data, titles, 0).total, 0)
        read.assert_called_once_with(self.archive)

    def test_delete_allowed_during_http_then_discard_and_skip_newly_recycled(self):
        def response(*_, **__):
            self.put_tombstones("当前", "下一条")  # retries=0；网络跨临界区会直接失败。
            return {"item": {"title": "当前", "summary": "过期的回复"}}

        with mock.patch.object(sync_memes, "api_get", side_effect=response) as get:
            run = sync_memes.fetch_details(self.data, {"当前": "one", "下一条": "two"}, 0)
        get.assert_called_once()
        self.assertEqual(run.settled, {"one", "two"})
        self.assertEqual(run.skipped, 2)
        self.assertEqual(run.ok, 0)
        self.assertEqual(list(self.details.iterdir()), [])

    def test_fsync_is_unlocked_and_sqlite_failure_after_http_keeps_old_cache(self):
        old = self.details / "one.json"
        old.write_bytes(b"old-detail")
        real_fsync = sync_memes.os.fsync

        def fsync(fd):
            with recycle_guard.recycle_lock(self.archive, retries=0):
                self.archive.write_bytes(b"unreadable archive written during staging")
            real_fsync(fd)

        with mock.patch.object(sync_memes, "api_get", return_value={"item": {"title": "词"}}), \
             mock.patch.object(sync_memes.os, "fsync", side_effect=fsync):
            run = sync_memes.fetch_details(self.data, {"词": "one"}, 0, refresh={"one"})
        self.assertEqual(run.unresolved, {"one"})
        self.assertEqual(run.failed, 1)
        self.assertEqual(old.read_bytes(), b"old-detail")
        self.assertEqual(list(self.details.iterdir()), [old])


class SyncTests(TempDataCase):
    def test_cold_start_and_legacy_snapshot_continue_past_unchanged_page(self):
        pages = {0: {"items": [entry(0), entry(1)], "has_more": True},
                 2: {"items": [entry(2)], "has_more": False}}
        offsets = []

        def response(url, **_):
            offset = int(urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["offset"][0])
            offsets.append(offset)
            return pages[offset]

        with mock.patch.object(sync_memes, "PAGE_LIMIT", 2), mock.patch.object(sync_memes, "api_get", side_effect=response):
            self.assertEqual(self.run_sync("--list-only", "--max-pages", "1"), 0)
            self.assertEqual(offsets, [0])
            self.assertTrue(self.item_payload()["incomplete"])
            self.assertTrue(json.loads((self.data / "index.json").read_text(encoding="utf-8"))["incomplete"])
            for legacy in (False, True):
                if legacy:
                    self.items.write_text(json.dumps({"items": [entry(0), entry(1)]}), encoding="utf-8")
                offsets.clear()
                self.assertEqual(self.run_sync("--list-only"), 0)
                self.assertEqual(offsets, [0, 2])
                self.assertFalse(self.item_payload()["incomplete"])
                self.assertEqual(self.item_payload()["count"], 3)
            offsets.clear()
            self.assertEqual(self.run_sync("--list-only"), 0)
            self.assertEqual(offsets, [0], "完整索引仍应允许增量早退")
            self.assertFalse(self.item_payload()["incomplete"])

    def test_legacy_snapshot_finishes_even_when_upstream_delisted_a_term(self):
        old = list(map(entry, range(2)))
        self.items.write_text(json.dumps({"items": old}), encoding="utf-8")
        with mock.patch.object(sync_memes, "api_get", return_value={"items": old[:-1], "has_more": False}):
            self.assertEqual(self.run_sync("--list-only"), 0)
        self.assertFalse(self.item_payload()["incomplete"])
        self.assertCountEqual(self.item_payload()["items"], old)

    def test_full_small_shrink_is_forwarded_but_not_partial_or_large(self):
        old = list(map(entry, range(20)))
        for complete, new_size, expected_size, rc in [(True, 19, 19, 0), (False, 19, 20, 0), (True, 18, 20, 2)]:
            with self.subTest(complete=complete, new_size=new_size):
                self.write_items(old)
                with mock.patch.object(sync_memes, "fetch_list", return_value=(old[:new_size], {"complete": complete})), \
                     mock.patch.object(sync_memes, "fetch_details", return_value=sync_memes.DetailRun()), \
                     mock.patch.object(sync_memes.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="", stderr="")) as pack:
                    self.assertEqual(self.run_sync("--full"), rc)
                self.assertEqual(len(self.item_payload()["items"]), expected_size)
                if rc == 0:
                    self.assertEqual("--allow-shrink" in pack.call_args.args[0], complete)
                else:
                    pack.assert_not_called()

    def test_pending_written_before_index_in_both_modes_including_failed_write(self):
        old = entry(1)
        updated = {**old, "updated_at": "2026-11-23"}
        queue = self.data / sync_memes.PENDING_FILE
        for mode in ([], ["--list-only"]):
            with self.subTest(mode=mode):
                self.write_items([old])
                queue.unlink(missing_ok=True)

                def interrupted(*_, **__):
                    self.assertEqual(json.loads(queue.read_text(encoding="utf-8"))["slugs"], ["word-1"])
                    self.assertEqual(self.item_payload()["items"], [old])
                    raise OSError("模拟索引提交中断")

                with mock.patch.object(sync_memes, "fetch_list", return_value=([updated], {"complete": True})), \
                     mock.patch.object(sync_memes, "fetch_details", return_value=sync_memes.DetailRun()), \
                     mock.patch.object(sync_memes, "write_index", side_effect=interrupted):
                    with self.assertRaisesRegex(OSError, "模拟索引提交中断"):
                        self.run_sync(*mode)
                self.assertEqual(json.loads(queue.read_text(encoding="utf-8"))["slugs"], ["word-1"])
                self.assertEqual(self.item_payload()["items"], [old])

    def test_list_only_leaves_changed_detail_for_next_round(self):
        old = entry(1)
        updated = {**old, "updated_at": "2026-11-23"}
        self.write_items([old])
        detail = self.details / "word-1.json"
        detail.write_text('{"item":{"summary":"stale"}}', encoding="utf-8")
        with mock.patch.object(sync_memes, "fetch_list", return_value=([updated], {"complete": True})), \
             mock.patch.object(sync_memes, "api_get", return_value={"item": {"summary": "fresh"}}) as read, \
             mock.patch.object(sync_memes.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="", stderr="")):
            self.assertEqual(self.run_sync("--list-only"), 0)
            read.assert_not_called()
            self.assertEqual(self.item_payload()["items"], [updated])
            self.assertEqual(self.run_sync(), 0)
        read.assert_called_once()
        self.assertEqual(json.loads(detail.read_text(encoding="utf-8"))["item"]["summary"], "fresh")
        self.assertFalse((self.data / sync_memes.PENDING_FILE).exists())

    def test_detail_circuit_retains_all_pending_and_counts_wire_attempts(self):
        items = list(map(entry, range(20)))
        errors = [OSError("offline"), sync_memes.urllib.error.HTTPError("https://stub.invalid", 503, "busy", {}, None),
                  sync_memes.urllib.error.HTTPError("https://stub.invalid", 429, "rate", {}, None)]
        with mock.patch.object(sync_memes, "fetch_list", return_value=(items, {"complete": True})), \
             mock.patch.object(sync_memes, "api_get", side_effect=errors * 10) as get, \
             mock.patch.object(sync_memes.time, "sleep"), \
             mock.patch.object(sync_memes.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="", stderr="")):
            self.assertEqual(self.run_sync(), 0)
        self.assertEqual(get.call_count, 15)
        pending = json.loads((self.data / sync_memes.PENDING_FILE).read_text(encoding="utf-8"))["slugs"]
        self.assertEqual(set(pending), {it["slug"] for it in items})
        self.assertEqual(list(self.details.iterdir()), [])

    def test_response_size_and_shapes_are_checked(self):
        with mock.patch.object(sync_memes, "MAX_RESPONSE_BYTES", 8), \
             mock.patch.object(sync_memes.urllib.request, "urlopen") as open_url:
            read = open_url.return_value.__enter__.return_value.read
            read.return_value = b" " * 9
            with self.assertRaisesRegex(ValueError, "16 MiB"):
                sync_memes.api_get("https://stub.invalid/")
            read.assert_called_once_with(9)
            read.return_value = b"[]"
            with self.assertRaisesRegex(ValueError, "不是 JSON 对象"):
                sync_memes.api_get("https://stub.invalid/")
        for payload in ({"items": ["bad"], "has_more": False}, {"items": [entry(0)], "has_more": "false"}):
            with mock.patch.object(sync_memes, "api_get_retry", return_value=payload):
                self.assertEqual(sync_memes.fetch_list(0, [], False), ([], {}))
        with mock.patch.object(sync_memes, "api_get", return_value={"item": [1]}):
            run = sync_memes.fetch_details(self.data, {"词": "one"}, 0)
        self.assertEqual(run.unresolved, {"one"})
        self.assertEqual(list(self.details.iterdir()), [])


class PackTests(TempDataCase):
    def test_baseline_body_and_extras_selected_from_same_matching_source(self):
        bundled = self.data / "bundled.db"
        self.build_baseline(self.out, [("甲", "same", "  ", "stale"), ("乙", "wrong", "旧 slug 正文", "old-video")])
        self.build_baseline(bundled, [("甲", "same", "随包正文", "from-same", "same"),
                                      ("乙", "right", "匹配 slug 正文", "wrong-video", "other")], with_extra_slug=True)
        self.write_items([{"title": "甲", "slug": "same"}, {"title": "乙", "slug": "right"}])
        self.assertEqual(self.run_pack(bundled=bundled), 0)
        with db(self.out) as conn:
            rows = conn.execute("SELECT title, slug, usage, bvid FROM memes JOIN extras USING (title) ORDER BY title").fetchall()
        self.assertCountEqual(rows, [("甲", "same", "随包正文", "from-same"), ("乙", "right", "匹配 slug 正文", "")])

    def test_bad_tombstone_database_blocks_pack_and_preserves_old_bytes(self):
        self.build_baseline(self.out, [("甲", "same", "旧正文", "old")])
        before = self.out.read_bytes()
        self.write_items([{"title": "甲", "slug": "same"}])
        self.archive.write_bytes(b"archive corruption")
        self.assertEqual(self.run_pack(), 2)
        self.assertEqual(self.out.read_bytes(), before)
        self.assertFalse(self.out.with_suffix(".db.new").exists())

    def test_shrink_requires_allowance_complete_input_and_both_bounds(self):
        old = list(map(entry, range(20)))
        self.build_baseline(self.out, [(it["title"], it["slug"], "", "") for it in old])
        self.write_items(old[:-1])
        self.assertEqual(self.run_pack(), 2)
        self.write_items(old[:-1], incomplete=True)
        self.assertEqual(self.run_pack("--allow-shrink"), 2)
        self.write_items(old[:-2])
        self.assertEqual(self.run_pack("--allow-shrink"), 2)
        self.write_items(old[:-1])
        self.assertEqual(self.run_pack("--allow-shrink"), 0)
        def verified():
            with db(self.out) as conn:
                return conn.execute("SELECT value FROM meta WHERE key='full_list_verified'").fetchone()

        with db(self.out) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM memes").fetchone(), (19,))
        self.assertEqual(verified(), ("1",))
        self.assertEqual(self.run_pack(), 0)
        self.assertEqual(verified(), ("1",), "完整列表的后续非缩水增量继承标记")
        self.write_items(old[:-1], incomplete=True)
        self.assertEqual(self.run_pack("--allow-shrink"), 0)
        self.assertIsNone(verified(), "不完整冷启不能设置或继承标记")
        self.assertTrue(pack_data.safe_count(4800, 5000, allow_shrink=True))
        self.assertFalse(pack_data.safe_count(4799, 5000, allow_shrink=True))

    def test_pack_keeps_newest_title_and_preserves_angle_emoticon(self):
        old = {"title": "词", "slug": "old", "updated_at": "2024", "summary": "旧"}
        new = {"title": "词", "slug": "new", "updated_at": "2026", "summary": "新"}
        self.write_items([old, None, {"title": 123, "slug": "bad"}, new, "bad"])
        (self.details / "new.json").write_text(
            json.dumps({"item": {"content_html": "<p>梗 <3> &gt;_&lt; <strong>强调</strong></p><!--隐藏-->"}},
                       ensure_ascii=False), encoding="utf-8")
        self.assertEqual(self.run_pack(), 0)
        with db(self.out) as conn:
            rows = conn.execute("SELECT title, slug, other, summary FROM memes").fetchall()
        self.assertEqual(rows, [("词", "new", "梗 <3> >_< **强调**", "新")])


class CorrectionSourceTests(unittest.IsolatedAsyncioTestCase):
    async def test_html_structure_and_gate_released_before_dns_and_http(self):
        held = False

        @contextlib.contextmanager
        def permit():
            nonlocal held
            held = True
            try:
                yield True
            finally:
                held = False

        async def dns(_):
            self.assertFalse(held)
            return "stub.invalid", []

        text = "这段正文是离线页面桩，不依赖网页或服务器。" * 8
        page = (f'<html class="layout-sidebar"><body class="has-sidebar"><main id="nav-sidebar">'
                f'<article class="entry-content sidebar-on"><h1>正文</h1><p>{text}</p>'
                '<div class="related-posts">别的文章</div></article></main></body></html>')

        async def chunks(_):
            self.assertFalse(held)
            await asyncio.sleep(0)
            yield page.encode("utf-8")

        with mock.patch.object(correction_source, "_public_addresses", side_effect=dns), \
             mock.patch.object(correction_source.aiohttp, "TCPConnector"), \
             mock.patch.object(correction_source.aiohttp, "ClientSession") as client:
            session = mock.MagicMock()
            client.return_value.__aenter__.return_value = session
            response = session.get.return_value.__aenter__.return_value
            response.status, response.charset, response.content_length = 200, "utf-8", None
            response.headers = {"Content-Type": "text/html"}
            response.content = SimpleNamespace(iter_chunked=chunks)
            reads = await correction_source.fetch_correction_sources(["https://stub.invalid/"], permit)
        self.assertIn(text, reads[0]["text"])
        self.assertNotIn("别的文章", reads[0]["text"])


if __name__ == "__main__":
    unittest.main()
