"""卡30独审B1/B2：真实HTTP重试与线程原子写盘，全部离线临时数据。"""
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
from types import SimpleNamespace as NS
from unittest import mock
from test_archive_management import Event, collect, route
from test_main_regression import Probe
from test_ranking import _new_probe

class Response:
    def __init__(self, status, data, enter=None):
        self.status, self.data, self.enter = status, data, enter
    async def __aenter__(self):
        if self.enter:
            result = self.enter()
            if asyncio.iscoroutine(result): await result
        return self
    async def __aexit__(self, *args): return False
    async def text(self): return json.dumps(self.data, ensure_ascii=False)

class ReviewFixTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-review-fix-")
        self.root = Path(self.tmp.name)
        p = self.p = _new_probe(self.root)
        p._archive_path = self.root/"search_archive.db"
        p._detail_dir = self.root/"details"
        p._detail_dir.mkdir()
        p._titles = {"测试梗":"test-slug"}
        p._aliases = {"测试别名":{"target":"测试梗"}}
        p._aliases_groups, p._alias_index = {}, {}
        p._contrib_confirm = {}
        p._aliases_lock = asyncio.Lock()
        p._save_aliases = mock.Mock()
        p._invalidate_term_cache = mock.Mock()
        p._quota_add = mock.Mock()
        p._submission_add = mock.Mock()
        p._mark_token_invalid = mock.Mock()
        p._quota_count = lambda *a:0
        p._require_contrib = lambda *a:""
        p._contribute_admin = lambda event,scope:event.is_admin()
        p._sender_identity = lambda event:(event.uid,"user")
        p._read_credentials = lambda:{"token":"FAKE-OFFLINE"}
        p.config["alias_upload_daily"] = 5
        p._scope_of = lambda event:event.scope
        p._archive_put("测试梗","独审原材料","search")
        local = self.root/"memes.db"
        with sqlite3.connect(local) as conn:
            conn.execute("CREATE TABLE memes(title TEXT,slug TEXT)")
            conn.execute("INSERT INTO memes VALUES(?,?)",("测试梗","test-slug"))
        p._db = lambda:sqlite3.connect(local)
        self.calls = []
        self.globals = Probe._wiki_request.__globals__
        self.environment = mock.patch.dict(self.globals,{"aiohttp":NS(ClientTimeout=lambda **kw:kw)})
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.addCleanup(self.tmp.cleanup)
        self.session = NS(request=self.request)
        async def get_session(): return self.session
        p._get_session = get_session
        self.response = lambda method:Response(200,{"items":[{"title":"测试梗","aliases":[]}]}) if method=="GET" else Response(202,{"request_id":"offline-1"})
    def request(self, method, url, **kw):
        self.calls.append((method,url,kw))
        return self.response(method)
    def delete(self): return self.p._archive_delete(["测试梗"],by_name=True)
    async def upload(self, pending=None):
        return await self.p._alias_upload_core("g1","user",pending or {"测试梗":["测试别名"]},"FAKE-OFFLINE")
    async def detail(self):
        self.p._api_get = mock.AsyncMock(return_value={"item":{"title":"测试梗","slug":"test-slug","content":"在途新正文"}})
        return await self.p._detail_cached("test-slug")
    async def wait_thread(self, event):
        self.assertTrue(await asyncio.to_thread(event.wait,3),"thread barrier timeout")
    async def test_alias_recycled_pending_and_stale_batch_do_not_request(self):
        stale = self.p._alias_pending()
        self.assertEqual(self.delete(),["测试梗"])
        self.assertEqual(self.p._alias_pending(),{})
        result = await self.upload(stale)
        self.assertEqual(self.calls,[])
        self.assertEqual(result["ok"],0)
        self.assertIn("回收站",result["skipped"][0])
    async def test_alias_panel_and_confirm_flow_recheck_after_preview(self):
        event = Event("/梗别名 上传")
        preview = await collect(self.p._alias_upload_flow(event,"g1",""))
        self.assertIn("确认",preview[0][1])
        self.delete()
        confirmed = await collect(self.p._alias_upload_flow(event,"g1","确认"))
        self.assertIn("没有待上传",confirmed[0][1])
        with route(self.p._api_alias_upload,{"targets":["测试梗"]}):
            self.assertEqual((await self.p._api_alias_upload())[1],400)
        self.assertEqual(self.calls,[])
    async def test_alias_request_checks_after_session_await(self):
        async def session_after_delete():
            self.delete()
            return self.session
        self.p._get_session = session_after_delete
        result = await self.upload()
        self.assertEqual(self.calls,[])
        self.assertEqual(result["ok"],0)
    async def test_alias_delete_between_get_and_post_blocks_post(self):
        request = self.p._wiki_request
        async def get_then_delete(method,*args,**kwargs):
            result = await request(method,*args,**kwargs)
            if method == "GET": self.delete()
            return result
        self.p._wiki_request = get_then_delete
        result = await self.upload()
        self.assertEqual([call[0] for call in self.calls],["GET"])
        self.assertEqual(result["ok"],0)
        self.p._quota_add.assert_not_called()
    async def test_alias_each_get_and_post_retry_rechecks_after_backoff(self):
        for method, failure in (("GET",503),("POST",503),("GET","exception"),("POST","exception")):
            with self.subTest(method=method,failure=failure):
                # Reuse the real persistent database under a fresh term for each case.
                term = "目标"+str(len(self.calls))
                self.p._archive_put(term,"材料","search")
                self.p._titles = {term:"slug"+term}
                self.p._aliases = {"别名"+term:{"target":term}}
                self.p._slug_of = lambda target:"slug"+target
                before = len(self.calls)
                async def backoff(_):
                    # A successful deletion proves the HTTP lock was released before sleep.
                    self.p._archive_delete([term],by_name=True)
                def response(current):
                    if current != method: return Response(200,{"items":[{"title":term,"aliases":[]}]})
                    if failure == "exception": raise OSError("offline timeout")
                    return Response(503,{})
                self.response = response
                with mock.patch.object(asyncio,"sleep",side_effect=backoff):
                    result = await self.upload({term:["别名"+term]})
                issued = [call[0] for call in self.calls[before:]]
                self.assertEqual(issued,["GET"] if method=="GET" else ["GET","POST"])
                self.assertEqual(result["ok"],0)
                self.assertTrue(self.p._recycled(term))
    async def test_alias_target_and_slug_are_both_checked_on_every_attempt(self):
        self.p._titles = {}
        self.p._aliases = {}
        self.p._archive_put("isolated-slug","材料","search")
        self.p._archive_delete(["isolated-slug"],by_name=True)
        for terms in (("测试梗","isolated-slug"),("isolated-slug","test-slug")):
            with self.subTest(terms=terms):
                status,data = await self.p._wiki_request("GET","/offline",terms=terms)
                self.assertEqual(status,0)
                self.assertTrue(data["recycle_blocked"])
        self.assertEqual(self.calls,[])
    async def test_alias_request_holds_file_lock_not_sqlite_transaction(self):
        checked = []
        def enter():
            start = time.monotonic()
            with self.assertRaisesRegex(ValueError,"本次未删除"): self.delete()
            self.assertLess(time.monotonic()-start,0.5)
            self.assertTrue(self.p._archive_put("其它正常词","材料","search"))
            checked.append(True)
        self.response = lambda method:Response(200,{"items":[{"title":"测试梗","aliases":[]}]},enter) if method=="GET" else Response(202,{"request_id":"offline-1"},enter)
        result = await self.upload()
        self.assertEqual((result["ok"],len(checked)),(1,2))
        self.assertEqual([call[0] for call in self.calls],["GET","POST"])
        self.p._quota_add.assert_called_once()
        self.delete()
    async def test_alias_lock_busy_skips_without_external_request(self):
        with self.p._term_permit("unrelated") as allowed:
            self.assertTrue(allowed)
            result = await self.upload()
        self.assertEqual(self.calls,[])
        self.assertEqual(result["ok"],0)
        self.assertIn("锁忙",result["skipped"][0])
        self.assertIsNotNone(self.p._archive_get("测试梗"))
    async def test_detail_delete_while_thread_queued_discards_new_response(self):
        started,release = threading.Event(),threading.Event()
        writer = self.p._write_detail_cache
        def queued(slug,detail):
            started.set()
            if not release.wait(5): raise RuntimeError("thread barrier timeout")
            return writer(slug,detail)
        self.p._write_detail_cache = queued
        task = asyncio.create_task(self.detail())
        try:
            await self.wait_thread(started)
            self.assertEqual(len(getattr(self.p,"_term_external_tasks",{})),0)
            self.assertEqual(self.delete(),["测试梗"])
        finally: release.set()
        self.assertIsNone(await task)
        self.assertFalse(self.p._detail_file("test-slug").exists())
        self.assertIsNone(self.p._local_detail("test-slug"))
    async def test_detail_original_write_barrier_makes_delete_busy_until_commit(self):
        started,release = threading.Event(),threading.Event()
        original = self.globals["_write_text"]
        def delayed(path,value):
            started.set()
            if not release.wait(5): raise RuntimeError("thread barrier timeout")
            return original(path,value)
        with mock.patch.dict(self.globals,{"_write_text":delayed}):
            task = asyncio.create_task(self.detail())
            try:
                await self.wait_thread(started)
                self.assertEqual(len(getattr(self.p,"_term_external_tasks",{})),0)
                with self.assertRaisesRegex(ValueError,"本次未删除"): self.delete()
                self.assertFalse(self.p._detail_file("test-slug").exists())
                self.assertIsNotNone(self.p._archive_get("测试梗"))
            finally: release.set()
            self.assertEqual((await task)["content"],"在途新正文")
        self.assertEqual(self.delete(),["测试梗"])
        # The detail completed before successful deletion is still legitimate local data.
        self.assertEqual((await self.p._detail_cached("test-slug"))["content"],"在途新正文")
        self.assertEqual(self.p._api_get.await_count,1)
    async def test_detail_atomic_replace_is_inside_permit(self):
        entered = []
        replace = self.globals["_replace_with_retry"]
        def committing(src,dst,*args,**kwargs):
            with self.assertRaisesRegex(ValueError,"本次未删除"): self.delete()
            self.assertTrue(self.p._archive_put("其它正常词","材料","search"))
            entered.append(True)
            return replace(src,dst,*args,**kwargs)
        with mock.patch.dict(self.globals,{"_replace_with_retry":committing}):
            item = await self.detail()
        self.assertEqual(item["content"],"在途新正文")
        self.assertEqual(entered,[True])
    async def test_detail_recycled_or_busy_write_preserves_existing_cache(self):
        path = self.p._detail_file("test-slug")
        old = {"item":{"title":"测试梗","content":"已存旧正文"}}
        original = json.dumps(old,ensure_ascii=False)
        path.write_text(original,encoding="utf-8")
        new = {"item":{"title":"测试梗","content":"不许覆盖的新响应"}}
        with self.p._term_permit("other") as allowed:
            self.assertTrue(allowed)
            self.assertFalse(await asyncio.to_thread(self.p._write_detail_cache,"test-slug",new))
        self.assertEqual(path.read_text(encoding="utf-8"),original)
        self.delete()
        self.assertFalse(await asyncio.to_thread(self.p._write_detail_cache,"test-slug",new))
        self.assertEqual(path.read_text(encoding="utf-8"),original)
        self.p._api_get = mock.AsyncMock(side_effect=AssertionError("existing local data must not request"))
        self.assertEqual((await self.p._detail_cached("test-slug"))["content"],"已存旧正文")
    async def test_detail_lock_failure_fails_closed_without_creating_cache(self):
        with mock.patch.dict(self.globals,{"recycle_lock":mock.Mock(side_effect=OSError("offline lock error"))}):
            self.assertIsNone(await self.detail())
        self.assertFalse(self.p._detail_file("test-slug").exists())
        self.assertIsNotNone(self.p._archive_get("测试梗"))
