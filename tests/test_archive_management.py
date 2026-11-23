"""卡30：真实生产函数、临时SQLite和离线provider。"""
from __future__ import annotations
import asyncio
import contextlib
import enum
import json
import sqlite3
import sys
import types
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest import mock
from test_main_regression import Probe, load_sync_module
from test_ranking import _new_probe

SUMMARY = "## 来源\n来自讨论区的谐音玩笑，后来在群聊和视频评论中扩散。\n## 用法\n遇到离谱操作时用来调侃，适合熟人之间接梗，不应将无关资讯当成梗义。"
class Event:
    def __init__(self, text, admin=True, uid="u1", scope="g1"):
        self.message_str, self.admin, self.uid, self.scope = text, admin, uid, scope
        self.unified_msg_origin = scope
    def is_admin(self): return self.admin
    def plain_result(self, text): return ("text", text)
    def image_result(self, path): return ("image", path)
class Request:
    def __init__(self, data=None, args=None): self.data, self.args = data or {}, args or {}
    async def get_json(self, **kw): return self.data
def route(method, data=None, args=None):
    return mock.patch.dict(method.__globals__, {"request":Request(data,args), "jsonify":lambda value:value})
def _next_stamp(conn, column):
    """比当前最大值再往后挪 1 毫秒：让连续插入的档案在 created_at 上严格递增。"""
    row = conn.execute("SELECT COALESCE(MAX(" + column + "),0) FROM archive").fetchone()
    return float(row[0] or 0) + 0.001

async def collect(generator): return [item async for item in generator]

class ArchiveManagementTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-card30-")
        self.p = _new_probe(Path(self.tmp.name))
        p = self.p
        p._archive_path = Path(self.tmp.name)/"archive.db"
        p._summary_tasks, p._pending_confirm = {}, {}
        p._titles, p._aliases, p._aliases_groups, p._alias_index = {}, {}, {}, {}
        p._title_exists = lambda word: word in p._titles
        p._scope_of = lambda event:event.scope
        p._sender_identity = lambda event:(event.uid,"user")
        p.config = {"archive_enable":True,"manage_admin_only":True,"reply_mode":"text"}
        p._setting = lambda scope,key,fallback=None:p.config.get(key,fallback)
        p._group_setting = lambda scope,key,fallback=None:p.config.get(key,fallback)
        p._is_blocked = lambda *a,**k:False
    async def asyncTearDown(self):
        for task in self.p._summary_tasks.values(): task.cancel()
        self.tmp.cleanup()
    def put(self, term, hint=SUMMARY):
        # created_at 决定档案编号（ROW_NUMBER ORDER BY created_at, term）。
        # Windows 的 time.time() 最小刻度约 15.6ms，连续两次 put 可能拿到同一个值，
        # 编号就退化成按词名二进制序，用例会随机挂。这里显式保证插入顺序单调。
        self.assertTrue(self.p._archive_put(term,hint,"search"))
        with contextlib.closing(self.p._archive_conn()) as conn, conn:
            conn.execute("UPDATE archive SET created_at=?, updated_at=? WHERE term=?",
                         (_next_stamp(conn, "created_at"), _next_stamp(conn, "updated_at"), term))
    def sql(self, query, params=()):
        with contextlib.closing(self.p._archive_conn()) as conn, conn:
            return conn.execute(query,params).fetchall()
    async def command(self, text, **kw): return await collect(self.p.archive_cmd(Event(text,**kw)))
    async def test_legacy_migration_recycle_payload_and_restart(self):
        with sqlite3.connect(self.p._archive_path) as conn:
            conn.execute("CREATE TABLE archive(term TEXT PRIMARY KEY,hint TEXT,source TEXT,status TEXT,created_at REAL,updated_at REAL,hits INTEGER)")
            conn.execute("INSERT INTO archive VALUES(?,?,?,?,?,?,?)",("旧档案",SUMMARY,"search","ok",1,2,8))
        first = self.p._archive_page("",1,10)["items"][0]
        self.assertEqual((first["number"],first["hits"],first["created_at"]),(1,8,1))
        self.assertTrue(self.p._archive_material("旧档案")["legacy"])
        self.p._archive_delete(["旧档案"],by_name=True)
        payload = json.loads(self.sql("SELECT payload FROM archive_recycle")[0][0])
        self.assertEqual((payload["hint"],payload["raw_hint"],payload["original_source"],payload["hits"]),(SUMMARY,SUMMARY,"search",8))
        other = _new_probe(Path(self.tmp.name))
        other._archive_path = self.p._archive_path
        self.assertTrue(other._recycled("旧档案"))
        self.assertFalse(other._archive_put("旧档案","不能写回","search"))
    async def test_numbering_page_tail_search_and_batch_snapshot(self):
        for n in range(21): self.put(f"词{n:02}")
        self.sql("UPDATE archive SET created_at=10,updated_at=99")
        first,tail = self.p._archive_page("",1,10,"asc"),self.p._archive_page("",3,10,"asc")
        self.assertEqual((first["pages"],len(first["items"]),tail["items"][0]["number"]),(3,10,21))
        self.assertTrue(self.p._archive_page("",4,10)["out_of_range"])
        self.assertEqual(self.p._archive_page("词10",1,10)["items"][0]["number"],11)
        self.assertEqual(self.p._archive_delete(["1","3"]),["词00","词02"])
        left = self.p._archive_page("",1,10,"asc")["items"]
        self.assertEqual([(r["number"],r["term"]) for r in left[:2]],[(1,"词01"),(2,"词03")])
    async def test_number_delete_replayed_message_remains_idempotent_after_restart(self):
        self.put("甲词"); self.put("乙词")
        event = Event("/梗档案 删除 1")
        event.message_obj = NS(message_id="qq-message-123")
        await collect(self.p.archive_cmd(event))
        await collect(self.p.archive_cmd(event))
        self.assertEqual([r["term"] for r in self.p._archive_page("",1,10)["items"]],["乙词"])
        restarted = _new_probe(Path(self.tmp.name))
        restarted._archive_path = self.p._archive_path
        key = json.dumps(["g1","u1","qq-message-123","删除 1"],ensure_ascii=False)
        self.assertEqual(restarted._archive_delete(["1"],request_id=key),["甲词"])
        self.assertEqual(restarted._archive_page("",1,10)["total"],1)
    async def test_material_and_summary_write_rollback_together(self):
        self.put("测试词","旧内容")
        before = self.p._archive_material("测试词")
        self.sql("CREATE TRIGGER reject_raw BEFORE UPDATE OF raw_hint ON archive BEGIN SELECT RAISE(ABORT,'test raw write failure'); END")
        self.assertFalse(self.p._archive_put("测试词",SUMMARY,"llm",raw_hint="新材料",original_source="search"))
        self.assertEqual(self.p._archive_material("测试词"),before)
    async def test_background_summary_does_not_override_new_manual_edit(self):
        self.put("测试词")
        async def chat(**kw):
            self.sql("UPDATE archive SET hint='人工更新',source='manual',updated_at=updated_at+1 WHERE term='测试词'")
            return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        await self.p._archive_search_summary("测试词","测试词新搜索原文","g1")
        self.assertEqual(self.p._archive_material("测试词")["hint"],"人工更新")
    async def test_atomic_invalid_batch_rollback_and_named_idempotence(self):
        self.put("甲词"); self.put("乙词")
        with self.assertRaises(ValueError): self.p._archive_delete(["甲词","不存在"],by_name=True)
        self.assertEqual(self.p._archive_page("",1,10)["total"],2)
        self.assertEqual(self.sql("SELECT COUNT(*) FROM archive_recycle")[0][0],0)
        self.assertEqual(self.p._archive_delete(["甲词","甲词"],by_name=True),["甲词"])
        self.assertEqual(self.p._archive_delete(["甲词"],by_name=True),[])
    async def test_numeric_name_uses_explicit_name_selector(self):
        self.put("普通词"); self.put("666")
        result = await self.command("/梗档案 删除 按名 666")
        self.assertIn("1 条",result[0][1])
        self.assertEqual([r["term"] for r in self.p._archive_page("",1,10)["items"]],["普通词"])
        self.assertTrue(self.p._recycled("６６６"))
    async def test_alias_case_punctuation_repetition_slug_and_new_alias(self):
        self.p._aliases = {"叫法":{"target":"Test梗"}}
        self.p._aliases_groups = {"g1":{"群叫法":"叫法"}}
        self.p._titles = {"Test梗":"test-slug"}
        self.put("Test梗"); self.p._archive_delete(["Test梗"],by_name=True)
        for q in ("ＴＥＳＴ梗","test梗!","Test梗Test梗","叫法","群叫法","test-slug"):
            self.assertTrue(self.p._recycled(q),q)
        self.p._aliases_lock = asyncio.Lock()
        self.p._aliases_path = Path(self.tmp.name) / "aliases.json"
        self.p._backup_previous = self.p._ensure_v1_backup = lambda path: None
        with route(self.p._api_aliases_save, {"alias": "后来别名", "target": "Test梗"}):
            saved = await self.p._api_aliases_save()
        self.assertEqual(saved["status"], "ok")
        self.assertTrue(self.p._recycled("后来别名"))
        self.assertFalse(self.p._recycled("其它词"))
    async def test_prompt_reaches_provider_and_raw_source_preserved(self):
        self.put("测试词")
        self.p._archive_save_material("测试词","搜索原文 https://source.invalid/example 证据","web_search")
        calls = []
        async def chat(**kw):
            calls.append(kw); return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        self.assertTrue(await self.p._archive_rewrite("测试词","去掉旅游内容"))
        for text in ("去掉旅游内容","https://source.invalid/example","web_search"):
            self.assertIn(text,calls[0]["prompt"])
        row = self.p._archive_material("测试词")
        self.assertTrue(row["hint"].startswith(SUMMARY+"\n\n## 参考链接"))
        self.assertEqual((row["source"],row["legacy"]),("web_search",False))
        self.assertIn("https://source.invalid/example",row["raw"])
    async def test_search_tool_raw_material_survives_initial_summary(self):
        raw = "测试词是群聊中的谐音梗。资料证据与语境。" * 8 + " https://source.invalid/original"
        calls = []
        class Tool:
            async def call(self, shim, **kw): calls.append(kw); return raw
        module = types.ModuleType("astrbot.core.tools.web_search_tools")
        module.DeepSeekWebSearchTool = Tool
        parent = types.ModuleType("astrbot.core.tools")
        parent.web_search_tools = module
        self.p.context = NS(get_config=lambda **kw:{"provider_settings":{"web_search":True,"websearch_provider":"deepseek"}})
        with mock.patch.dict(sys.modules,{"astrbot.core.tools":parent,"astrbot.core.tools.web_search_tools":module}):
            material = await self.p._astrbot_search(Event("测试词"),"测试词")
        self.assertEqual(material,raw)
        self.assertEqual(calls[0]["query"],"测试词")
        async def chat(**kw): return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        await self.p._archive_search_summary("测试词",material,"g1")
        stored = self.p._archive_material("测试词")
        self.assertEqual(stored["raw"],raw)
        self.assertFalse(stored["legacy"])
        self.assertTrue(stored["hint"].startswith(SUMMARY+"\n\n## 参考链接"))
        self.p._archive_delete(["测试词"],by_name=True)
        payload = json.loads(self.sql("SELECT payload FROM archive_recycle")[0][0])
        self.assertEqual(payload["raw_hint"],raw)
    async def test_archive_list_alias_and_command_prompt_request(self):
        self.put("测试词"); specs = []
        async def rich(event,spec,text,kind): specs.append(spec); yield ("image","sample")
        self.p._rich = rich
        await self.command("/梗档案列表")
        self.assertEqual(specs[0]["title"],"梗档案")
        calls = []
        async def chat(**kw): calls.append(kw); return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        result = await self.command("/梗档案 重整 测试词 | 排除无关资讯")
        self.assertIn("已按纠错方向",result[0][1])
        self.assertIn("排除无关资讯",calls[0]["prompt"])
    async def test_sync_legacy_db_and_normal_term_refresh_compatibility(self):
        sync = load_sync_module()
        data = Path(self.tmp.name)
        with sqlite3.connect(data/"search_archive.db") as conn:
            conn.execute("CREATE TABLE archive(term TEXT PRIMARY KEY,hint TEXT)")
        with mock.patch.object(sync,"api_get",return_value={"item":{"title":"普通词","usage":"新正文"}}) as get:
            sync.fetch_details(data,{"普通词":"normal"},0,refresh={"normal"})
        self.assertEqual(get.call_count,1)
        self.assertTrue((data/"details/normal.json").exists())
    async def test_sync_recycled_term_skips_force_refresh_and_keeps_local_cache(self):
        sync = load_sync_module(); data = Path(self.tmp.name)
        self.p._archive_path = data/"search_archive.db"
        self.put("测试词"); self.p._archive_delete(["测试词"],by_name=True)
        (data/"details").mkdir()
        old=data/"details/old.json"; old.write_text("旧词库正文",encoding="utf-8")
        with mock.patch.object(sync,"api_get",side_effect=AssertionError("must not request")):
            _,resolved=sync.fetch_details(data,{"测试词":"old"},0,refresh={"old"})
        self.assertIn("old",resolved)
        self.assertEqual(old.read_text(encoding="utf-8"),"旧词库正文")
    async def test_sync_network_allows_delete_and_discards_late_detail(self):
        sync = load_sync_module(); data=Path(self.tmp.name)
        self.p._archive_path=data/"search_archive.db"; self.put("测试词")
        def response(url, **kwargs):
            self.assertEqual(self.p._archive_delete(["测试词"], by_name=True), ["测试词"])
            self.assertTrue(self.p._archive_put("其它词", SUMMARY, "search"))
            return {"item": {"title": "测试词", "usage": "详情"}}
        with mock.patch.object(sync, "api_get", side_effect=response) as get:
            sync.fetch_details(data, {"测试词": "test"}, 0, refresh={"test"})
        get.assert_called_once()
        self.assertIsNone(self.p._archive_material("测试词"))
        self.assertFalse((data / "details/test.json").exists())
        self.assertTrue(self.p._recycled("测试词"))
    async def test_sync_delete_between_response_and_write_discards_result(self):
        sync=load_sync_module(); data=Path(self.tmp.name)
        self.p._archive_path=data/"search_archive.db"; self.put("测试词")
        original=sync.api_get_retry
        def response_then_delete(*args,**kwargs):
            result=original(*args,**kwargs)
            self.p._archive_delete(["测试词"],by_name=True)
            return result
        with mock.patch.object(sync,"api_get",return_value={"item":{"title":"测试词"}}), mock.patch.object(sync,"api_get_retry",side_effect=response_then_delete):
            sync.fetch_details(data,{"测试词":"test"},0,refresh={"test"})
        self.assertFalse((data/"details/test.json").exists())
    async def test_sync_retry_rechecks_after_deletion_during_backoff(self):
        sync=load_sync_module(); data=Path(self.tmp.name)
        self.p._archive_path=data/"search_archive.db"; self.put("测试词")
        error=sync.urllib.error.HTTPError("https://source.invalid",429,"rate",{},None)
        with mock.patch.object(sync,"api_get",side_effect=error) as get, mock.patch.object(sync.time,"sleep",side_effect=lambda _:self.p._archive_delete(["测试词"],by_name=True)):
            sync.fetch_details(data,{"测试词":"test"},0,refresh={"test"})
        self.assertEqual(get.call_count,1)
    async def test_sync_permit_is_exclusive_across_real_processes(self):
        import subprocess
        guard_path=Path(__file__).resolve().parents[1]
        code="import sys; sys.path.insert(0,sys.argv[1]); from recycle_guard import recycle_lock,RecycleBusy; from pathlib import Path\ntry:\n with recycle_lock(Path(sys.argv[2])): pass\nexcept RecycleBusy: sys.exit(7)"
        sync=load_sync_module()
        with sync.detail_permit(self.p._archive_path,"测试词","test") as allowed:
            self.assertTrue(allowed)
            result=subprocess.run([sys.executable,"-B","-c",code,str(guard_path),str(self.p._archive_path)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=5)
            self.assertEqual(result.returncode,7)
        result=subprocess.run([sys.executable,"-B","-c",code,str(guard_path),str(self.p._archive_path)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=5)
        self.assertEqual(result.returncode,0)
    async def test_empty_prompt_timeout_invalid_response_preserve_old(self):
        self.put("测试词","旧档案内容不可覆盖")
        calls = []
        async def chat(**kw): calls.append(kw); raise asyncio.TimeoutError()
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        self.assertFalse(await self.p._archive_rewrite("测试词","  "))
        self.assertEqual(calls,[])
        self.assertFalse(await self.p._archive_rewrite("测试词","保留梗义"))
        async def invalid(**kw): return NS(completion_text="无关短响应")
        self.p._pick_gate_provider = lambda:NS(text_chat=invalid)
        self.assertFalse(await self.p._archive_rewrite("测试词","保留梗义"))
        self.assertEqual(self.p._archive_material("测试词")["hint"],"旧档案内容不可覆盖")
    async def test_manual_edit_wins_over_inflight_summary(self):
        self.put("测试词")
        async def chat(**kw):
            self.sql("UPDATE archive SET hint='人工新稿',updated_at=updated_at+1 WHERE term='测试词'")
            return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        self.assertFalse(await self.p._archive_rewrite("测试词","精简"))
        self.assertEqual(self.p._archive_material("测试词")["hint"],"人工新稿")
    async def test_delete_before_start_prevents_external(self):
        self.put("测试词"); calls = []
        async def operation(): calls.append("external"); return "result"
        task = asyncio.create_task(self.p._external_for_term("测试词",operation,"blocked"))
        self.p._archive_delete(["测试词"],by_name=True)
        self.assertEqual(await task,"blocked"); self.assertEqual(calls,[])
    async def test_delete_inflight_no_writeback_even_if_provider_ignores_cancel(self):
        self.put("测试词"); started = asyncio.Event()
        async def chat(**kw):
            started.set()
            try: await asyncio.Event().wait()
            except asyncio.CancelledError: return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        task = asyncio.create_task(self.p._archive_rewrite("测试词","整理"))
        await started.wait(); self.p._archive_delete(["测试词"],by_name=True)
        self.assertFalse(await task)
        self.assertIsNone(self.p._archive_material("测试词"))
        self.assertFalse(self.p._archive_put("测试词",SUMMARY,"llm"))
    async def test_recycled_network_gate_refresh_routes_are_blocked(self):
        self.put("测试词"); self.p._archive_delete(["测试词"],by_name=True)
        self.p._api_get = mock.AsyncMock(side_effect=AssertionError("must not request"))
        self.p._pick_gate_provider = mock.Mock(side_effect=AssertionError("must not select provider"))
        self.assertIsNone(await self.p._search_online("测试词"))
        self.assertEqual(await self.p._cand_online_fill("测试词","g1",[]),[])
        self.assertEqual(await self.p._gate_llm("测试词","测试词"),(False,""))
        self.assertEqual(await self.p._network_stage(Event("测试词"),"测试词","model",time.time(),"g1"),"")
        self.assertFalse(await self.p._archive_rewrite("测试词","强制刷新"))
        self.p._api_get.assert_not_awaited()
    async def test_existing_local_dictionary_still_readable(self):
        self.put("测试词"); self.p._archive_delete(["测试词"],by_name=True)
        self.p._lookup_slang = lambda *a,**k:"已有本地解释"
        self.p._cache = {}
        self.assertIn("已有本地解释",await self.p.lookup("测试词"))
        self.p._local_detail = lambda slug:{"title":"测试词","usage":"本地正文"}
        self.assertEqual((await self.p._detail_cached("测试词"))["usage"],"本地正文")
    async def test_list_empty_tail_invalid_and_out_of_range(self):
        self.assertIn("还没有",(await self.command("/梗档案"))[0][1])
        for n in range(11): self.put(f"词{n}")
        specs = []
        async def rich(event,spec,text,kind): specs.append(spec); yield ("image","sample")
        self.p._rich = rich
        await self.command("/梗档案 翻页 2")
        self.assertEqual(specs[0]["title"],"梗档案")
        self.assertIn("2 / 2",specs[0]["subtitle"])
        self.assertEqual(len(specs[0]["sections"][0]["rows"]),1)
        self.assertIn("翻页",specs[0]["sections"][1]["text"])
        for arg in ("0","-1","1.5","3"):
            self.assertIn("页",(await self.command("/梗档案 翻页 "+arg))[0][1])
    async def test_detail_real_entry_reply_image_text_and_failure(self):
        self.put("测试词"); self.p._render_card = lambda data:Path(self.tmp.name)/"card.png"
        self.p.config["reply_mode"] = "image"
        self.assertEqual((await self.command("/梗档案 测试词"))[0][0],"image")
        self.p.config["reply_mode"] = "text"
        self.assertEqual((await self.command("/梗档案 测试词"))[0][0],"text")
        self.p.config["reply_mode"] = "image"
        self.p._render_card = mock.Mock(side_effect=RuntimeError("render failed"))
        self.assertEqual((await self.command("/梗档案 测试词"))[0][0],"text")
    async def test_permissions_confirmation_actor_and_recheck(self):
        self.put("测试词"); self.p._archive_rewrite = mock.AsyncMock(return_value=True)
        for text in ("删除 1","重整 测试词 | 要求","清空","清空 确认"):
            await self.command("/梗档案 "+text,admin=False)
        self.p._archive_rewrite.assert_not_awaited()
        await self.command("/梗档案 清空"); await self.command("/梗档案 清空")
        await self.command("/梗档案 清空 确认",uid="u2")
        await self.command("/梗档案 清空 确认",admin=False)
        self.assertEqual(self.p._archive_page("",1,10)["total"],1)
        await self.command("/梗档案 清空 确认")
        self.assertEqual(self.p._archive_page("",1,10)["total"],0)
        self.assertTrue(self.p._recycled("测试词"))
    async def test_panel_real_delete_and_summary_routes(self):
        self.put("测试词"); method = self.p._api_archive_summarize
        with route(method,{"direction":"  "}): self.assertEqual((await method())[1],400)
        calls = []
        async def chat(**kw): calls.append(kw); return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        version = self.p._archive_material("测试词")["version"]
        data = {"term":"测试词","direction":"删掉无关内容","version":version,"draft":SUMMARY}
        with route(method,data): self.assertEqual((await method())["status"],"ok")
        self.assertEqual(self.p._archive_material("测试词")["version"],version)
        self.assertIn("删掉无关内容",calls[0]["prompt"])
        with route(self.p._api_archive_delete,{"terms":["测试词"]}):
            self.assertEqual((await self.p._api_archive_delete())["removed"],1)
        with route(method,data): self.assertEqual((await method())[1],409)
        self.assertEqual(len(calls),1)

class RankingManagementTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-rank30-")
        p = self.p = _new_probe(Path(self.tmp.name))
        p._pending_confirm = {}
        p._scope_of = lambda event:event.scope
        p._sender_identity = lambda event:(event.uid,"user")
        p._may_manage = lambda event,scope:event.admin
        p._is_blocked = lambda *a,**k:False
        p._titles = {"666":"a","正常梗":"b","6":"c","梗":"d"}
        p._trie = p._trie_terms_for("g1")[0]; p._trie_ready = True
        p._scope_tries = {"g1":None,"g2":None}
    def tearDown(self): self.tmp.cleanup()
    def test_message_components_ignore_at_sender_metadata_and_cq(self):
        class Kind(str,enum.Enum):
            Plain="Plain"
            At="At"
        event = Event("[CQ:at,qq=666123] 伪造字符串666")
        event.message_obj = NS(sender={"user_id":"666"},message=[NS(type=Kind.At,qq="666"),NS(type=Kind.Plain,text="正常梗"),{"type":"at","data":{"qq":"666"}},{"type":"text","data":{"text":"666"}}])
        self.assertEqual(self.p._message_text(event),"正常梗  666")
        self.assertEqual(self.p._message_text(Event("[CQ:at,qq=666123] 正常梗 @666123")),"正常梗")
    def test_numeric_qq_substring_rejected_multidigit_kept(self):
        self.p._buffer_ranking("g1","QQ 1666123456 正常梗")
        self.p._buffer_ranking("g1","666")
        self.p._buffer_ranking("g1","6 梗")
        self.assertEqual({term:n for (_,term,_),n in self.p._rank_buffer.items()},{"正常梗":1,"666":1})
    async def test_delete_flushes_buffers_preserves_other_group_and_dictionary(self):
        self.p._buffer_ranking("g1","正常梗 666"); self.p._buffer_ranking("g2","正常梗")
        self.assertEqual(self.p._ranking_delete("g1","666"),1)
        self.assertEqual([r["term"] for r in self.p._ranking_rows("g1",0)[0]],["正常梗"])
        self.p._ranking_delete("g1"); self.p._flush_stats_blocking()
        self.assertEqual(self.p._ranking_rows("g1",0)[0],[])
        self.assertEqual(self.p._ranking_rows("g2",0)[1],1)
        self.assertEqual(self.p._titles["正常梗"],"b")
    async def test_command_confirmation_and_admin_recheck(self):
        self.p._buffer_ranking("g1","正常梗")
        for text,admin,uid in [("清空 确认",True,"u1"),("清空",False,"u1"),("清空",True,"u1"),("清空",True,"u1"),("清空 确认",True,"u2"),("清空 确认",False,"u1")]:
            await collect(self.p.rank_cmd(Event("/梗榜 "+text,admin,uid)))
        self.p._flush_stats_blocking()
        self.assertEqual(self.p._ranking_rows("g1",0)[1],1)
        await collect(self.p.rank_cmd(Event("/梗榜 清空 确认")))
        self.assertEqual(self.p._ranking_rows("g1",0)[1],0)
    async def test_panel_real_delete_and_clear_token(self):
        self.p._buffer_ranking("g1","正常梗 666"); method = self.p._api_ranking_delete
        with route(method,{"scope":"g1","term":"666"}): self.assertEqual((await method())["status"],"ok")
        with route(method,{"scope":"g1","clear":True}): token = (await method())["token"]
        self.assertEqual(self.p._ranking_rows("g1",0)[1],1)
        with route(method,{"scope":"g1","clear":True,"token":token}): self.assertEqual((await method())["status"],"ok")
        self.assertEqual(self.p._ranking_rows("g1",0)[1],0)

if __name__ == "__main__": unittest.main()
