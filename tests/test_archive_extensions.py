"""Card30 extensions: production functions with temporary SQLite and mocked external I/O."""
from __future__ import annotations
import asyncio
import contextlib
import json
import sqlite3
import unittest
from types import SimpleNamespace as NS
from unittest import mock
from test_archive_management import ArchiveManagementTests as Fixtures, Event, SUMMARY, collect, route
from test_main_regression import Probe

parse_summary = Probe._summarize_search.__globals__["parse_summary"]

class DraftTests(unittest.TestCase):
    def draft(self, **updates):
        payload = {"content_md": SUMMARY, "tags":["谐音"], "keywords":["群聊"], "optional_evidence":{}}
        payload.update(updates)
        return json.dumps(payload, ensure_ascii=False)

    def test_required_sections_optional_omission_and_no_fabricated_metadata(self):
        result = parse_summary(self.draft(content_md=SUMMARY+"\n## 常见搭配\n未找到\n## 演化\n凭空演化", tags=["谐音","捏造"]), "谐音用于群聊", strict=True)
        self.assertEqual(str(result), SUMMARY)
        self.assertEqual((result.tags,result.keywords), (["谐音"],["群聊"]))
        self.assertNotIn("参考链接", result)
        for content in ("## 用法\n正文", "## 来源\n\n## 用法\n正文", SUMMARY+"\n## 注意\n正文", "前言\n"+SUMMARY):
            self.assertEqual(parse_summary(self.draft(content_md=content), "谐音群聊", strict=True), "")

    def test_supported_optional_sections_and_actual_links_only(self):
        evidence = "谐音用于群聊。常与反转搭配，后来用于视频评论。https://evidence.example/a https://127.0.0.1/private"
        content = SUMMARY+"\n## 常见搭配\n常与反转搭配。\n## 演化\n后来用于视频评论。"
        result = parse_summary(self.draft(content_md=content, optional_evidence={"常见搭配":"常与反转搭配", "演化":"后来用于视频评论"}), evidence, strict=True)
        self.assertIn("## 演化", result)
        self.assertIn("[参考 1](<https://evidence.example/a>)", result)
        self.assertNotIn("127.0.0.1", result)
        self.assertNotIn("evidence.example", result.split("## 用法")[0])
        for text in (SUMMARY+" https://invented.example/page", SUMMARY+" www.fake.example", "not json", "[]", "来源：有据起源\n用法：通常群聊接梗\n常见搭配：凭空捏造"):
            self.assertEqual(parse_summary(text, evidence, strict=True), "")

    def test_bad_json_and_metadata_fail_closed(self):
        for output in ('{', '{"content_md":[]}', self.draft(tags="wrong"), self.draft(keywords=["bad,comma"]), self.draft(content_md=SUMMARY+"x"*1201)):
            self.assertEqual(parse_summary(output, "谐音群聊", strict=True), "")

class ExtensionTests(unittest.IsolatedAsyncioTestCase):
    setUp, asyncTearDown = Fixtures.setUp, Fixtures.asyncTearDown
    put, sql = Fixtures.put, Fixtures.sql

    async def invoke(self, name, data=None, args=None):
        method=getattr(self.p,name)
        with route(method,data,args): return await method()

    def video_setup(self):
        self.p._submissions_path=self.p._data_dir/"submissions.db"
        self.p.config.update(contribute_enable=True,contribute_admin_only=True)
        self.p._read_credentials=lambda:{"token":"offline","expires_at":""}
        self.p._credential_state=lambda:{"connected":True,"token_invalid":False,"expired":False,"expires_in_days":30}
        self.calls=[]
        async def wiki(method,path,payload=None,**kw):
            self.calls.append((method,path,payload,kw))
            return 202,{"request_id":"offline-request-123","status":"queued"}
        self.p._wiki_request=wiki
        return wiki

    def sub_sql(self, query, args=()):
        with contextlib.closing(self.p._submissions_conn()) as conn,conn:
            return conn.execute(query,args).fetchall()

    async def test_metadata_preview_no_write_save_cas_and_background_storage(self):
        self.put("测试词")
        self.p._archive_save_material("测试词","群聊 谐音 反转搭配 https://source.example/actual","search")
        before=self.p._archive_material("测试词")
        async def chat(**kw):
            return NS(completion_text=json.dumps({"content_md":SUMMARY,"tags":["谐音","虚构分类"],"keywords":["群聊"],"optional_evidence":{}},ensure_ascii=False))
        self.p._pick_gate_provider=lambda:NS(text_chat=chat)
        preview=await self.invoke("_api_archive_summarize",{"term":"测试词","direction":"整理","version":before["version"],"draft":SUMMARY})
        self.assertEqual(self.p._archive_material("测试词"),before)
        self.assertEqual((preview["tags"],preview["keywords"]),(["谐音"],["群聊"]))
        self.assertIn("https://source.example/actual",preview["hint"])
        saved=await self.invoke("_api_archive_save",{"term":"测试词","version":before["version"],"hint":preview["hint"],"tags":["手动分类"],"keywords":["手动关键词"]})
        self.assertEqual(saved["status"],"ok")
        current=self.p._archive_material("测试词")
        self.assertEqual((current["tags"],current["keywords"]),(["手动分类"],["手动关键词"]))
        self.assertNotEqual(current["version"],before["version"])
        self.assertEqual((await self.invoke("_api_archive_save",{"term":"测试词","version":before["version"],"hint":SUMMARY,"tags":[]}))[1],409)
        self.assertEqual((await self.invoke("_api_archive_detail",args={"term":"测试词"}))["tags"],["手动分类"])
        self.p._archive_delete(["测试词"],by_name=True)
        payload=json.loads(self.sql("SELECT payload FROM archive_recycle")[0][0])
        self.assertEqual(json.loads(payload["tags_json"]),["手动分类"])
        await self.p._archive_search_summary("新词条","群聊 谐音 https://source.example/new","g1")
        self.assertEqual(self.p._archive_material("新词条")["tags"],["谐音"])

    async def test_metadata_bound_to_actual_sources_not_direction_or_draft(self):
        self.put("测试词")
        self.p._archive_save_material("测试词","原材料无相关分类","search")
        async def chat(**kw):
            return NS(completion_text=json.dumps({"content_md":SUMMARY,"tags":["管理员猜测"],"keywords":["网页术语"],"optional_evidence":{}},ensure_ascii=False))
        self.p._pick_gate_provider=lambda:NS(text_chat=chat)
        sources=[{"url":"https://source.example/actual","text":"网页术语来自页面正文。"}]
        result=await self.p._summarize_search("测试词","","管理员猜测 https://invented.example",correction={"material":self.p._archive_material("测试词"),"draft":"管理员猜测","sources":sources})
        self.assertEqual((result.tags,result.keywords),([],["网页术语"]))
        self.assertNotIn("invented.example",result)
        self.assertIn("source.example/actual",result)

    async def test_upload_payload_contains_supported_metadata_and_checks_late_cas(self):
        self.put("测试词")
        version=self.p._archive_material("测试词")["version"]
        self.p._require_contrib=lambda *a:None
        self.p._contrib_quota_block=lambda *a:None
        self.p._local_match=lambda *a:None
        self.p._read_credentials=lambda:{"token":"offline"}
        self.p._submission_add=lambda *a,**kw:None
        self.p._quota_add=lambda *a:None
        posted=[]
        async def public(*a):return "miss",{}
        async def wiki(method,path,payload=None,**kw):posted.append(payload);return 202,{"request_id":"offline-id"}
        self.p._public_lookup,self.p._wiki_request=public,wiki
        data={"archive_term":"测试词","version":version,"title":"新投稿标题","content_md":SUMMARY,"tags":["分类一","分类二"],"keywords":["检索词"]}
        result=await self.invoke("_api_contrib_create",data)
        self.assertEqual(result["status"],"ok")
        self.assertEqual(posted[0]["changes"],{"title":"新投稿标题","content_md":SUMMARY,"tags_csv":"分类一,分类二","keywords":["检索词"]})
        async def changed(*a):
            self.p._archive_commit("测试词",SUMMARY+"更新",version,tags=["另一分类"])
            return "miss",{}
        self.p._public_lookup=changed
        self.assertEqual((await self.invoke("_api_contrib_create",data))[1],409)
        self.assertEqual(len(posted),1)
        data["tags"]="bad"
        self.assertEqual((await self.invoke("_api_contrib_create",data))[1],409)

    async def test_video_explicit_entry_duplicate_and_persisted_receipt(self):
        self.video_setup()
        result,status=await self.invoke("_api_contrib_video",{"video":"https://www.bilibili.com/video/BV1xx411c7mD/?share=1","reason":"片中有梗"})
        self.assertEqual(status,200)
        self.assertEqual(self.calls[0][1],"/api/v1/integrations/video-requests")
        self.assertEqual(self.calls[0][2],{"video":"BV1xx411c7mD","reason":"片中有梗"})
        self.assertTrue(self.calls[0][3]["idem"])
        self.assertEqual(self.calls[0][3]["terms"],("BV1xx411c7mD",))
        self.assertIn("不代表",result["message"])
        self.assertEqual(self.sub_sql("SELECT kind,title FROM submissions")[0][0],"video")
        self.assertEqual(self.p._quota_count(),1)
        duplicate,status=await self.p._submit_video("BV1xx411c7mD","改理由","g1","u1","command")
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(len(self.calls),1)

    async def test_video_unknown_retry_reuses_key_body_quota_across_reload(self):
        self.video_setup()
        async def lost(method,path,payload=None,**kw):self.calls.append((payload,kw));return 0,{}
        self.p._wiki_request=lost
        first,status=await self.p._submit_video("BV1xx411c7mD","原理由","g1","u1","command")
        self.assertEqual(status,502);self.assertIn("未知",first["message"])
        self.p._video_submit_lock=asyncio.Lock()
        async def retry(method,path,payload=None,**kw):self.calls.append((payload,kw));return 202,{"request_id":"retry-offline-id"}
        self.p._wiki_request=retry
        result,status=await self.p._submit_video("BV1xx411c7mD","新理由","g2","u2","panel")
        self.assertEqual(status,200)
        self.assertEqual(self.calls[0][0],self.calls[1][0])
        self.assertEqual(self.calls[0][1]["idem"],self.calls[1][1]["idem"])
        self.assertEqual(self.p._quota_count(),1)
        self.assertEqual(self.sub_sql("SELECT scope FROM submissions")[0][0],"g1")

    async def test_video_command_permissions_config_bad_input_and_tombstone(self):
        self.video_setup()
        out=await collect(self.p.contribute_video_cmd(Event("/梗视频 BV1xx411c7mD 原理由",admin=False)))
        self.assertIn("管理",out[0][1]);self.assertFalse(self.calls)
        self.p.config["contribute_enable"]=False
        self.assertEqual((await self.p._submit_video("BV1xx411c7mD","理由","g1","u1","command"))[1],400)
        self.p.config["contribute_enable"]=True
        for video in ("BVbad","https://127.0.0.1/video/BV1xx411c7mD","https://www.bilibili.com.evil/video/BV1xx411c7mD"):
            self.assertEqual((await self.p._submit_video(video,"理由","g1","u1","command"))[1],400)
        self.put("BV1xx411c7mD");self.p._archive_delete(["BV1xx411c7mD"],by_name=True)
        self.assertEqual((await self.p._submit_video("BV1xx411c7mD","理由","g1","u1","command"))[1],409)
        self.assertFalse(self.calls)
        out=await collect(self.p.contribute_video_cmd(Event("/梗视频 BV2xx411c7mD 理由",admin=True)))
        self.assertIn("站方已受理",out[0][1]);self.assertEqual(len(self.calls),1)

    async def test_video_limits_and_failures_never_claim_success(self):
        self.video_setup()
        for code in (401,403,429,422,409,500):
            video="BV"+str(code).zfill(10)
            self.p._mark_token_invalid=mock.Mock()
            async def fail(*a,**kw):return code,{}
            self.p._wiki_request=fail
            result,status=await self.p._submit_video(video,"理由","g1","u1","command")
            self.assertEqual(result["status"],"error")
            self.assertNotEqual(status,200)
            if code in (401,403):self.p._mark_token_invalid.assert_called_once()
            if code in (422,409):
                self.p._wiki_request=mock.AsyncMock(side_effect=AssertionError("must not retry"))
                self.assertEqual((await self.p._submit_video(video,"理由","g1","u1","command"))[1],409)
        for n in range(20):
            self.sub_sql("INSERT OR IGNORE INTO video_operations(video,idem_key,reason,scope,uid,created_at) VALUES(?,?,?,?,?,?)",(f"quota-{n}",str(n),"r","g1","u1",__import__("time").time()))
        self.assertEqual((await self.p._submit_video("BV3xx411c7mD","理由","g1","u1","command"))[1],429)

    async def test_video_concurrency_and_receipt_transaction_failure_retries_safely(self):
        self.video_setup();started,release=asyncio.Event(),asyncio.Event()
        async def delayed(method,path,payload=None,**kw):
            self.calls.append((payload,kw));started.set();await release.wait();return 202,{"request_id":"transaction-id"}
        self.p._wiki_request=delayed
        first=asyncio.create_task(self.p._submit_video("BV1xx411c7mD","理由","g1","u1","command"))
        await asyncio.wait_for(started.wait(),2)
        second=asyncio.create_task(self.p._submit_video("BV1xx411c7mD","新理由","g1","u1","command"))
        release.set();a,b=await asyncio.gather(first,second)
        self.assertEqual(len(self.calls),1);self.assertTrue(b[0]["duplicate"])
        self.sub_sql("CREATE TRIGGER reject_receipt BEFORE INSERT ON submissions BEGIN SELECT RAISE(ABORT,'offline receipt failure'); END")
        with self.assertRaises(sqlite3.Error):await self.p._submit_video("BV2xx411c7mD","原理由","g1","u1","command")
        self.assertEqual(self.sub_sql("SELECT request_id FROM video_operations WHERE video=?",("BV2xx411c7mD",))[0][0],"")
        self.sub_sql("DROP TRIGGER reject_receipt")
        old_key=self.calls[-1][1]["idem"]
        await self.p._submit_video("BV2xx411c7mD","新理由","g1","u1","command")
        self.assertEqual(self.calls[-1][1]["idem"],old_key)
        self.assertEqual(self.calls[-1][0]["reason"],"原理由")
        self.assertEqual(self.p._quota_count(),2)

    async def test_video_progress_candidates_and_ten_second_poll_guard(self):
        self.video_setup()
        await self.p._submit_video("BV1xx411c7mD","理由","g1","u1","command")
        data={"status":"done","video_task":{"status":"done","progress_pct":100},"result":{"message":"解析完成"},
              "proposals":[{"title":"候选甲","status":"approved","entry_slug":"candidate-a","review_note":"已审核"},{"title":"候选乙","status":"rejected","review_note":"不成立"}]}
        async def status(*a,**kw):self.calls.append((a,kw));return 200,data
        self.p._wiki_request=status
        result=await self.invoke("_api_contrib_request",args={"request_id":"offline-request"})
        self.assertIn("候选甲",result["review_note"]);self.assertIn("候选乙",result["review_note"])
        self.assertIn("不等于",result["review_note"]);self.assertIn("candidate-a",result["review_note"])
        self.assertEqual((await self.invoke("_api_contrib_request",args={"request_id":"offline-request"}))[1],409)

if __name__ == "__main__":unittest.main()
