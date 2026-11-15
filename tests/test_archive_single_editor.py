"""卡30追加：编号/排序、单条纠错预览和版本保存（仅临时库与mock）。"""
from __future__ import annotations
import asyncio
import json
import unittest
from types import SimpleNamespace as NS
import test_archive_management as fixtures
from test_archive_management import Event, SUMMARY, collect, route


class SingleArchiveEditorTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.ArchiveManagementTests.setUp
    asyncTearDown = fixtures.ArchiveManagementTests.asyncTearDown
    put, sql, command = fixtures.ArchiveManagementTests.put, fixtures.ArchiveManagementTests.sql, fixtures.ArchiveManagementTests.command

    async def invoke(self, name, data=None, args=None):
        method = getattr(self.p, name)
        with route(method, data, args):
            return await method()

    def provider(self, output=SUMMARY):
        calls = []
        async def chat(**kw):
            calls.append(kw)
            return NS(completion_text=output)
        self.p._pick_gate_provider = lambda:NS(text_chat=chat)
        return calls

    def body(self, term="测试词", **changes):
        data = {"term":term, "direction":"剔除同名景点，只保留有依据的梗义", "draft":SUMMARY,
                "version":self.p._archive_material(term)["version"]}
        data.update(changes)
        return data

    async def test_numeric_is_detail_page_is_explicit_and_delete_same_number(self):
        for n in range(21): self.put(f"词条{n+1:02}")
        details, pages = [], []
        async def reply(event, data): details.append(data); yield ("text", data["title"])
        async def rich(event, spec, text, kind): pages.append(spec); yield ("text", text)
        self.p._entry_reply, self.p._rich = reply, rich
        self.assertEqual((await self.command("/梗档案 2"))[0][1], "词条02")
        self.assertFalse(pages)
        await self.command("/梗档案 翻页 2")
        self.assertIn("第 2 / 3 页", pages[-1]["subtitle"])
        self.assertEqual(len(details), 1)
        await self.command("/梗档案")
        self.assertIn("第 1 / 3 页", pages[-1]["subtitle"])
        self.assertIn("/梗档案 翻页 2", json.dumps(pages[-1], ensure_ascii=False))
        await self.command("/梗档案 删除 2")
        payload = json.loads(self.sql("SELECT payload FROM archive_recycle")[0][0])
        self.assertEqual(payload["term"], details[0]["title"])
        self.assertEqual(self.p._archive_resolve("2")["term"], "词条03")

    async def test_numeric_name_and_number_page_validation_are_independent(self):
        self.put("666")
        self.assertEqual(self.p._archive_resolve("666", by_name=True)["term"], "666")
        self.assertIn("666", (await self.command("/梗档案 按名 666"))[0][1])
        for value in ("0", "-1", "+1", "1.5", "９", "999999999999999999999"):
            self.assertIn("编号", (await self.command("/梗档案 " + value))[0][1])
            self.assertIn("页码", (await self.command("/梗档案 翻页 " + value))[0][1])
        self.assertIn("没有档案编号 2", (await self.command("/梗档案 2"))[0][1])
        self.assertIn("页数越界", (await self.command("/梗档案 翻页 2"))[0][1])
        calls = self.provider()
        self.assertIn("已按纠错方向", (await self.command("/梗档案 重整 按名 666 | 修正错误"))[0][1])
        self.assertEqual(len(calls), 1)
        await self.command("/梗档案 删除 按名 666")
        self.assertTrue(self.p._recycled("666"))

    async def test_server_order_paginates_full_set_preserves_original_numbers(self):
        for n in range(23): self.put(f"条目{n:02}", SUMMARY + ("命中" if n % 2 else ""))
        self.sql("UPDATE archive SET created_at=42, updated_at=999")
        ascending = self.p._archive_page("", 1, 100, "asc")["items"]
        self.assertEqual(self.p._archive_page("", 1, 10)["order"], "desc")
        descending = sum((self.p._archive_page("", page, 10, "desc")["items"] for page in (1,2,3)), [])
        self.assertEqual([(r["number"],r["term"]) for r in descending],
                         [(r["number"],r["term"]) for r in reversed(ascending)])
        self.assertEqual([r["number"] for r in self.p._archive_page("命中", 1, 10, "desc")["items"]],
                         [22,20,18,16,14,12,10,8,6,4])
        self.sql("UPDATE archive SET updated_at=0 WHERE term='条目22'")
        self.assertEqual(self.p._archive_page("", 1, 10, "desc")["items"][0]["term"], "条目22")
        self.p._archive_delete(["条目01"], by_name=True)
        remaining = self.p._archive_page("", 1, 100, "desc")["items"]
        self.assertEqual([r["number"] for r in remaining], list(range(22,0,-1)))
        self.assertEqual(self.p._archive_resolve("2")["term"], "条目02")

    async def test_real_list_and_detail_api_order_validation(self):
        for term in ("甲词", "乙词", "丙词"): self.put(term)
        # created_at 只到秒：三条连续写入可能跨秒，编号会随时间漂移。
        # 这里钉死时间戳，让编号只由 term 决定（与本文件其它分页用例一致）。
        self.sql("UPDATE archive SET created_at=42, updated_at=999")
        result = await self.invoke("_api_archive", args={"size":"2", "page":"1"})
        self.assertEqual([r["number"] for r in result["items"]], [3,2])
        self.assertEqual(result["order"], "desc")
        for args in ({"order":"DESC"},{"order":"random"},{"page":"0"},{"page":"1.5"},{"page":"9"*40}):
            self.assertEqual((await self.invoke("_api_archive", args=args))[1], 400)
        detail = await self.invoke("_api_archive_detail", args={"term":"乙词"})
        self.assertEqual((detail["number"],detail["hint"]),(2,SUMMARY))
        self.assertEqual(len(detail["version"]),64)
        self.p._archive_delete(["乙词"], by_name=True)
        self.assertEqual((await self.invoke("_api_archive_detail", args={"term":"乙词"}))[1],409)

    async def test_preview_load_actual_material_no_write_then_save_cas(self):
        self.put("测试词")
        self.p._archive_save_material("测试词", "原始材料 https://source.invalid/evidence", "web_search")
        before = self.p._archive_material("测试词")
        calls = self.provider()
        data = self.body(draft=SUMMARY+"草稿修正")
        preview = await self.invoke("_api_archive_summarize", data)
        self.assertEqual(preview["status"],"ok")
        self.assertEqual(self.p._archive_material("测试词"),before)
        for token in ("单条", "测试词", "web_search", "https://source.invalid/evidence", "草稿修正", data["direction"], "禁止联网", "编造来源"):
            self.assertIn(token,calls[0]["prompt"])
        saved = await self.invoke("_api_archive_save", {"term":"测试词", "hint":preview["hint"]+"手工润色", "version":preview["version"]})
        self.assertEqual(saved["status"],"ok")
        after = self.p._archive_material("测试词")
        self.assertNotEqual(after["version"],before["version"])
        self.assertEqual(after["raw"],before["raw"])
        self.assertEqual(after["source"],"web_search")
        self.assertTrue(after["hint"].endswith("手工润色"))
        stale = await self.invoke("_api_archive_save", {"term":"测试词","hint":"迟到旧稿","version":before["version"]})
        self.assertEqual(stale[1],409)
        self.assertEqual(self.p._archive_material("测试词"),after)
        self.assertEqual(len(calls),1)

    async def test_single_request_rejects_batch_empty_direction_and_stale_version(self):
        self.put("测试词"); calls = self.provider()
        for changes in ({"terms":["测试词"]},{"direction":" "},{"direction":"字"*2001},{"version":""},{"draft":[]},{"draft":"字"*4001}):
            self.assertEqual((await self.invoke("_api_archive_summarize", self.body(**changes)))[1],400)
        self.assertEqual((await self.invoke("_api_archive_summarize", self.body(version="0"*64)))[1],409)
        self.assertEqual((await self.invoke("_api_archive_save", {"term":"测试词","hint":"正文"}))[1],400)
        self.assertEqual(calls,[])

    async def test_command_number_and_panel_share_prompt_with_management_permission(self):
        self.put("甲词"); self.put("乙词"); calls = self.provider()
        data = self.body("乙词", direction="仅修正起源")
        await self.invoke("_api_archive_summarize", data)
        self.assertIn("管理", (await self.command("/梗档案 重整 2 | 仅修正起源", admin=False))[0][1])
        self.assertEqual(len(calls),1)
        echoed = []
        async def reply(event, data): echoed.append(data); yield ("text", data["usage"])
        self.p._entry_reply = reply
        result = await self.command("/梗档案 重整 2 | 仅修正起源")
        self.assertEqual(len(result),2)
        self.assertEqual(echoed[0]["title"],"乙词")
        self.assertIn("遇到离谱操作",echoed[0]["usage"])
        self.assertEqual(calls[0]["prompt"],calls[1]["prompt"])
        self.assertEqual(calls[0]["system_prompt"],calls[1]["system_prompt"])
        self.assertEqual(self.sql("SELECT source FROM archive WHERE term='乙词'")[0][0],"llm")
        self.assertEqual(self.sql("SELECT source FROM archive WHERE term='甲词'")[0][0],"search")

    async def test_preview_rejects_invalid_model_output_without_touching_original(self):
        self.put("测试词"); before=self.p._archive_material("测试词")
        for output in ("", "来源：无\n用法：这是没有标题的无效输出", "## 来源\n无\n## 用法", "## 来源\n\n## 用法\n这是用法"*3,
                       "## 来源\n无\n## 用法\n"+"字"*1200, chr(96)*3+"markdown\n"+SUMMARY+"\n"+chr(96)*3):
            self.provider(output)
            self.assertEqual((await self.invoke("_api_archive_summarize",self.body()))[1],409,repr(output[:60]))
            self.assertEqual(self.p._archive_material("测试词"),before)
        self.provider("## 来源\n无\n## 用法\n现有材料只能确认这是同名事物，无法确认它具有梗义，请勿当作已证实的梗传播。")
        self.assertEqual((await self.invoke("_api_archive_summarize",self.body()))["status"],"ok")

    async def test_manual_update_during_generation_invalidates_preview(self):
        self.put("测试词"); data=self.body(); started,release=asyncio.Event(),asyncio.Event()
        async def chat(**kw): started.set(); await release.wait(); return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider=lambda:NS(text_chat=chat)
        pending=asyncio.create_task(self.invoke("_api_archive_summarize",data))
        await started.wait()
        saved=await self.invoke("_api_archive_save",{"term":"测试词","hint":"人工新正文","version":data["version"]})
        self.assertEqual(saved["status"],"ok")
        release.set()
        self.assertEqual((await pending)[1],409)
        self.assertEqual(self.p._archive_material("测试词")["hint"],"人工新正文")

    async def test_delete_before_generation_and_save_never_calls_or_revives(self):
        self.put("测试词"); data=self.body(); calls=self.provider()
        self.p._archive_delete(["测试词"],by_name=True)
        self.assertEqual((await self.invoke("_api_archive_summarize",data))[1],409)
        self.assertEqual((await self.invoke("_api_archive_save",{"term":"测试词","hint":"旧预览","version":data["version"]}))[1],409)
        self.assertFalse(self.sql("SELECT * FROM archive"))
        self.assertEqual(calls,[])

    async def test_delete_inflight_generation_discards_even_cancel_ignoring_provider(self):
        self.put("测试词"); data=self.body(); started,release=asyncio.Event(),asyncio.Event()
        async def chat(**kw):
            started.set()
            try: await release.wait()
            except asyncio.CancelledError: await release.wait()
            return NS(completion_text=SUMMARY)
        self.p._pick_gate_provider=lambda:NS(text_chat=chat)
        pending=asyncio.create_task(self.invoke("_api_archive_summarize",data))
        await started.wait(); self.p._archive_delete(["测试词"],by_name=True); release.set()
        self.assertEqual((await pending)[1],409)
        self.assertFalse(self.sql("SELECT * FROM archive"))
        self.assertTrue(self.sql("SELECT payload FROM archive_recycle"))

    async def test_archive_submission_explicit_and_cannot_bypass_recycle_with_renamed_title(self):
        self.put("测试词"); data=self.body(); calls=[]
        self.p._validate_contribution=lambda *a:None
        self.p._require_contrib=lambda *a:None
        self.p._contrib_quota_block=lambda *a:None
        self.p._local_match=lambda *a:None
        self.p._read_credentials=lambda:{"token":"offline"}
        async def public(title): calls.append(("lookup",title)); return ("miss",{})
        async def wiki(*args,**kw): calls.append(("post",kw)); return 202,{"request_id":"offline-request"}
        self.p._public_lookup,self.p._wiki_request=public,wiki
        self.p._submission_add=lambda *a,**kw:None
        self.p._quota_add=lambda *a:None
        self.p._short_id=lambda value:value
        payload={"scope":"", "archive_term":"测试词", "version":data["version"], "title":"不同投稿标题", "content_md":SUMMARY}
        with route(self.p._api_contrib_create,payload): result=await self.p._api_contrib_create()
        self.assertEqual(result["status"],"ok")
        self.assertEqual(calls[1][1]["terms"],("测试词","不同投稿标题"))
        self.assertEqual(self.p._archive_material("测试词")["version"],data["version"])
        self.p._archive_delete(["测试词"],by_name=True)
        with route(self.p._api_contrib_create,payload): result=await self.p._api_contrib_create()
        self.assertEqual(result[1],409)
        self.assertEqual(len(calls),2)


if __name__ == "__main__": unittest.main()
