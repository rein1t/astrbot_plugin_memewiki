"""卡30：/梗档案 上传 <编号或词名> 的定向离线用例（外调全部打桩）。"""
from __future__ import annotations
import unittest
from test_archive_management import ArchiveManagementTests as Fixtures, Event, collect, route

HINT = ("## 来源\n来自讨论区的谐音玩笑，后来在群聊和视频评论中扩散。\n"
        "## 用法\n遇到离谱操作时用来调侃，适合熟人之间接梗，不应将无关资讯当成梗义。\n"
        "## 参考链接\n[参考 1](<https://evidence.example/ref-1>)\n")


class ArchiveUploadTests(unittest.IsolatedAsyncioTestCase):
    setUp, asyncTearDown = Fixtures.setUp, Fixtures.asyncTearDown
    put, sql = Fixtures.put, Fixtures.sql

    def contribute_setup(self, status=202, response=None):
        p = self.p
        p._submissions_path = p._data_dir/"submissions.db"
        p.config.update(contribute_enable=True, contribute_admin_only=True)
        self.written = []
        p._read_credentials = lambda: {"token": "offline"}
        p._write_credentials = lambda data: self.written.append(dict(data))
        p._credential_state = lambda: {"connected": True, "token_invalid": False,
                                       "expired": False, "expires_in_days": 30}
        p._local_match = lambda *a: None
        self.calls = []
        async def public(*a):
            return "miss", {}
        async def wiki(method, path, payload=None, **kw):
            self.calls.append((method, path, payload, kw))
            return status, ({"request_id": "offline-request-123"} if response is None else response)
        p._public_lookup, p._wiki_request = public, wiki

    def sub_sql(self, query, args=()):
        import contextlib
        with contextlib.closing(self.p._submissions_conn()) as conn, conn:
            return conn.execute(query, args).fetchall()

    async def upload(self, text, **kw):
        return await collect(self.p.archive_cmd(Event(text, **kw)))

    async def test_number_upload_reuses_material_body_and_gates(self):
        self.contribute_setup()
        self.put("首个词", HINT)
        self.put("编号词", HINT)
        version = self.p._archive_material("编号词")["version"]
        self.assertTrue(self.p._archive_commit("编号词", HINT, version, "manual",
                                               tags=["分类一"], keywords=["检索词"]))
        out = await self.upload("/梗档案 上传 2")
        self.assertIn("已提交，等待审核（编号 ", out[0][1])
        method, path, payload, kw = self.calls[0]
        self.assertEqual((method, path), ("POST", "/api/v1/integrations/entry-requests"))
        self.assertEqual(payload["kind"], "create")
        self.assertEqual(payload["changes"]["title"], "编号词")
        self.assertEqual(payload["changes"]["tags_csv"], "分类一")
        self.assertEqual(payload["changes"]["keywords"], ["检索词"])
        # 正文取已保存档案全文：参考链接必须随正文一起提交。
        self.assertIn("## 参考链接", payload["changes"]["content_md"])
        self.assertIn("https://evidence.example/ref-1", payload["changes"]["content_md"])
        self.assertEqual(kw["terms"], ("编号词", "编号词"))
        row = tuple(self.sub_sql("SELECT kind,title,status,source,content_md FROM submissions")[0])
        self.assertEqual((row[0], row[1], row[2], row[3]), ("create", "编号词", "queued", "command"))
        self.assertIn("https://evidence.example/ref-1", row[4])
        self.assertEqual(tuple(self.sub_sql("SELECT kind,uid FROM quota")[0]), ("create", "u1"))

    async def test_term_and_numeric_name_selectors(self):
        self.contribute_setup()
        self.put("测试词", HINT)
        self.put("666", HINT)
        by_term = await self.upload("/梗档案 上传 测试词")
        self.assertIn("已提交，等待审核", by_term[0][1])
        self.assertEqual(self.calls[-1][2]["changes"]["title"], "测试词")
        by_number_name = await self.upload("/梗档案 上传 按名 666")
        self.assertIn("已提交，等待审核", by_number_name[0][1])
        self.assertEqual(self.calls[-1][2]["changes"]["title"], "666")
        self.assertEqual(self.calls[-1][3]["terms"], ("666", "666"))
        self.assertEqual(len(self.calls), 2)

    async def test_missing_argument_usage_before_admin_and_resolve(self):
        self.contribute_setup()
        self.put("测试词", HINT)
        for text in ("/梗档案 上传", "/梗档案 上传 按名", "/梗档案 上传   "):
            out = await self.upload(text, admin=False)
            self.assertEqual(len(out), 1)
            self.assertIn("/梗档案 上传 <编号或完整词条名>", out[0][1])
        self.assertEqual(self.calls, [])

    async def test_unknown_archive_and_recycled_archive_block_upload(self):
        self.contribute_setup()
        missing = await self.upload("/梗档案 上传 9")
        self.assertIn("没有档案编号 9", missing[0][1])
        self.put("挡住的词", HINT)
        self.p._archive_delete(["挡住的词"], by_name=True)
        gone = await self.upload("/梗档案 上传 挡住的词")
        self.assertIn("没有档案", gone[0][1])
        # 回收站里的词即便重新出现在档案表，也按墓碑拦截，不联网、不占配额。
        with self.p._archive_conn() as conn, conn:
            conn.execute("INSERT INTO archive(term,hint,source,status,created_at,updated_at,hits)"
                         " VALUES(?,?,?,?,?,?,0)", ("挡住的词", HINT, "search", "ok", 1.0, 1.0))
        blocked = await self.upload("/梗档案 上传 挡住的词")
        self.assertIn("已回收，不能投稿", blocked[0][1])
        self.assertEqual(self.calls, [])
        self.assertEqual(self.sub_sql("SELECT COUNT(*) FROM quota")[0][0], 0)

    async def test_admin_only_and_contribute_switch_block_before_station(self):
        self.contribute_setup()
        self.put("测试词", HINT)
        refused = await self.upload("/梗档案 上传 测试词", admin=False)
        self.assertIn("只有管理员能用", refused[0][1])
        self.p.config.update(contribute_enable=False)
        off = await self.upload("/梗档案 上传 测试词")
        self.assertIn("投稿回流没开", off[0][1])
        self.assertEqual(self.calls, [])
        self.assertEqual(self.sub_sql("SELECT COUNT(*) FROM submissions")[0][0], 0)

    async def test_manage_open_but_contribute_admin_only_still_refuses(self):
        # 管理开关放开只影响管理类指令；投稿开关仍可只许管理员，非管理员不能借上传投稿。
        self.contribute_setup()
        self.put("测试词", HINT)
        self.p.config.update(manage_admin_only=False, contribute_admin_only=True)
        out = await self.upload("/梗档案 上传 测试词", admin=False)
        self.assertEqual(len(out), 1)
        self.assertIn("只有管理员能用", out[0][1])
        self.assertEqual(self.calls, [])
        self.assertEqual(self.sub_sql("SELECT COUNT(*) FROM submissions")[0][0], 0)
        self.assertEqual(self.sub_sql("SELECT COUNT(*) FROM quota")[0][0], 0)

    async def test_station_failures_report_without_quota(self):
        self.put("测试词", HINT)
        for status, response, expected in (
            (0, {"error": "down"}, "站方暂时不可用"),
            (500, {}, "站方暂时不可用"),
            (409, {"message": "exists"}, "这个标题正在审核或已存在"),
            (429, {}, "站方限流（429）"),
            (401, {}, "投稿凭证失效"),
        ):
            self.contribute_setup(status=status, response=response)
            out = await self.upload("/梗档案 上传 测试词")
            self.assertIn(expected, out[0][1], expected)
            self.assertEqual(len(self.calls), 1)
            self.assertEqual(self.sub_sql("SELECT COUNT(*) FROM submissions")[0][0], 0)
            self.assertEqual(self.sub_sql("SELECT COUNT(*) FROM quota")[0][0], 0)
        self.assertEqual(self.written[0]["token_invalid"], True)
