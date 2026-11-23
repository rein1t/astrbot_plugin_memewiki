"""P4：投稿回流的纯函数、本地投稿库与站上查重。

不联网、不写真实 plugin_data：所有检查都在临时目录里跑。
覆盖：
1. `/梗上传` 的解析与长度校验；
2. 别名/关键词的 read-merge-write 合并（30 个上限）；
3. 凭证状态（正常 / 过期 / 失效 / 缺文件）与掩码；
4. submissions.db 的写入、前缀查询、状态更新与 24h 配额；
5. `_alias_pending` 只挑全局、待上传、未失效的别名；
6. `_public_lookup` 的 hit / miss / error 三态（打桩 `_wiki_request`）。
"""

import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from test_main_regression import Probe


def make_probe(tmp: str) -> Probe:
    p = Probe()
    p._data_dir = Path(tmp)
    p._credentials_path = p._data_dir / "credentials.json"
    p._submissions_path = p._data_dir / "submissions.db"
    p._aliases = {}
    p._aliases_groups = {}
    return p


class ParseUploadTests(unittest.TestCase):
    def test_splits_on_first_equals_only(self):
        p = Probe()
        title, body = p._parse_upload("  康神开播了 = 正文里有 = 等号  ")
        self.assertEqual(title, "康神开播了")
        self.assertEqual(body, "正文里有 = 等号")

    def test_missing_equals_returns_empty_pair(self):
        self.assertEqual(Probe()._parse_upload("只有标题"), ("", ""))

    def test_validate_contribution_boundaries(self):
        p = Probe()
        self.assertIn("格式", p._validate_contribution("", "正文" * 20))
        self.assertIn("标题要", p._validate_contribution("梗", "正" * 30))
        self.assertIn("标题要", p._validate_contribution("长" * 41, "正" * 30))
        self.assertIn("不能换行", p._validate_contribution("标\n题", "正" * 30))
        self.assertIn("正文要", p._validate_contribution("标题", "正" * 29))
        self.assertIn("正文要", p._validate_contribution("标题", "正" * 4001))
        self.assertEqual(p._validate_contribution("标题", "正" * 30), "")
        self.assertEqual(p._validate_contribution("标题", "正" * 4000), "")


class MergeListTests(unittest.TestCase):
    def test_appends_new_values_in_order(self):
        self.assertEqual(
            Probe()._merge_list(["a", "b"], ["b", "c", "a", "d"]),
            ["a", "b", "c", "d"],
        )

    def test_full_existing_list_returns_none(self):
        self.assertIsNone(Probe()._merge_list([str(i) for i in range(30)], ["x"]))

    def test_cap_truncates_and_keeps_twenty_nine_plus_one(self):
        merged = Probe()._merge_list([str(i) for i in range(29)], ["x", "y"])
        self.assertIsNotNone(merged)
        self.assertEqual(len(merged), 30)
        self.assertEqual(merged[-1], "x")

    def test_split_keywords_mixed_separators_and_dedupe(self):
        self.assertEqual(
            Probe()._split_keywords("康神, 康康、陈兴玉;cxy  康神"),
            ["康神", "康康", "陈兴玉", "cxy"],
        )


class LabelTests(unittest.TestCase):
    def test_status_label_known_and_unknown(self):
        p = Probe()
        self.assertEqual(p._status_label("queued"), "排队中")
        self.assertEqual(p._status_label("APPROVED"), "已通过")
        self.assertEqual(p._status_label("needs_review"), "需人工补充")
        self.assertEqual(p._status_label("weird"), "weird")
        self.assertEqual(p._status_label(""), "未知")

    def test_short_id(self):
        p = Probe()
        self.assertEqual(p._short_id("7f3a2c11deadbeef"), "7f3a2c")
        self.assertEqual(p._short_id("abc"), "abc")


class ParseExpiresTests(unittest.TestCase):
    def test_iso_zulu(self):
        value = Probe()._parse_expires("2027-02-06T10:10:23.465895Z")
        self.assertGreater(value, 1_800_000_000)

    def test_iso_offset_and_epoch_and_http_date(self):
        p = Probe()
        self.assertEqual(
            p._parse_expires("2027-02-06T18:10:23+08:00"),
            p._parse_expires("2027-02-06T10:10:23Z"),
        )
        self.assertEqual(p._parse_expires(1800000000), 1800000000.0)
        self.assertGreater(p._parse_expires("Sat, 06 Feb 2027 10:10:23 GMT"), 0)
        self.assertEqual(p._parse_expires("不是时间"), 0.0)
        self.assertEqual(p._parse_expires(""), 0.0)


class CredentialTests(unittest.TestCase):
    def test_missing_file_is_disconnected(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            state = p._credential_state()
            self.assertFalse(state["connected"])
            self.assertEqual(state["token_masked"], "")
            self.assertFalse(state["expired"])

    def test_invalid_json_is_disconnected(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._credentials_path.write_text("{not json", encoding="utf-8")
            self.assertEqual(p._read_credentials(), {})
            self.assertFalse(p._credential_state()["connected"])

    def test_write_read_roundtrip_and_mask_and_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._write_credentials(
                {
                    "token": "wiki_submit_abcdefgh1234",
                    "client_id": 125,
                    "name": "AstrBot 梗百科插件",
                    "expires_at": "2027-02-06T10:10:23+00:00",
                }
            )
            raw = json.loads(p._credentials_path.read_text(encoding="utf-8"))
            self.assertEqual(raw["client_id"], 125)
            state = p._credential_state()
            self.assertTrue(state["connected"])
            self.assertEqual(state["token_masked"], "••••1234")
            self.assertGreater(state["expires_in_days"], 0)
            self.assertFalse(state["expired"])

    def test_expired_and_invalid_flags(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._write_credentials(
                {"token": "t", "expires_at": "2020-01-01T00:00:00+00:00"}
            )
            self.assertTrue(p._credential_state()["expired"])
            p._write_credentials({"token": "t", "token_invalid": True})
            state = p._credential_state()
            self.assertTrue(state["token_invalid"])
            self.assertFalse(state["expired"])


class SubmissionStoreTests(unittest.TestCase):
    def test_add_recent_prefix_update(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            rid = "7f3a2c11-dead-beef-0000-000000000001"
            p._submission_add(
                rid,
                "idem-1",
                "create",
                "康神开播了",
                "s1",
                "queued",
                content_md="## 来源\n直播间\n## 用法\n刷屏",
            )
            rows = p._submission_recent(10)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["request_id"], rid)
            self.assertEqual(rows[0]["status"], "queued")
            self.assertIn("## 来源", rows[0]["content_md"])
            self.assertEqual(p._submission_by_prefix("7f3a")[0]["request_id"], rid)
            self.assertEqual(p._submission_by_prefix("9fff"), [])
            self.assertEqual(p._submission_find_idem("idem-1")["request_id"], rid)
            p._submission_update(rid, "approved", "kang-shen")
            row = p._submission_recent(1)[0]
            self.assertEqual(row["status"], "approved")
            self.assertEqual(row["entry_slug"], "kang-shen")
            self.assertGreater(row["checked_at"], 0)
            p._submission_update(rid, "needs_review", "", "缺可核验来源")
            row = p._submission_recent(1)[0]
            self.assertEqual(row["status"], "needs_review")
            self.assertEqual(row["review_note"], "缺可核验来源")
            p._submission_update(rid, "processing", "")
            self.assertEqual(p._submission_recent(1)[0]["review_note"], "缺可核验来源")

    def test_prefix_is_ambiguous_with_two_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._submission_add("7f3a0001", "i1", "create", "A", "s", "queued")
            p._submission_add("7f3a0002", "i2", "create", "B", "s", "queued")
            self.assertEqual(len(p._submission_by_prefix("7f3a")), 2)

    def test_prune_only_after_sync_confirms_entry(self):
        """上传成功的才删；没进词库的一律留在本地。"""
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._db_path = p._data_dir / "memes.db"
            conn = sqlite3.connect(str(p._db_path))
            conn.execute("CREATE TABLE memes (title TEXT, slug TEXT)")
            conn.execute("INSERT INTO memes VALUES ('康神开播了', 'kang-shen')")
            conn.commit()
            conn.close()
            p._db = lambda: sqlite3.connect(str(p._db_path))
            p._submission_add("r1", "i1", "create", "康神开播了", "s", "queued")
            p._submission_add("r2", "i2", "create", "基米", "s", "needs_review")
            p._submission_add("r3", "i3", "alias", "康神开播了", "s", "approved", "kang-shen")
            p._submission_add("r4", "i4", "alias", "基米", "s", "queued", "jimi")
            self.assertEqual(p._submission_prune_synced(), 2)
            rows = p._submission_recent(10)
            self.assertEqual({row["request_id"] for row in rows}, {"r2", "r4"})

    def test_quota_window_and_uid_filter(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._quota_add("create", "u1")
            p._quota_add("alias", "u2")
            self.assertEqual(p._quota_count(24), 2)
            self.assertEqual(p._quota_count(24, "u1"), 1)
            self.assertEqual(p._quota_count(0, "u2"), 1)
            conn = sqlite3.connect(str(p._submissions_path))
            conn.execute("UPDATE quota SET ts = ?", (time.time() - 25 * 3600,))
            conn.commit()
            conn.close()
            self.assertEqual(p._quota_count(24), 0)
            self.assertEqual(p._quota_count(0), 2)

    def test_contrib_quota_block(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._cfg = lambda key, default=None: {
                "contribute_admin_only": False,
                "contribute_daily_per_user": 3,
            }.get(key, default)
            p._quota_count = lambda hours=24.0, uid="": 100
            self.assertIn("100", p._contrib_quota_block("u1"))
            p._quota_count = lambda hours=24.0, uid="": 2
            self.assertEqual(p._contrib_quota_block("u1"), "")
            p._quota_count = lambda hours=24.0, uid="": 4 if uid else 5
            self.assertIn("上限 3 条", p._contrib_quota_block("u1"))
            p._cfg = lambda key, default=None: {
                "contribute_admin_only": True,
                "contribute_daily_per_user": 3,
            }.get(key, default)
            p._quota_count = lambda hours=24.0, uid="": 3
            self.assertEqual(p._contrib_quota_block("u1"), "")


class AliasPendingTests(unittest.TestCase):
    def test_only_global_local_and_fresh(self):
        p = Probe()
        p._aliases_groups = {"g1": {"mj": {"target": "MJ"}}}
        p._aliases = {
            "mj": {"target": "MJ"},
            "kskbl": {"target": "康神开播了", "upload": {"state": "queued"}},
            "old": {"target": "已下架", "stale": True},
            "v1": "康神开播了",
        }
        pending = p._alias_pending()
        self.assertEqual(pending, {"MJ": ["mj"], "康神开播了": ["v1"]})
        self.assertEqual(p._alias_pending(["MJ"]), {"MJ": ["mj"]})
        self.assertEqual(p._alias_pending(["不存在"]), {})

    def test_stale_target_is_not_uploaded(self):
        p = Probe()
        p._aliases = {"x": {"target": "T", "stale": True}}
        self.assertEqual(p._alias_pending(), {})


class RepositoryTests(unittest.TestCase):
    def test_slug_of_reads_memes_table(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            db_path = p._data_dir / "memes.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute("CREATE TABLE memes (title TEXT, slug TEXT)")
            conn.execute("INSERT INTO memes VALUES ('康神开播了', 'kskbl')")
            conn.commit()
            conn.close()
            p._db = lambda: sqlite3.connect(str(db_path))
            self.assertEqual(p._slug_of("康神开播了"), "kskbl")
            self.assertEqual(p._slug_of("没有"), "")


class PublicLookupTests(unittest.IsolatedAsyncioTestCase):
    async def test_hit_requires_exact_title_or_alias(self):
        p = Probe()

        async def fake(method, path, payload=None, *, params=None, token="", idem="", timeout=10.0, terms=()):
            return 200, {"items": [{"title": "别的"}, {"title": "康神开播了"}]}

        p._wiki_request = fake
        state, item = await p._public_lookup("康神开播了")
        self.assertEqual(state, "hit")
        self.assertEqual(item["title"], "康神开播了")

    async def test_no_exact_is_miss(self):
        p = Probe()

        async def fake(method, path, payload=None, *, params=None, token="", idem="", timeout=10.0, terms=()):
            return 200, {"items": [{"title": "康神开播了（切片）"}]}

        p._wiki_request = fake
        self.assertEqual((await p._public_lookup("康神开播了"))[0], "miss")

    async def test_404_is_miss_and_network_error_is_error(self):
        p = Probe()

        async def missing(method, path, payload=None, *, params=None, token="", idem="", timeout=10.0, terms=()):
            return 404, {}

        p._wiki_request = missing
        self.assertEqual((await p._public_lookup("x"))[0], "miss")

        async def broken(method, path, payload=None, *, params=None, token="", idem="", timeout=10.0, terms=()):
            return 0, {"error": "timeout"}

        p._wiki_request = broken
        self.assertEqual((await p._public_lookup("x"))[0], "error")


class ArchiveIgnoreTests(unittest.TestCase):
    """P5「查不到的词」：miss 可以人工忽略，命中 ok 自动解除。"""

    def _probe(self, tmp: str) -> Probe:
        p = Probe()
        p._archive_path = Path(tmp) / "search_archive.db"
        p._cfg = lambda key, default=None: default
        return p

    def test_ignored_miss_is_hidden_and_ok_clears_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = self._probe(tmp)
            hint = "一段够长的档案内容，里面确实提到了测试词。"
            self.assertTrue(p._archive_put("测试词", hint, "search", "miss"))
            row = p._archive_get("测试词")
            self.assertIsNotNone(row)
            self.assertEqual(row["status"], "miss")
            self.assertEqual(row["ignored_until"], 0.0)

            conn = p._archive_conn()
            conn.execute(
                "UPDATE archive SET ignored_until = ? WHERE term = ?",
                (time.time() + 3600, "测试词"),
            )
            conn.commit()
            conn.close()

            self.assertIsNone(p._archive_get("测试词"))
            # 再次 miss 不能把人工忽略改回去
            p._archive_put("测试词", hint, "search", "miss")
            self.assertIsNone(p._archive_get("测试词"))
            # 真的搜到了（ok）就清掉忽略
            p._archive_put("测试词", hint, "dict", "ok")
            row = p._archive_get("测试词")
            self.assertIsNotNone(row)
            self.assertEqual(row["status"], "ok")
            self.assertEqual(row["ignored_until"], 0.0)

    def test_old_archive_table_gets_ignored_column(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "search_archive.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute(
                "CREATE TABLE archive (term TEXT PRIMARY KEY, hint TEXT NOT NULL DEFAULT '',"
                " source TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'ok',"
                " created_at REAL NOT NULL, updated_at REAL NOT NULL, hits INTEGER NOT NULL DEFAULT 0,"
                " searches INTEGER NOT NULL DEFAULT 0)"
            )
            conn.commit()
            conn.close()
            p = self._probe(tmp)
            conn = p._archive_conn()
            cols = {row[1] for row in conn.execute("PRAGMA table_info(archive)")}
            conn.close()
            self.assertIn("ignored_until", cols)


class ContribCountsTests(unittest.TestCase):
    def test_counts_by_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._submission_add("a1", "i1", "create", "A", "s", "queued")
            p._submission_add("a2", "i2", "create", "B", "s", "queued")
            p._submission_add("a3", "i3", "alias", "C", "s", "approved")
            self.assertEqual(p._contrib_counts(), {"queued": 2, "approved": 1})


class SubmissionSourceTests(unittest.TestCase):
    def test_source_column_roundtrip_and_old_table_migration(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._submission_add("p1", "i1", "create", "面板词", "s", "queued", source="panel")
            rows = p._submission_recent(5)
            self.assertEqual(rows[0]["source"], "panel")

    def test_old_submissions_table_gets_source_column(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "submissions.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute(
                "CREATE TABLE submissions (request_id TEXT PRIMARY KEY,"
                " idem_key TEXT NOT NULL, kind TEXT NOT NULL, title TEXT NOT NULL,"
                " scope TEXT NOT NULL, status TEXT NOT NULL,"
                " entry_slug TEXT NOT NULL DEFAULT '',"
                " created_at REAL NOT NULL, checked_at REAL NOT NULL DEFAULT 0)"
            )
            conn.commit()
            conn.close()
            p = make_probe(tmp)
            conn = p._submissions_conn()
            cols = {row[1] for row in conn.execute("PRAGMA table_info(submissions)")}
            conn.close()
            self.assertIn("source", cols)


class GuessTopDaysTests(unittest.TestCase):
    def test_days_filter_and_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = make_probe(tmp)
            p._community_path = Path(tmp) / "community.db"
            now = time.time()
            conn = p._community()
            conn.execute(
                "INSERT INTO guess_score(scope, uid, name, score, rounds, best, last_ts)"
                " VALUES (?,?,?,?,?,?,?)",
                ("g", "old", "旧", 9, 2, 5, now - 40 * 86400),
            )
            conn.execute(
                "INSERT INTO guess_score(scope, uid, name, score, rounds, best, last_ts)"
                " VALUES (?,?,?,?,?,?,?)",
                ("g", "new", "新", 3, 1, 3, now),
            )
            conn.commit()
            conn.close()
            month = p._guess_top("g", 10, days=30)
            self.assertEqual([row["uid"] for row in month], ["new"])
            every = p._guess_top("g", 10, days=0)
            self.assertEqual([row["uid"] for row in every], ["old", "new"])


if __name__ == "__main__":
    unittest.main()
