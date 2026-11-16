"""同步预算：外层 3600 秒只是兜底，脚本内部必须有真正的协作截止。

覆盖点（全部离线，只 mock 网络/子进程/时钟）：
- Deadline 与退避共享同一个 monotonic 起点，退避不会超过剩余预算；
- 429 / 5xx 的等待被剩余预算夹住，预算不够就直接放弃；
- 列表与详情在预算到点时停下，未抓的留到下一轮（含 pending_details.json）；
- 打包时间只用剩余预算，绝不反向放大；剩余不足时跳过重建并保留旧库；
- --budget 被夹在允许区间内。
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

from test_main_regression import load_sync_module

SUMMARY_MARKER = "SYNC_SUMMARY "


def http_error(code, retry_after=None):
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return urllib.error.HTTPError("https://cnmeme.wiki/api/v1/public/memes", code, "boom", headers, None)


def summaries(text):
    out = []
    for line in (text or "").splitlines():
        line = line.strip()
        if line.startswith(SUMMARY_MARKER):
            out.append(json.loads(line[len(SUMMARY_MARKER):]))
    return out


class DeadlineTests(unittest.TestCase):
    """预算算术本身：起点、夹取、过期判定。"""

    def setUp(self):
        self.sync = load_sync_module()

    def test_inner_budget_shares_outer_origin(self):
        outer = self.sync.Deadline(3600.0)
        crawl = self.sync.Deadline(3000.0, origin=outer.started)
        self.assertEqual(crawl.started, outer.started)
        self.assertAlmostEqual(crawl.at - outer.started, 3000.0, places=6)
        self.assertAlmostEqual(outer.at - crawl.at, 600.0, places=6)

    def test_remaining_never_negative_and_expired_uses_min_useful(self):
        deadline = self.sync.Deadline(0.0)
        self.assertEqual(deadline.remaining(), 0.0)
        self.assertTrue(deadline.expired())
        fresh = self.sync.Deadline(60.0)
        self.assertFalse(fresh.expired())
        fresh.at = time.monotonic() + self.sync.MIN_USEFUL / 2
        self.assertTrue(fresh.expired(), "剩余不足 MIN_USEFUL 就要算过期，不能等归零")

    def test_backoff_is_clamped_into_remaining_budget(self):
        deadline = self.sync.Deadline(30.0)
        wait = self.sync._backoff(120.0, deadline)
        self.assertLessEqual(wait, 30.0)
        self.assertGreater(wait, 20.0)
        deadline.at = time.monotonic() - 1
        self.assertEqual(self.sync._backoff(120.0, deadline), 0.0)
        self.assertEqual(self.sync._backoff(7.0, None), 7.0)

    def test_request_timeout_follows_remaining_budget_not_just_socket_limit(self):
        deadline = self.sync.Deadline(5.0)
        self.assertLessEqual(self.sync._timeout_for(deadline), 5.0)
        self.assertGreaterEqual(self.sync._timeout_for(deadline), self.sync.REQUEST_TIMEOUT_MIN)
        deadline.at = time.monotonic() - 1
        self.assertEqual(self.sync._timeout_for(deadline), 0.0)
        self.assertEqual(self.sync._timeout_for(None), self.sync.REQUEST_TIMEOUT)


class RetryBudgetTests(unittest.TestCase):
    """重试/退避必须受剩余预算约束，不能把整小时耗在等 429 上。"""

    def setUp(self):
        self.sync = load_sync_module()
        self.sleeps = []

    def fake_sleep(self, seconds):
        self.sleeps.append(seconds)

    def test_429_wait_is_clamped_to_remaining_budget(self):
        deadline = self.sync.Deadline(30.0)
        with mock.patch.object(self.sync, "api_get", side_effect=http_error(429, "3600")), \
             mock.patch.object(self.sync.time, "sleep", self.fake_sleep):
            self.assertIsNone(self.sync.api_get_retry("https://x", "详情", deadline=deadline))
        self.assertEqual(len(self.sleeps), self.sync.MAX_RETRY, "预算内应把重试走完再放弃")
        for wait in self.sleeps:
            self.assertLessEqual(wait, 30.0 - self.sync.MIN_USEFUL + 0.001,
                                 "Retry-After 再大也不能超过剩余预算")

    def test_429_wait_without_budget_gives_up_immediately(self):
        deadline = self.sync.Deadline(30.0)
        deadline.at = time.monotonic() + self.sync.MIN_USEFUL / 2
        with mock.patch.object(self.sync, "api_get", side_effect=http_error(429, "60")) as get, \
             mock.patch.object(self.sync.time, "sleep", self.fake_sleep):
            self.assertIsNone(self.sync.api_get_retry("https://x", "详情", deadline=deadline))
        self.assertEqual(self.sleeps, [])
        get.assert_not_called()

    def test_5xx_backoff_is_clamped_and_still_retried(self):
        deadline = self.sync.Deadline(30.0)
        with mock.patch.object(self.sync, "api_get", side_effect=http_error(503)), \
             mock.patch.object(self.sync.time, "sleep", self.fake_sleep):
            self.assertIsNone(self.sync.api_get_retry("https://x", "详情", deadline=deadline))
        self.assertEqual(len(self.sleeps), self.sync.MAX_RETRY, "每次 5xx 都退避后再试，预算内走满重试次数")
        for wait in self.sleeps:
            self.assertLessEqual(wait, 30.0)

    def test_success_keeps_single_request_without_retry(self):
        deadline = self.sync.Deadline(300.0)
        with mock.patch.object(self.sync, "api_get", return_value={"item": {"title": "梗"}}) as get:
            self.assertEqual(self.sync.api_get_retry("https://x", "详情", deadline=deadline),
                             {"item": {"title": "梗"}})
        self.assertEqual(get.call_count, 1)

    def test_recycled_permit_denial_returns_none_without_request(self):
        deadline = self.sync.Deadline(300.0)
        calls = []

        @contextlib.contextmanager
        def denied():
            calls.append("permit")
            yield False

        with mock.patch.object(self.sync, "api_get", side_effect=AssertionError("must not request")):
            self.assertIsNone(self.sync.api_get_retry("https://x", "详情", permit=denied, deadline=deadline))
        self.assertEqual(calls, ["permit"])


class FetchBudgetTests(unittest.TestCase):
    """列表/详情在预算到点时停下，未抓的留给下一轮。"""

    def setUp(self):
        self.sync = load_sync_module()
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-budget-")
        self.addCleanup(self.tmp.cleanup)
        self.data = Path(self.tmp.name)

    def test_list_stops_on_budget_and_discards_partial_first_page(self):
        deadline = self.sync.Deadline(30.0)
        deadline.at = time.monotonic() - 1
        with mock.patch.object(self.sync, "api_get_retry", side_effect=AssertionError("must not request")):
            items, stats = self.sync.fetch_list(0, [], False, 0, deadline)
        self.assertEqual((items, stats), ([], {}),
                         "一条都没翻到时必须返回空，让调用方保留旧列表")

    def test_list_keeps_fetched_pages_and_marks_incomplete(self):
        deadline = self.sync.Deadline(30.0)
        pages = [
            {"items": [{"slug": f"s{i}", "title": f"词{i}", "updated_at": "1"} for i in range(30)],
             "has_more": True},
        ]

        def fake_get(url, what, **kw):
            if not pages:
                deadline.at = time.monotonic() - 1
                return None
            return pages.pop(0)

        with mock.patch.object(self.sync, "api_get_retry", fake_get), \
             mock.patch.object(self.sync.time, "sleep", lambda s: None):
            items, stats = self.sync.fetch_list(0.35, [], False, 0, deadline)
        self.assertEqual(len(items), 30)
        self.assertTrue(stats["budget"])
        self.assertFalse(stats["complete"], "被预算截断的列表不能标成完整")

    def test_details_stop_on_budget_and_leave_rest_for_next_round(self):
        titles = {"甲": "jia", "乙": "yi", "丙": "bing"}
        deadline = self.sync.Deadline(30.0)
        seen = []

        def fake_get(url, what, **kw):
            seen.append(url)
            if len(seen) == 1:
                deadline.at = time.monotonic() - 1
                return {"item": {"title": "甲", "content_html": "<p>正文</p>"}}
            return None

        with mock.patch.object(self.sync, "api_get_retry", fake_get), \
             mock.patch.object(self.sync.time, "sleep", lambda s: None), \
             contextlib.redirect_stdout(io.StringIO()) as out:
            total, resolved = self.sync.fetch_details(self.data, titles, 0.35, 0, set(), deadline, deadline)
        self.assertEqual(total, 3)
        self.assertEqual(resolved, {"jia"}, "只有真写完的那条才算已了结")
        self.assertTrue((self.data / "details" / "jia.json").exists())
        self.assertEqual(len(seen), 1, "预算用完后不许再发请求")
        self.assertEqual(len(list((self.data / "details").iterdir())), 1)
        self.assertIn("留到下次", out.getvalue())

    def test_detail_limit_is_a_hard_batch_cap(self):
        titles = {f"词{i}": f"slug{i}" for i in range(5)}
        calls = []

        def fake_get(url, what, **kw):
            calls.append(url)
            return {"item": {"title": "词", "content_html": "<p>正文</p>"}}

        with mock.patch.object(self.sync, "api_get_retry", fake_get), \
             mock.patch.object(self.sync.time, "sleep", lambda s: None), \
             contextlib.redirect_stdout(io.StringIO()):
            total, resolved = self.sync.fetch_details(self.data, titles, 0, 2, set(), None, None)
        self.assertEqual(total, 5)
        self.assertEqual(len(calls), 2, "--limit 是单轮硬上限")
        self.assertEqual(len(resolved), 2)

    def test_overlong_slug_is_settled_not_retried(self):
        titles = {"超长": "长" * 30, "正常": "ok"}
        with mock.patch.object(self.sync, "api_get_retry", return_value={"item": {"title": "正常"}}), \
             contextlib.redirect_stdout(io.StringIO()):
            total, resolved = self.sync.fetch_details(self.data, titles, 0, 0, set(), None, None)
        self.assertEqual(total, 1)
        self.assertIn("长" * 30, resolved, "文件名超限的词条永远抓不了，不能一直占着重试队列")


class MainBudgetTests(unittest.TestCase):
    """打包预留与旧库保护：预算不够就跳过重建，旧库必须原样可用。"""

    def setUp(self):
        self.sync = load_sync_module()
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-main-budget-")
        self.addCleanup(self.tmp.cleanup)
        self.data = Path(self.tmp.name) / "data"
        (self.data / "details").mkdir(parents=True)
        self.db = self.data / "memes.db"
        self.db.write_bytes(b"OLD-DB-BYTES")
        self.items = [
            {"slug": "a", "title": "甲", "updated_at": "2", "summary": "列表摘要"},
        ]

    def write_items(self, items=None):
        """上一轮的列表快照要落在 data 目录里，main() 才认得「这一条变了」。"""
        path = self.data / "items.json"
        payload = {"items": self.items if items is None else items}
        path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

    def run_main(self, argv, real_details=False, stats=None):
        """real_details=False 时把详情抓取整个短路，只测打包/预算那一段。"""
        out = io.StringIO()
        list_stats = {"pages": 1} if stats is None else stats
        with contextlib.ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(self.sync, "fetch_list", return_value=(self.items, list_stats)))
            if not real_details:
                stack.enter_context(
                    mock.patch.object(self.sync, "fetch_details", return_value=(0, set())))
            stack.enter_context(mock.patch.object(self.sync.sys, "argv", argv))
            stack.enter_context(contextlib.redirect_stdout(out))
            rc = self.sync.main()
        return rc, out.getvalue()

    def test_short_remaining_time_skips_rebuild_and_keeps_old_db(self):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        with mock.patch.object(self.sync, "OUTER_TIMEOUT", 40.0):
            with mock.patch.object(self.sync.subprocess, "run",
                                   side_effect=AssertionError("剩余时间不足时不能启动打包")):
                rc, out = self.run_main(argv)
        self.assertEqual(rc, 5)
        self.assertEqual([s["pack"] for s in summaries(out)], ["skipped"])
        self.assertEqual(self.db.read_bytes(), b"OLD-DB-BYTES", "跳过重建时旧库必须原样保留")

    def test_pack_timeout_keeps_old_db_and_reports_timeout(self):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        expired = subprocess.TimeoutExpired(cmd="pack_data.py", timeout=540)
        with mock.patch.object(self.sync.subprocess, "run", side_effect=expired):
            rc, out = self.run_main(argv)
        self.assertEqual(rc, 3)
        self.assertEqual([s["pack"] for s in summaries(out)], ["timeout"])
        self.assertEqual(self.db.read_bytes(), b"OLD-DB-BYTES")

    def test_pack_failure_keeps_old_db_and_forwards_return_code(self):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        with mock.patch.object(self.sync.subprocess, "run",
                               return_value=mock.Mock(returncode=2, stdout="", stderr="")):
            rc, out = self.run_main(argv)
        self.assertEqual(rc, 2)
        self.assertEqual([s["pack"] for s in summaries(out)], ["failed"])
        self.assertEqual(self.db.read_bytes(), b"OLD-DB-BYTES")

    def test_pack_timeout_never_exceeds_configured_maximum(self):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        seen = []

        def fake_run(cmd, **kw):
            seen.append(kw.get("timeout"))
            return mock.Mock(returncode=0, stdout="", stderr="")

        with mock.patch.object(self.sync.subprocess, "run", fake_run):
            rc, _ = self.run_main(argv)
        self.assertEqual(rc, 0)
        self.assertEqual(len(seen), 1)
        self.assertLessEqual(seen[0], self.sync.PACK_TIMEOUT_MAX + 0.001,
                             "打包超时不能被剩余预算放大到上限之外")

    def test_pack_timeout_shrinks_with_remaining_budget(self):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        seen = []

        def fake_run(cmd, **kw):
            seen.append(kw.get("timeout"))
            return mock.Mock(returncode=0, stdout="", stderr="")

        with mock.patch.object(self.sync, "OUTER_TIMEOUT", 200.0), \
             mock.patch.object(self.sync.subprocess, "run", fake_run):
            rc, _ = self.run_main(argv)
        self.assertEqual(rc, 0)
        self.assertLessEqual(seen[0], 180.0 + 0.001)
        self.assertGreater(seen[0], 150.0)

    def test_budget_flag_is_clamped_into_allowed_range(self):
        for requested, expected in (("1", 60), ("99999", 3000)):
            argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0", "--budget", requested]
            with mock.patch.object(self.sync.subprocess, "run",
                                   return_value=mock.Mock(returncode=0, stdout="", stderr="")):
                rc, out = self.run_main(argv)
            self.assertEqual(rc, 0)
            payload = summaries(out)[-1]
            self.assertEqual(payload["budget"], expected, f"--budget {requested} 必须夹进 60–3000")

    def test_new_items_without_detail_are_fetched_next_round(self):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        calls = []

        def failing_get(url, what, **kw):
            calls.append(url)
            return None

        with mock.patch.object(self.sync, "api_get_retry", failing_get), \
             mock.patch.object(self.sync.subprocess, "run",
                               return_value=mock.Mock(returncode=0, stdout="", stderr="")), \
             contextlib.redirect_stdout(io.StringIO()):
            first = self.run_main(argv, real_details=True)[0]
        self.assertEqual(first, 0)
        self.assertEqual(len(calls), 1, "全新词条没有详情缓存，本轮就该去抓一次")
        self.assertFalse((self.data / "details" / "a.json").exists())

        def working_get(url, what, **kw):
            return {"item": {"title": "甲", "content_html": "<p>正文</p>", "summary": "正文摘要"}}

        with mock.patch.object(self.sync, "api_get_retry", working_get), \
             mock.patch.object(self.sync.subprocess, "run",
                               return_value=mock.Mock(returncode=0, stdout="", stderr="")):
            second, out = self.run_main(argv, real_details=True)
        self.assertEqual(second, 0)
        self.assertTrue((self.data / "details" / "a.json").exists(),
                        "上一轮没抓到的详情必须在下一轮自动补上")
        self.assertEqual(summaries(out)[-1]["detail_pending"], 0)

    def test_changed_item_that_failed_detail_stays_in_pending_queue(self):
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        # 先造一个「上一轮」的列表，让本轮这条算 updated_at 变更（走 refresh 队列）。
        self.write_items([{"slug": "a", "title": "甲", "updated_at": "1", "summary": "旧摘要"}])
        with mock.patch.object(self.sync, "api_get_retry",
                               side_effect=lambda url, what, **kw: None), \
             mock.patch.object(self.sync.subprocess, "run",
                               return_value=mock.Mock(returncode=0, stdout="", stderr="")), \
             contextlib.redirect_stdout(io.StringIO()):
            rc = self.run_main(argv, real_details=True)[0]
        self.assertEqual(rc, 0)
        pending = json.loads((self.data / "pending_details.json").read_text(encoding="utf-8"))
        self.assertEqual(pending.get("slugs"), ["a"],
                         "改动过但详情没抓到的词条必须留在待重试队列，下一轮接着抓")
        self.assertFalse((self.data / "details" / "a.json").exists())

    # --- B5：待抓/成功/跳过/未解决四类集合必须能对上，续抓才准 ---

    @staticmethod
    def _detail_get(url, what, **kw):
        return {"item": {"title": what, "content_html": "<p>正文</p>", "summary": "正文摘要"}}

    def _items(self, count, start=0):
        return [{"slug": f"s{i}", "title": f"词{i}", "updated_at": "2", "summary": "列表摘要"}
                for i in range(start, start + count)]

    def _pack_ok(self, cmd, **kw):
        return mock.Mock(returncode=0, stdout="", stderr="")

    def _run(self, argv, get=None, stats=None):
        with mock.patch.object(self.sync, "api_get_retry", get or self._detail_get), \
             mock.patch.object(self.sync.subprocess, "run", self._pack_ok):
            return self.run_main(argv, real_details=True,
                                 stats={"pages": 1, "complete": True} if stats is None else stats)

    def test_cold_start_limit_leaves_exact_remainder_for_next_round(self):
        self.items = self._items(1005)
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0", "--limit", "1000"]
        rc, out = self._run(argv)
        self.assertEqual(rc, 0)
        payload = summaries(out)[-1]
        self.assertEqual(payload["detail_total"], 1005, "冷启动缺缓存的 1005 条都算真实待抓")
        self.assertEqual(payload["detail_ok"], 1000)
        self.assertEqual(payload["detail_pending"], 5, "limit 1000 只该抓 1000，剩 5 条如实挂账")
        self.assertFalse(payload["complete"])
        slugs = json.loads((self.data / "pending_details.json").read_text(encoding="utf-8"))["slugs"]
        self.assertEqual(len(slugs), 5, "没抓到的必须落进续抓队列")

        rc, out = self._run(argv)
        self.assertEqual(rc, 0)
        payload = summaries(out)[-1]
        self.assertEqual(payload["detail_total"], 5, "第二轮只该剩 5 条真实待抓")
        self.assertEqual(payload["detail_pending"], 0)
        self.assertTrue(payload["complete"])
        self.assertFalse((self.data / "pending_details.json").exists(),
                         "抓全之后续抓队列文件要清掉")

    def test_limit_one_new_items_go_two_one_zero(self):
        self.items = self._items(3)
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0", "--limit", "1"]
        seen = []
        for round_no in range(3):
            rc, out = self._run(argv)
            self.assertEqual(rc, 0)
            payload = summaries(out)[-1]
            self.assertEqual(payload["detail_total"], 3 - round_no)
            seen.append(payload["detail_pending"])
        self.assertEqual(seen, [2, 1, 0], "--limit 1 每轮抓 1 条，剩余如实递减")

    def test_all_detail_failures_stay_pending_and_not_complete(self):
        self.items = self._items(3)
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        rc, out = self._run(argv, get=lambda *a, **kw: None)
        self.assertEqual(rc, 0)
        payload = summaries(out)[-1]
        self.assertEqual(payload["detail_failed"], 3)
        self.assertEqual(payload["detail_pending"], 3, "全部失败时一条都不算了结")
        self.assertEqual(payload["detail_total"], 3)
        self.assertFalse(payload["complete"])
        self.assertEqual(len(json.loads((self.data / "pending_details.json")
                                       .read_text(encoding="utf-8"))["slugs"]), 3)

    def test_budget_break_leaves_rest_pending(self):
        self.items = self._items(3)
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        real = self.sync.Deadline
        created = []

        def record(*a, **kw):
            deadline = real(*a, **kw)
            created.append(deadline)
            return deadline

        def fake_get(url, what, **kw):
            created[-1].at = time.monotonic() - 1
            return self._detail_get(url, what)

        with mock.patch.object(self.sync, "Deadline", record):
            rc, out = self._run(argv, get=fake_get)
        self.assertEqual(rc, 0)
        payload = summaries(out)[-1]
        self.assertEqual(payload["detail_ok"], 1)
        self.assertEqual(payload["detail_pending"], 2, "预算断掉没轮到的要留到下一轮")
        self.assertFalse(payload["complete"])
        self.assertIn("留到下次", out)

    def test_nothing_pending_is_complete_and_leaves_no_queue_file(self):
        self.items = self._items(3)
        for i in range(3):
            (self.data / "details" / f"s{i}.json").write_text(
                json.dumps({"item": {"title": f"词{i}"}}, ensure_ascii=False), encoding="utf-8")
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        rc, out = self._run(argv, get=lambda *a, **kw: self.fail("缓存齐全时不该再发请求"))
        self.assertEqual(rc, 0)
        payload = summaries(out)[-1]
        self.assertEqual(payload["detail_total"], 0)
        self.assertEqual(payload["detail_pending"], 0)
        self.assertTrue(payload["complete"])
        self.assertFalse((self.data / "pending_details.json").exists())

    def test_skipped_details_do_not_cancel_real_pending(self):
        self.items = [
            {"slug": "ok1", "title": "正常一", "updated_at": "2", "summary": "列表摘要"},
            {"slug": "长" * 30, "title": "超长", "updated_at": "2", "summary": "列表摘要"},
            {"slug": "gone", "title": "已删", "updated_at": "2", "summary": "列表摘要"},
        ]
        with sqlite3.connect(self.data / "search_archive.db") as conn:
            conn.execute("CREATE TABLE archive_recycle_keys (key TEXT PRIMARY KEY)")
            conn.execute("INSERT INTO archive_recycle_keys (key) VALUES (?)", ("已删",))
        argv = ["sync_memes.py", "--data-dir", str(self.data), "--sleep", "0"]
        rc, out = self._run(argv)
        self.assertEqual(rc, 0)
        payload = summaries(out)[-1]
        self.assertEqual(payload["detail_total"], 1, "回收/超长不是真实待抓，不许顶账")
        self.assertEqual(payload["detail_skipped"], 2)
        self.assertEqual(payload["detail_ok"], 1)
        self.assertEqual(payload["detail_pending"], 0, "跳过的不算欠账")
        self.assertTrue(payload["complete"])


if __name__ == "__main__":
    unittest.main()
