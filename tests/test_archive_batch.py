"""一键 LLM 整理（面板后台）：勾选=只整理所选；不勾选=从最久没整理的那条开始。

关键约束都在这里盯住：
- 复用单条 _archive_rewrite，所以 CAS、回收站墓碑、人工稿优先全部自动继承；
- 逐条失败不影响其他条，旧的正文一定保留；
- 有单轮上限与时间预算，做不完下次点击接着往下走（updated_at 升序排队）；
- 同一时刻只允许一轮，重复点击返回 409 而不是排队。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from test_main_regression import Probe
from test_ranking import _new_probe

SUMMARY = (
    "## 来源\n来自讨论区的谐音玩笑，后来在群聊和视频评论中扩散。\n"
    "## 用法\n遇到离谱操作时用来调侃，适合熟人之间接梗，不应将无关资讯当成梗义。"
)
BAD = "太短了"


class Request:
    def __init__(self, data=None):
        self.data = data

    async def get_json(self, **_kwargs):
        return self.data


def route(method, data=None):
    return mock.patch.dict(method.__globals__, {
        "request": Request(data),
        "jsonify": lambda value: value,
    })


def probe_globals():
    return Probe._archive_batch_run.__globals__


class FakeClock:
    """只替换 monotonic，其余照旧转给真 time 模块。

    直接 mock time.monotonic 会连带把 asyncio 自己的循环时钟打歪，日志里会冒出
    「took 300 seconds」这种噪音，所以这里只换 Probe 命名空间看到的那一份。
    """

    def __init__(self, ticks):
        self.ticks = list(ticks)
        self.seen = 0

    def __getattr__(self, name):
        return getattr(time, name)

    def monotonic(self):
        self.seen += 1
        if self.ticks:
            return self.ticks.pop(0)
        return 1e9


class ArchiveBatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-batch-")
        self.root = Path(self.tmp.name)
        self.p = _new_probe(self.root)
        self.p._archive_path = self.root / "archive.db"
        self.p._summary_tasks = {}
        self.p._pending_confirm = {}
        self.p._archive_batch_lock = asyncio.Lock()
        self.p._archive_batch_task = None
        self.p.config = {"archive_enable": True, "manage_admin_only": True}
        self.calls = []

    async def asyncTearDown(self):
        task = getattr(self.p, "_archive_batch_task", None)
        if task is not None:
            task.cancel()
        self.tmp.cleanup()

    # --- helpers -------------------------------------------------------
    def put(self, term, hint=SUMMARY, updated_at=None):
        self.assertTrue(self.p._archive_put(term, hint, "search"))
        if updated_at is not None:
            with contextlib.closing(self.p._archive_conn()) as conn, conn:
                conn.execute("UPDATE archive SET updated_at=? WHERE term=?", (updated_at, term))

    def hint_of(self, term):
        with contextlib.closing(self.p._archive_conn()) as conn:
            row = conn.execute("SELECT hint FROM archive WHERE term=?", (term,)).fetchone()
        return row[0] if row else None

    def fake_summary(self, text, tags=None, keywords=None):
        """按 _summarize_search 的契约返回一个带 tags 的 SummaryDraft。"""

        async def _fake(query, ref, instructions="", correction=None):
            self.calls.append((query, instructions))
            if isinstance(text, Exception):
                raise text
            return _draft(text, tags or [], keywords or [])

        return _fake

    async def post(self, data):
        with route(self.p._api_archive_summarize_batch, data):
            return await self.p._api_archive_summarize_batch()

    # --- 用例 ----------------------------------------------------------
    async def test_empty_selection_runs_every_pending_entry(self):
        for term in ("甲", "乙", "丙"):
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)
        self.p._archive_rewrite = self.p._archive_rewrite  # 用真实实现，走 CAS/回收站

        payload = await self.post({})

        self.assertEqual(payload["status"], "ok")
        self.assertEqual(payload["mode"], "full")
        self.assertEqual(sorted(payload["done"]), ["丙", "乙", "甲"])
        self.assertEqual(payload["remaining"], 0)
        self.assertEqual(payload["queue_total"], 3)
        self.assertIn("本轮整理成功 3 条", payload["message"])
        self.assertIn("未自动上传", payload["message"], "整理只改本地正文，不能暗示已投稿")

    async def test_selected_terms_run_only_those(self):
        for term in ("甲", "乙", "丙"):
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)

        payload = await self.post({"terms": ["乙"]})

        self.assertEqual(payload["mode"], "selected")
        self.assertEqual(payload["done"], ["乙"])
        self.assertEqual([c[0] for c in self.calls], ["乙"])
        self.assertEqual(payload["remaining"], 0)

    async def test_unknown_selector_is_skipped_without_touching_others(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)

        payload = await self.post({"terms": ["不存在的词", "甲"]})

        self.assertEqual(payload["done"], ["甲"])
        self.assertEqual(len(payload["skipped"]), 1)
        self.assertIn("不存在的词", payload["skipped"][0]["term"])
        self.assertIn("跳过", payload["message"])

    async def test_duplicate_selectors_are_collapsed(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)

        payload = await self.post({"terms": ["甲", " 甲 ", "甲"]})

        self.assertEqual(payload["done"], ["甲"])
        self.assertEqual(len(self.calls), 1, "同一个词不能在一次请求里被整理两遍")

    async def test_bad_payload_is_rejected_before_any_llm_call(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)

        cases = [
            ({"terms": "甲"}, 400),
            ({"terms": ["甲", ""]}, 400),
            ({"terms": ["甲"], "direction": "x" * 2001}, 400),
            ({"terms": ["甲"] * (Probe._archive_batch_run.__globals__["ARCHIVE_BATCH_MAX"] + 1)}, 400),
        ]
        for data, expected in cases:
            payload, code = await self.post(data)
            self.assertEqual(code, expected, f"{data} 应该被拒")
            self.assertEqual(payload["status"], "error")
        self.assertEqual(self.calls, [], "参数不合法时绝不能先花钱调模型")

    async def test_archive_disabled_returns_conflict(self):
        self.put("甲")
        self.p.config["archive_enable"] = False
        self.p._summarize_search = self.fake_summary(SUMMARY)

        payload, code = await self.post({})

        self.assertEqual(code, 409)
        self.assertIn("未开启", payload["message"])
        self.assertEqual(self.calls, [])

    async def test_second_click_is_rejected_while_a_round_is_running(self):
        self.put("甲")
        async with self.p._archive_batch_lock:
            payload, code = await self.post({})
        self.assertEqual(code, 409)
        self.assertEqual(payload["status"], "busy")
        self.assertIn("上一轮", payload["message"])

    async def test_time_budget_stops_the_round_and_reports_the_rest(self):
        for term in ("甲", "乙", "丙", "丁"):
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)
        globals_of_probe = probe_globals()
        with mock.patch.dict(globals_of_probe, {"ARCHIVE_BATCH_BUDGET": 0.0}):
            payload = await self.post({})
        self.assertEqual(payload["done"], [])
        self.assertTrue(payload["stopped"], "0 秒预算必须立刻收工")
        self.assertGreater(payload["remaining"], 0)
        self.assertIn("时间预算用完", payload["message"])
        for term in ("甲", "乙", "丙", "丁"):
            self.assertEqual(self.hint_of(term), SUMMARY, "没整理到的词条正文不能动")

    async def test_budget_is_measured_between_entries_not_only_once(self):
        terms = ("甲", "乙", "丙", "丁")
        for term in terms:
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)
        # 每读一次表就过去 5 分钟：900 秒预算只够处理掉头几条。
        clock = FakeClock([0.0, 0.0] + [300.0 * n for n in range(1, 40)])
        globals_of_probe = probe_globals()
        with mock.patch.dict(globals_of_probe,
                             {"ARCHIVE_BATCH_BUDGET": 900.0, "time": clock}):
            payload = await self.post({})

        self.assertTrue(payload["stopped"], "预算耗尽必须收工")
        handed = len(payload["done"]) + len(payload["failed"])
        self.assertGreaterEqual(handed, 1, "预算够的时候至少要处理掉一条")
        self.assertLess(handed, len(terms), "预算到了不能再继续往下啃")
        for term in terms[handed:]:
            self.assertEqual(self.hint_of(term), SUMMARY, "没轮到的词条正文不能动")
        self.assertEqual(payload["remaining"], len(terms) - handed)

    async def test_failed_entry_keeps_old_body_and_round_continues(self):
        self.put("甲")
        self.put("乙")
        answers = {"甲": BAD, "乙": SUMMARY}
        draft = _draft

        async def by_query(query, ref, instructions="", correction=None):
            self.calls.append((query, instructions))
            return draft(answers[query], [], [])

        self.p._summarize_search = by_query
        payload = await self.post({})

        self.assertEqual(payload["done"], ["乙"])
        self.assertEqual([item["term"] for item in payload["failed"]], ["甲"])
        self.assertIn("旧档案保留", payload["failed"][0]["reason"])
        self.assertEqual(self.hint_of("甲"), SUMMARY, "生成不合格绝不能覆盖旧正文")

    async def test_source_read_error_is_reported_per_entry(self):
        from correction_source import SourceReadError

        self.put("甲")
        self.p._summarize_search = self.fake_summary(SourceReadError("没有取得指定网页正文"))

        payload = await self.post({"direction": "按 https://example.com/a 重新核对"})

        self.assertEqual(payload["done"], [])
        self.assertIn("指定网页未能取材", payload["failed"][0]["reason"])
        self.assertEqual(self.hint_of("甲"), SUMMARY)

    async def test_manual_edit_during_round_wins_over_llm_output(self):
        self.put("甲")
        real = self.fake_summary(SUMMARY)

        async def slow(query, ref, instructions="", correction=None):
            with contextlib.closing(self.p._archive_conn()) as conn, conn:
                conn.execute("UPDATE archive SET hint=?, updated_at=? WHERE term=?",
                             ("人工新稿", time.time() + 5, query))
            return await real(query, ref, instructions, correction)

        self.p._summarize_search = slow
        payload = await self.post({})

        self.assertEqual(payload["done"], [])
        self.assertEqual(self.hint_of("甲"), "人工新稿", "CAS 必须让手工编辑胜出")

    async def test_recycled_entry_is_not_resurrected(self):
        self.put("甲")
        self.put("乙")
        self.p._summarize_search = self.fake_summary(SUMMARY)
        self.assertTrue(self.p._archive_delete("甲", request_id="r1"))

        payload = await self.post({})

        self.assertEqual(payload["done"], ["乙"])
        self.assertEqual([c[0] for c in self.calls], ["乙"], "回收的词条压根不该进整理队列")
        with contextlib.closing(self.p._archive_conn()) as conn:
            row = conn.execute("SELECT 1 FROM archive WHERE term='甲'").fetchone()
        self.assertIsNone(row, "回收的词条不能被一键整理复活")

    async def test_successful_entries_move_to_the_back_of_the_queue(self):
        for index, term in enumerate(("甲", "乙", "丙")):
            self.put(term, updated_at=1000 + index)
        self.p._summarize_search = self.fake_summary(SUMMARY)
        globals_of_probe = probe_globals()
        with mock.patch.dict(globals_of_probe, {"ARCHIVE_BATCH_MAX": 1}):
            first = await self.post({})
        self.assertEqual(first["done"], ["甲"], "先整理最久没动过的那条")
        self.assertEqual(first["remaining"], 2)

        with mock.patch.dict(globals_of_probe, {"ARCHIVE_BATCH_MAX": 1}):
            second = await self.post({})
        self.assertEqual(second["done"], ["乙"], "整理成功会刷新 updated_at，自动排到队尾")

    async def test_pending_count_and_terms_skip_empty_bodies(self):
        self.put("甲")
        with contextlib.closing(self.p._archive_conn()) as conn, conn:
            conn.execute("INSERT INTO archive(term, hint, source, status, created_at, updated_at)"
                         " VALUES ('空', '', 'search', 'ok', ?, ?)", (time.time(), time.time()))
        self.assertEqual(self.p._archive_pending_count(), 1)
        self.assertEqual(self.p._archive_pending_terms(10), ["甲"])

    async def test_pending_helpers_survive_broken_database(self):
        self.p._archive_path = self.root / "broken" / "archive.db"
        self.p._archive_path.parent.mkdir(parents=True, exist_ok=True)
        self.p._archive_path.write_bytes(b"not a database")
        self.assertEqual(self.p._archive_pending_count(), 0)
        self.assertEqual(self.p._archive_pending_terms(10), [])

    async def test_batch_task_handle_is_cleared_after_the_round(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)
        await self.post({})
        self.assertIsNone(self.p._archive_batch_task, "收工后必须清掉任务句柄，否则热重载收割不到也清不掉")


def _draft(text, tags, keywords):
    """production parse_summary 返回 SummaryDraft(str)；测试里造等价对象。"""
    return probe_globals()["parse_summary"].__globals__["SummaryDraft"](text, tags, keywords)


if __name__ == "__main__":
    unittest.main()
