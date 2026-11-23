"""一键 LLM 整理（面板后台）：勾选=只整理所选；不勾选=启动那一刻全部有正文的档案。

关键约束都在这里盯住：
- 点击只取队列快照就返回，整轮由后台固定队列自己往下走，中途可轮询 state、可 cancel；
- 队列取的是启动快照，整理成功刷新 updated_at 不会把条目重排回队尾、也不会重复计费；
- 复用单条 _archive_rewrite，所以 CAS、回收站墓碑、人工稿优先全部自动继承；
- 逐条失败不影响其他条，旧的正文一定保留；取消后迟到的那次落库必须被闸门挡掉；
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

from test_main_regression import Probe, archive_svc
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
        self.p._archive_batch_job = None
        self.p._archive_batch_task = None
        self.p.config = {"archive_enable": True, "manage_admin_only": True}
        self.calls = []

    async def asyncTearDown(self):
        task = getattr(self.p, "_archive_batch_task", None)
        if task is not None:
            task.cancel()
            with contextlib.suppress(BaseException):
                await asyncio.gather(task, return_exceptions=True)
        self.tmp.cleanup()

    # --- helpers -------------------------------------------------------
    def put(self, term, hint=SUMMARY, updated_at=None):
        self.assertTrue(self.p._archive_put(term, hint, "search"))
        with contextlib.closing(self.p._archive_conn()) as conn, conn:
            if updated_at is None:
                # 队列按 updated_at 升序排；同一毫秒插两条时排到哪条就不确定了，这里保证单调。
                row = conn.execute("SELECT COALESCE(MAX(updated_at),0) FROM archive").fetchone()
                updated_at = float(row[0] or 0) + 0.001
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

    async def run_batch(self, data):
        """点一下再等后台队列跑完，返回（点击响应, 收工后的进度）。"""
        started = await self.post(data)
        task = getattr(self.p, "_archive_batch_task", None)
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        return started, self.p._archive_batch_state()

    async def cancel_batch(self):
        with route(self.p._api_archive_batch_cancel):
            return await self.p._api_archive_batch_cancel()

    async def settle(self, until, rounds=120):
        """让后台任务真正跑起来，直到 until() 为真（create_task 只是排队，不会立刻执行）。"""
        for _ in range(rounds):
            if until():
                return True
            await asyncio.sleep(0)
        return until()

    # --- 用例 ----------------------------------------------------------
    async def test_empty_selection_runs_every_pending_entry(self):
        for term in ("甲", "乙", "丙"):
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)

        started, payload = await self.run_batch({})

        self.assertEqual(started["status"], "ok")
        self.assertTrue(started["running"], "点击后必须立刻返回进度，而不是把整轮堵在请求里")
        self.assertEqual(started["mode"], "full")
        self.assertEqual(started["queued"], 3)
        self.assertEqual(payload["mode"], "full")
        self.assertEqual(sorted(payload["done"]), ["丙", "乙", "甲"])
        self.assertEqual(payload["remaining"], 0)
        self.assertEqual(payload["queue_total"], 3)
        self.assertEqual(payload["job_status"], "done")
        self.assertIn("本轮整理成功 3 条", payload["message"])
        self.assertIn("未自动上传", payload["message"], "整理只改本地正文，不能暗示已投稿")

    async def test_selected_terms_run_only_those(self):
        for term in ("甲", "乙", "丙"):
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)

        started, payload = await self.run_batch({"terms": ["乙"]})

        self.assertEqual(started["mode"], "selected")
        self.assertEqual(payload["done"], ["乙"])
        self.assertEqual([c[0] for c in self.calls], ["乙"])
        self.assertEqual(payload["remaining"], 0)

    async def test_unknown_selector_is_skipped_without_touching_others(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)

        started, payload = await self.run_batch({"terms": ["不存在的词", "甲"]})

        self.assertEqual(payload["done"], ["甲"])
        self.assertEqual(len(payload["skipped"]), 1)
        self.assertIn("不存在的词", payload["skipped"][0]["term"])
        self.assertEqual(len(started["skipped"]), 1, "响应里就要把跳过的选择器报出来")
        self.assertIn("跳过", payload["message"])

    async def test_duplicate_selectors_are_collapsed(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)

        _, payload = await self.run_batch({"terms": ["甲", " 甲 ", "甲"]})

        self.assertEqual(payload["done"], ["甲"])
        self.assertEqual(len(self.calls), 1, "同一个词不能在一次请求里被整理两遍")

    async def test_selected_terms_have_no_count_limit(self):
        terms = [f"词{n:03d}" for n in range(12)]
        for term in terms:
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)
        self.assertGreater(len(terms), Probe._archive_batch_run.__globals__["ARCHIVE_BATCH_CHUNK"])

        started, payload = await self.run_batch({"terms": terms})

        self.assertEqual(started["queued"], len(terms), ">10 条所选要自动分块跑，不许一口回绝")
        self.assertEqual(sorted(payload["done"]), sorted(terms))
        self.assertEqual(payload["skipped"], [])

    async def test_bad_payload_is_rejected_before_any_llm_call(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)

        cases = [
            {"terms": "甲"},
            {"terms": ["甲", ""]},
            {"terms": ["甲", "   "]},
            {"terms": ["甲"], "direction": "x" * 2001},
        ]
        for data in cases:
            payload, code = await self.post(data)
            self.assertEqual(code, 400, f"{data} 应该被拒")
            self.assertEqual(payload["status"], "error")
        self.assertEqual(self.calls, [], "参数不合法时绝不能先花钱调模型")
        self.assertIsNone(self.p._archive_batch_task, "被拒的请求不许留下后台任务")

    async def test_archive_disabled_returns_conflict(self):
        self.put("甲")
        self.p.config["archive_enable"] = False
        self.p._summarize_search = self.fake_summary(SUMMARY)

        payload, code = await self.post({})

        self.assertEqual(code, 409)
        self.assertIn("未开启", payload["message"])
        self.assertEqual(self.calls, [])

    async def test_second_click_is_rejected_while_a_round_is_running(self):
        # 显式排号：updated_at 相同时按 term 二进制序排，队列顺序就不确定了。
        self.put("甲", updated_at=1000)
        self.put("乙", updated_at=1001)
        gate = asyncio.Event()

        async def slow(query, ref, instructions="", correction=None):
            await gate.wait()
            return _draft(SUMMARY, [], [])

        self.p._summarize_search = slow
        await self.post({})
        payload, code = await self.post({})

        self.assertEqual(code, 409)
        self.assertEqual(payload["status"], "busy")
        self.assertIn("上一轮", payload["message"])
        gate.set()
        task = self.p._archive_batch_task
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)

    async def test_empty_queue_returns_immediately(self):
        result = await self.post({})
        payload = result[0] if isinstance(result, tuple) else result

        self.assertEqual(payload["status"], "ok")
        self.assertFalse(payload["running"])
        self.assertEqual(payload["queued"], 0)
        self.assertIn("没有待整理的档案", payload["message"])
        self.assertIsNone(self.p._archive_batch_task)

    async def test_budget_stops_the_round_and_keeps_the_rest(self):
        for term in ("甲", "乙", "丙", "丁"):
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)
        with mock.patch.dict(probe_globals(), {"ARCHIVE_BATCH_BUDGET": 0.0}):
            started, payload = await self.run_batch({})

        self.assertEqual(payload["done"], [])
        self.assertTrue(payload["stopped"], "0 秒兜底时限必须立刻收工")
        self.assertFalse(payload["running"])
        self.assertEqual(payload["remaining"], 4)
        self.assertIn("兜底时限用完", payload["message"])
        self.assertEqual(started["queued"], 4)
        for term in ("甲", "乙", "丙", "丁"):
            self.assertEqual(self.hint_of(term), SUMMARY, "没整理到的词条正文不能动")

    async def test_budget_is_measured_between_entries_not_only_once(self):
        terms = ("甲", "乙", "丙", "丁")
        for term in terms:
            self.put(term)
        self.p._summarize_search = self.fake_summary(SUMMARY)
        # 每读一次表就过去 5 分钟：900 秒兜底时限只够处理掉头几条。
        clock = FakeClock([0.0, 0.0] + [300.0 * n for n in range(1, 40)])
        with mock.patch.dict(probe_globals(),
                             {"ARCHIVE_BATCH_BUDGET": 900.0, "time": clock}):
            _, payload = await self.run_batch({})

        self.assertTrue(payload["stopped"], "时限耗尽必须收工")
        handed = len(payload["done"]) + len(payload["failed"])
        self.assertGreaterEqual(handed, 1, "时限够的时候至少要处理掉一条")
        self.assertLess(handed, len(terms), "时限到了不能再继续往下啃")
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
        _, payload = await self.run_batch({})

        self.assertEqual(payload["done"], ["乙"])
        self.assertEqual([item["term"] for item in payload["failed"]], ["甲"])
        self.assertIn("旧档案保留", payload["failed"][0]["reason"])
        self.assertEqual(self.hint_of("甲"), SUMMARY, "生成不合格绝不能覆盖旧正文")

    async def test_source_read_error_is_reported_per_entry(self):
        self.put("甲")
        self.p._summarize_search = mock.AsyncMock()
        fetch = mock.AsyncMock(return_value=[])
        with mock.patch.dict(archive_svc.__dict__, {"fetch_correction_sources": fetch}):
            _, payload = await self.run_batch({"direction": "按 https://example.com/a 重新核对"})

        fetch.assert_awaited_once()
        self.p._summarize_search.assert_not_awaited()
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
        _, payload = await self.run_batch({})

        self.assertEqual(payload["done"], [])
        self.assertEqual(self.hint_of("甲"), "人工新稿", "CAS 必须让手工编辑胜出")

    async def test_recycled_entry_is_not_resurrected(self):
        self.put("甲")
        self.put("乙")
        self.p._summarize_search = self.fake_summary(SUMMARY)
        self.assertTrue(self.p._archive_delete("甲", request_id="r1"))

        _, payload = await self.run_batch({})

        self.assertEqual(payload["done"], ["乙"])
        self.assertEqual([c[0] for c in self.calls], ["乙"], "回收的词条压根不该进整理队列")
        with contextlib.closing(self.p._archive_conn()) as conn:
            row = conn.execute("SELECT 1 FROM archive WHERE term='甲'").fetchone()
        self.assertIsNone(row, "回收的词条不能被一键整理复活")

    async def test_queue_is_a_snapshot_not_requeued_by_updated_at(self):
        """整理成功会刷新 updated_at；固定队列不许因此把已做的条目再排一遍。"""
        for index, term in enumerate(("甲", "乙", "丙")):
            self.put(term, updated_at=1000 + index)
        self.p._summarize_search = self.fake_summary(SUMMARY)

        started, first = await self.run_batch({})
        self.assertEqual(started["queued"], 3)
        self.assertEqual(first["done"], ["甲", "乙", "丙"], "一次点击就要把启动快照整轮跑完")
        self.assertEqual(first["remaining"], 0)
        self.assertEqual([c[0] for c in self.calls], ["甲", "乙", "丙"], "每一条只许计费一次")

        _, second = await self.run_batch({})
        self.assertEqual(second["done"], ["甲", "乙", "丙"], "下一轮是新快照，不是上一轮剩下的队列")
        self.assertEqual(len(self.calls), 6)

    async def test_cancel_stops_the_round_and_keeps_old_bodies(self):
        for index, term in enumerate(("甲", "乙", "丙")):
            self.put(term, updated_at=1000 + index)
        gate = asyncio.Event()

        async def slow(query, ref, instructions="", correction=None):
            if query == "甲":
                await gate.wait()
            return _draft(SUMMARY, [], [])

        self.p._summarize_search = slow
        started = await self.post({})
        self.assertTrue(started["running"])
        await self.settle(lambda: self.p._archive_batch_state()["current"] == "甲")
        await self.cancel_batch()
        payload = self.p._archive_batch_state()

        self.assertFalse(payload["running"], "取消后必须立刻报停止")
        self.assertEqual(payload["job_status"], "cancelled")
        self.assertEqual(payload["done"], [], "正在跑的那条不许半路落库")
        self.assertEqual(payload["remaining"], 3)
        self.assertEqual(self.hint_of("甲"), SUMMARY)
        self.assertEqual(self.hint_of("乙"), SUMMARY)
        self.assertIn("已停止", payload["message"])

    async def test_late_commit_after_cancel_is_blocked_by_guard(self):
        """线程里已经开跑的落库拿不到取消信号，只能靠写库前的闸门挡住。"""
        self.put("甲")
        job = {"cancel": False, "queue": ["甲"], "total": 1, "index": 0, "done": [],
               "failed": [], "skipped": [], "status": "running", "stopped": ""}
        material = self.p._archive_material("甲")
        draft = _draft(SUMMARY + "（模型新稿）", [], [])
        job["cancel"] = True

        ok = self.p._archive_summary_commit("甲", draft, material,
                                            guard=lambda: bool(job.get("cancel")))

        self.assertFalse(ok, "取消之后迟到的落库必须失败")
        self.assertEqual(self.hint_of("甲"), SUMMARY, "旧正文必须原样保留")

    async def test_no_job_state_is_reported_plainly(self):
        payload = self.p._archive_batch_state()
        self.assertEqual(payload["status"], "ok")
        self.assertFalse(payload["running"])
        self.assertIn("没有正在进行", payload["message"])

        result = await self.cancel_batch()
        started = result[0] if isinstance(result, tuple) else result
        self.assertFalse(started["running"])
        self.assertIn("没有正在进行", started["message"])

    async def test_state_endpoint_reports_live_progress(self):
        self.put("甲", updated_at=1000)
        self.put("乙", updated_at=1001)
        gate = asyncio.Event()

        async def slow(query, ref, instructions="", correction=None):
            await gate.wait()
            return _draft(SUMMARY, [], [])

        self.p._summarize_search = slow
        await self.post({})
        await self.settle(lambda: self.p._archive_batch_state()["current"] == "甲")
        running = self.p._archive_batch_state()

        self.assertTrue(running["running"])
        self.assertEqual(running["queued"], 2)
        self.assertEqual(running["handled"], 0)
        self.assertEqual(running["remaining"], 2)
        self.assertEqual(running["current"], "甲")
        self.assertIn("正在整理第 1 / 2 条", running["message"])

        gate.set()
        task = self.p._archive_batch_task
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        finished = self.p._archive_batch_state()
        self.assertFalse(finished["running"])
        self.assertEqual(finished["handled"], 2)
        self.assertIn("本轮整理成功 2 条", finished["message"])

    async def test_pending_count_and_terms_skip_empty_bodies(self):
        self.put("甲")
        with contextlib.closing(self.p._archive_conn()) as conn, conn:
            conn.execute("INSERT INTO archive(term, hint, source, status, created_at, updated_at)"
                         " VALUES ('空', '', 'search', 'ok', ?, ?)", (time.time(), time.time()))
        self.assertEqual(self.p._archive_pending_count(), 1)
        self.assertEqual(self.p._archive_pending_terms(10), ["甲"])

    async def test_pending_terms_without_limit_returns_whole_snapshot(self):
        terms = [f"词{n:02d}" for n in range(15)]
        for index, term in enumerate(terms):
            self.put(term, updated_at=1000 + index)
        self.assertEqual(self.p._archive_pending_terms(0), terms, "默认不限条数，按最久没动的排")
        self.assertEqual(self.p._archive_pending_terms(), terms)

    async def test_pending_helpers_survive_broken_database(self):
        self.p._archive_path = self.root / "broken" / "archive.db"
        self.p._archive_path.parent.mkdir(parents=True, exist_ok=True)
        self.p._archive_path.write_bytes(b"not a database")
        self.assertEqual(self.p._archive_pending_count(), 0)
        self.assertEqual(self.p._archive_pending_terms(10), [])

    async def test_batch_task_handle_is_cleared_after_the_round(self):
        self.put("甲")
        self.p._summarize_search = self.fake_summary(SUMMARY)
        await self.run_batch({})
        self.assertIsNone(self.p._archive_batch_task, "收工后必须清掉任务句柄，否则热重载收割不到也清不掉")


def _draft(text, tags, keywords):
    """production parse_summary 返回 SummaryDraft(str)；测试里造等价对象。"""
    return probe_globals()["parse_summary"].__globals__["SummaryDraft"](text, tags, keywords)


if __name__ == "__main__":
    unittest.main()
