"""P3 猜梗：判分、排名、积分与抽题。"""

from __future__ import annotations

import asyncio
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from test_main_regression import Probe


def make_probe(tmp: Path) -> Probe:
    probe = Probe()
    probe._data_dir = tmp
    probe._community_path = tmp / "community.db"
    probe._db_path = tmp / "memes.db"
    probe._state = {}
    probe._aliases = {}
    probe._aliases_groups = {}
    probe._guess_recent = {}
    probe._db = lambda: sqlite3.connect(probe._db_path)
    probe._extras_ok = False
    return probe


def make_memes(path: Path, rows: list[tuple]) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE memes (title TEXT PRIMARY KEY, slug TEXT, tags TEXT,"
            " usage TEXT, origin TEXT, other TEXT, summary TEXT)"
        )
        conn.executemany(
            "INSERT INTO memes VALUES (?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
        conn.commit()
    finally:
        conn.close()


SAMPLE = {
    "title": "康神开播了",
    "tags": ["虚拟主播", "无畏契约"],
    "usage": "遇到离谱的事就说「真的假的」，或者「康神又开播了是吧」。",
    "origin": "B 站视频《康神开播了》· UP 主 二游梗百科",
    "source": {"published": "2025-10-03T12:00:00+08:00"},
}


class ParseScoresTests(unittest.TestCase):
    def test_valid_and_missing_and_clamp(self) -> None:
        text = '```json\n{"scores":[{"id":"A1","score":3,"why":"接住了"},{"id":"A2","score":9}]}\n```'
        out = Probe._parse_scores(text, ["A1", "A2"])
        self.assertEqual(out["A1"], (3, "接住了"))
        self.assertEqual(out["A2"][0], 3)      # 夹到 0–3
        self.assertEqual(Probe._parse_scores(text, ["A1", "A2", "A3"]), {})  # 缺项整批降级

    def test_unknown_and_bad_json(self) -> None:
        self.assertEqual(Probe._parse_scores('{"scores":[{"id":"A9","score":3}]}', ["A1"]), {})
        self.assertEqual(Probe._parse_scores("not json", ["A1"]), {})


class KeywordJudgeTests(unittest.TestCase):
    def _judge(self, text: str) -> dict:
        probe = Probe()
        out = probe._judge_by_keywords(SAMPLE, [{"uid": "1", "text": text, "ts": 1, "seq": 0}])
        return out[0]

    def test_phrase_scores_three(self) -> None:
        self.assertEqual(self._judge("真的假的")["score"], 3)

    def test_origin_scores_two(self) -> None:
        self.assertEqual(self._judge("康神开播了那个主播")["score"], 2)

    def test_tag_scores_one(self) -> None:
        self.assertEqual(self._judge("跟虚拟主播有关")["score"], 1)

    def test_unrelated_scores_zero(self) -> None:
        self.assertEqual(self._judge("什么意思")["score"], 0)
        self.assertEqual(self._judge("什么意思")["by"], "keyword")


class RankingTests(unittest.TestCase):
    def _rank(self, items: list[dict]) -> list[dict]:
        probe = Probe()
        return probe._guess_ranking(items)

    def test_speed_bonus_only_when_two_scorers(self) -> None:
        ranked = self._rank(
            [
                {"uid": "a", "score": 3, "ts": 100, "seq": 0},
                {"uid": "b", "score": 2, "ts": 101, "seq": 1},
                {"uid": "c", "score": 1, "ts": 102, "seq": 2},
            ]
        )
        self.assertEqual(ranked[0]["uid"], "a")
        self.assertEqual(ranked[0]["total"], 4)
        self.assertEqual(ranked[1]["total"], 2)

    def test_no_bonus_for_single_player(self) -> None:
        ranked = self._rank([{"uid": "a", "score": 3, "ts": 100, "seq": 0}])
        self.assertEqual(ranked[0]["total"], 3)

    def test_best_answer_per_person(self) -> None:
        ranked = self._rank(
            [
                {"uid": "a", "score": 1, "ts": 100, "seq": 0},
                {"uid": "a", "score": 3, "ts": 101, "seq": 1},
                {"uid": "b", "score": 2, "ts": 102, "seq": 2},
            ]
        )
        self.assertEqual([r["uid"] for r in ranked], ["a", "b"])
        self.assertEqual(ranked[0]["score"], 3)

    def test_tie_earlier_first(self) -> None:
        ranked = self._rank(
            [
                {"uid": "b", "score": 2, "ts": 200, "seq": 0},
                {"uid": "a", "score": 2, "ts": 100, "seq": 1},
            ]
        )
        # 只有一个人 >=2 时没有手速分；两人同分按最早作答
        self.assertEqual([r["uid"] for r in ranked], ["a", "b"])


class HintAndSpecTests(unittest.TestCase):
    def test_hint_uses_tag_not_unverified_video_year(self) -> None:
        probe = Probe()
        self.assertNotIn("2025", probe._guess_hint(SAMPLE))
        self.assertNotIn("出自 B 站", probe._guess_hint(SAMPLE))
        self.assertIn("虚拟主播", probe._guess_hint({"title": "康神开播了", "tags": ["虚拟主播"]}))
        self.assertEqual(probe._guess_hint({"title": "x", "tags": [], "source": {}}), "")

    def test_quiz_spec_has_no_summary(self) -> None:
        probe = Probe()
        spec, text = probe._guess_quiz_spec(SAMPLE, 30)
        self.assertIn("康神开播了", spec["title"])
        self.assertIn("30 秒", spec["footer"])
        self.assertIn("@我", text)
        self.assertNotIn("真的假的", text)  # 题面不能泄底

    def test_result_spec_rank_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            probe = make_probe(Path(tmp))
            data = dict(SAMPLE, slug="k", other="", note="", extra=[], summary="")
            probe._guess_score_save(
                "s",
                [
                    {"uid": "u1", "score": 3, "ts": 1, "seq": 0, "total": 3, "why": "接住了"},
                ],
            )
            probe._guess_names("s", ["u1"])
            spec, text = probe._guess_result_spec(
                dict(data, scope="s"),
                [{"uid": "u1", "by": "llm"}],
                [{"uid": "u1", "score": 3, "ts": 1, "seq": 0, "total": 4, "why": "接住了"}],
            )
            self.assertIn("猜梗结果", spec["title"])
            self.assertIn("排名", " ".join(str(s) for s in spec["sections"]))
            self.assertIn("4 分", text)
            self.assertEqual(spec["sections"][0]["title"], "排名")
            self.assertEqual(spec["sections"][-2]["title"], "标准答案")
            self.assertIn("【梗百科】康神开播了", spec["sections"][-1]["text"])
            self.assertLess(text.index("排名："), text.index("标准答案："))
            self.assertNotIn("…", text)

    def test_result_spec_keeps_long_answer_whole(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            probe = make_probe(Path(tmp))
            long_usage = "这是一段很长的用法说明，用来确认公布答案时不会被截断。" * 20
            data = dict(
                SAMPLE,
                slug="k",
                other="",
                note="",
                extra=[],
                summary="",
                usage=long_usage,
            )
            spec, text = probe._guess_result_spec(dict(data, scope="s"), [], [])
            self.assertEqual(spec["sections"][-2]["title"], "标准答案")
            self.assertEqual(spec["sections"][-1]["text"], text.split("标准答案：\n", 1)[1].rsplit("\n\n（", 1)[0])
            self.assertIn(long_usage, text)
            self.assertNotIn("…", text)


class ScoreStoreTests(unittest.TestCase):
    def test_save_accumulates_and_names(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            probe = make_probe(Path(tmp))
            probe._guess_score_save(
                "s",
                [
                    {"uid": "u1", "total": 3, "ts": 1, "seq": 0, "score": 3},
                    {"uid": "u2", "total": 1, "ts": 3, "seq": 2, "score": 1},
                ],
            )
            rows = probe._guess_top("s", 10)
            self.assertEqual(rows[0]["uid"], probe._guess_hash("s", "u1"))
            self.assertEqual(rows[0]["score"], 3)  # 每人每局只算最高分
            self.assertEqual(rows[0]["rounds"], 1)
            conn = sqlite3.connect(probe._community_path)
            try:
                conn.execute(
                    "UPDATE guess_score SET name = ? WHERE uid = ?",
                    ("小明", probe._guess_hash("s", "u1")),
                )
                conn.commit()
            finally:
                conn.close()
            probe._guess_score_save(
                "s",
                [{"uid": "u1", "total": 2, "ts": 4, "seq": 0, "score": 2}],
            )
            top = probe._guess_top("s", 10)
            self.assertEqual(top[0]["rounds"], 2)
            self.assertEqual(top[0]["score"], 5)
            self.assertEqual(probe._guess_names("s", [probe._guess_hash("s", "u1")])[probe._guess_hash("s", "u1")], "小明")


class EntryPickTests(unittest.TestCase):
    def test_picks_only_origin_or_usage_and_skips_recent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            probe = make_probe(Path(tmp))
            make_memes(
                probe._db_path,
                [
                    ("甲", "a", "", "", "", "", ""),
                    ("乙", "b", "直播", "用法", "", "", ""),
                    ("丙", "c", "主播", "", "出处", "", ""),
                ],
            )
            probe._guess_recent = {"s": ["乙"]}
            picked = probe._guess_entry("s")
            self.assertIsNotNone(picked)
            self.assertEqual(picked["title"], "丙")

    def test_no_eligible_returns_none(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            probe = make_probe(Path(tmp))
            make_memes(probe._db_path, [("甲", "a", "", "", "", "", "")])
            self.assertIsNone(probe._guess_entry("s"))


class _FakeMessageEvent:
    def __init__(self, text: str):
        self.message_str = text
        self.is_at_or_wake_command = True
        self.stopped = False

    def stop_event(self) -> None:
        self.stopped = True

    def should_call_llm(self, value: bool) -> None:
        pass

    def plain_result(self, text: str):
        return ("plain", text)


class GuessWatcherTests(unittest.TestCase):
    def _probe(self):
        probe = Probe()
        probe._guess = {}
        probe._scope_of = lambda event: "s"
        probe._is_self = lambda event: False
        probe._sender_identity = lambda event: ("u1", "发起人")
        return probe

    def _run(self, probe, event):
        return asyncio.run(probe._guess_on_message(event))

    def test_starter_screenshot_answer_is_handled_without_scoring(self) -> None:
        probe = self._probe()
        state = {
            "answers": [],
            "deadline": time.monotonic() + 30,
            "starter_uid": "u1",
            "event": None,
        }
        probe._guess["s"] = state
        probe._guess_send = unittest.mock.AsyncMock()
        event = _FakeMessageEvent("@奶汐 人类高质量男性求偶视频")
        self._run(probe, event)
        self.assertEqual(state["answers"], [])  # README 契约：发起人不计分
        self.assertTrue(event.stopped)  # 但不能落入普通闲聊

    def test_other_member_message_is_counted(self) -> None:
        probe = self._probe()
        probe._sender_identity = lambda event: ("u2", "群友")
        sent = []

        async def fake_send(state, result):
            sent.append(result)

        probe._guess_send = fake_send
        state = {
            "answers": [],
            "deadline": time.monotonic() + 30,
            "starter_uid": "u1",
            "event": None,
        }
        probe._guess["s"] = state
        event = _FakeMessageEvent("真的假的")
        self._run(probe, event)
        self.assertEqual([item["uid"] for item in state["answers"]], ["u2"])
        self.assertEqual(state["answers"][0]["text"], "真的假的")
        self.assertTrue(event.stopped)
        self.assertEqual(sent, [("plain", "记下了")])


if __name__ == "__main__":
    unittest.main()
