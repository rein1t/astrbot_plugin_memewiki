"""Style presets and inject-budget behaviour (offline, extracted production code)."""
from __future__ import annotations

import unittest

from test_main_regression import _load_main_probes


class StyleAndBudgetTests(unittest.TestCase):
    def setUp(self):
        self.p = _load_main_probes()()
        self.p.config = {"guidance_text": "", "inject_budget_chars": 1200}
        self.p._state = {}
        self.p._metrics = {}
        self.p._metric_day = ""

    def test_style_precedence_group_then_global_then_config(self):
        scope = "aiocqhttp:GroupMessage:1"
        self.assertEqual(self.p._style_of(scope), "joke")
        self.p._state = {"reply_style": "meme"}
        self.assertEqual(self.p._style_of(scope), "meme")
        self.p._state = {"reply_style": "meme", "groups": {scope: {"reply_style": "plain"}}}
        self.assertEqual(self.p._style_of(scope), "plain")
        self.assertEqual(self.p._style_of("aiocqhttp:GroupMessage:2"), "meme")

    def test_style_accepts_chinese_and_rejects_junk(self):
        self.p.config["reply_style"] = "接梗"
        self.assertEqual(self.p._style_of(""), "joke")
        self.p.config["reply_style"] = "玩梗"
        self.assertEqual(self.p._style_of(""), "meme")
        self.p.config["reply_style"] = "不懂"
        self.assertEqual(self.p._style_of(""), "plain")
        self.p.config["reply_style"] = "wat"
        self.assertEqual(self.p._style_of(""), "joke")

    def test_fit_hint_cuts_at_paragraph_or_hard_limit(self):
        self.assertEqual(self.p._fit_hint("abc", 10), "abc")
        self.assertEqual(self.p._fit_hint("abc", 0), "")
        text = "一二三四五六七八九十\n尾巴"
        fitted = self.p._fit_hint(text, 8)
        self.assertTrue(fitted.startswith("一二三四五六"))
        self.assertIn("内容过长已省略", fitted)
        hard = self.p._fit_hint("啊啊啊啊啊啊啊啊啊啊", 4)
        self.assertIn("内容过长已省略", hard)

    def test_budget_hint_skips_when_no_room(self):
        self.assertEqual(self.p._budget_hint("资料", 0), "")
        self.p._metric = lambda *a, **k: None
        self.assertEqual(self.p._budget_hint("资料", None), "资料")
        out = self.p._budget_hint("a" * 100, 20)
        self.assertIn("内容过长已省略", out)

    def test_guidance_three_styles(self):
        self.assertIn("先接梗", self.p._guidance_text(""))
        self.p._state = {"reply_style": "meme"}
        self.assertIn("接龙", self.p._guidance_text(""))
        self.p._state = {"reply_style": "plain"}
        self.assertIn("不熟悉网络梗", self.p._guidance_text(""))
        self.assertNotIn("先接梗", self.p._guidance_text(""))

    def test_custom_guidance_wins_over_style(self):
        self.p.config["guidance_text"] = "自定义规则"
        self.p._state = {"reply_style": "plain"}
        self.assertEqual(self.p._guidance_text(""), "自定义规则")

    def test_dict_hint_prefix_per_style(self):
        self.p._state = {"reply_style": "joke"}
        self.assertIn("优先接梗", self.p._dict_hint("词", "资料"))
        self.p._state = {"reply_style": "meme"}
        self.assertIn("主动带出相关梗", self.p._dict_hint("词", "资料"))
        self.p._state = {"reply_style": "plain"}
        self.assertIn("不要玩梗", self.p._dict_hint("词", "资料"))

    def test_miss_hint_plain_does_not_teach_meme_play(self):
        self.p._state = {"reply_style": "plain"}
        text = self.p._miss_hint("词")
        self.assertIn("只按资料回答", text)
        self.assertNotIn("硬解释", text)

    def test_lite_entry_keeps_usage_and_tags_only(self):
        data = {
            "title": "测试条目",
            "tags": ["标签A"],
            "usage": "用" * 300,
            "origin": "很长的出处",
            "other": "其它解释",
            "note": "",
            "extra": [],
            "custom": "",
            "slug": "x",
        }
        lite = self.p._entry_text(data, for_llm=True, lite=True)
        self.assertIn("测试条目", lite)
        self.assertIn("标签A", lite)
        self.assertNotIn("很长的出处", lite)
        self.assertNotIn("其它解释", lite)
        self.assertLessEqual(len(lite), 160)
        full = self.p._entry_text(data, for_llm=True, lite=False)
        self.assertIn("很长的出处", full)


if __name__ == "__main__":
    unittest.main()
