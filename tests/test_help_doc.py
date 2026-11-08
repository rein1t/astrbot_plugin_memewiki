"""P7 通用卡片/帮助表测试：spec 转文字、PNG 渲染、帮助覆盖。"""
from __future__ import annotations

import ast
import asyncio
from pathlib import Path
import tempfile
import unittest

from PIL import Image

from test_main_regression import MAIN_PATH, Probe


class SpecTextTests(unittest.TestCase):
    def test_spec_to_text_keeps_order_and_skips_footer(self):
        p = Probe()
        spec = {
            "title": "标题",
            "subtitle": "副标题",
            "footer": "不要出现在文字里",
            "sections": [
                {"type": "section", "title": "分组"},
                {
                    "type": "list",
                    "rows": [
                        {"label": "甲", "value": "说明甲", "badge": "管理员"},
                        {"label": "乙", "value": "", "badge": "所有人"},
                    ],
                },
                {"type": "kv", "rows": [{"key": "键", "value": "值"}]},
                {"type": "note", "text": "注释一行"},
            ],
        }
        text = p._spec_to_text(spec)
        self.assertIn("标题", text)
        self.assertIn("副标题", text)
        self.assertIn("分组", text)
        self.assertIn("1. 甲（管理员） · 说明甲", text)
        self.assertIn("2. 乙（所有人）", text)
        self.assertIn("键：值", text)
        self.assertIn("注释一行", text)
        self.assertNotIn("不要出现在文字里", text)

    def test_render_doc_makes_900px_png(self):
        p = Probe()
        with tempfile.TemporaryDirectory(prefix="memewiki-doc-") as tmp:
            p._cards_dir = Path(tmp)
            spec = {
                "title": "测试卡片",
                "subtitle": "副标题",
                "sections": [
                    {"type": "section", "title": "分组"},
                    {
                        "type": "list",
                        "rows": [
                            {"label": "条目一", "value": "说明", "bar": 0.5},
                            {"label": "条目二", "value": "说明", "badge": "新"},
                        ],
                    },
                    {"type": "note", "text": "底部注释"},
                ],
                "footer": "页脚",
            }
            path = p._render_doc("test", spec)
            self.assertTrue(path.exists())
            with Image.open(path) as img:
                self.assertEqual(img.width, 900)
                self.assertGreater(img.height, 200)


class _FakeEvent:
    def plain_result(self, text):
        return ("plain", text)

    def image_result(self, path):
        return ("image", path)


class RichFallbackTests(unittest.TestCase):
    def test_text_mode_does_not_render(self):
        p = Probe()
        p._want_image = lambda: False

        async def collect():
            return [item async for item in p._rich(_FakeEvent(), {"title": "T"}, "TEXT", "x")]

        self.assertEqual(asyncio.run(collect()), [("plain", "TEXT")])

    def test_render_failure_falls_back_to_text(self):
        p = Probe()
        p._want_image = lambda: True

        def boom(kind, spec):
            raise RuntimeError("render failed")

        p._render_doc = boom

        async def collect():
            return [item async for item in p._rich(_FakeEvent(), {"title": "T"}, "FALLBACK", "x")]

        self.assertEqual(asyncio.run(collect()), [("plain", "FALLBACK")])


class HelpCoverageTests(unittest.TestCase):
    @staticmethod
    def _command_names() -> set[str]:
        tree = ast.parse(MAIN_PATH.read_text(encoding="utf-8"), filename=str(MAIN_PATH))
        names: set[str] = set()
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for dec in node.decorator_list:
                if (
                    isinstance(dec, ast.Call)
                    and isinstance(dec.func, ast.Attribute)
                    and dec.func.attr == "command"
                    and dec.args
                    and isinstance(dec.args[0], ast.Constant)
                    and isinstance(dec.args[0].value, str)
                ):
                    names.add(dec.args[0].value)
        return names

    def test_help_covers_every_filter_command(self):
        p = Probe()
        spec = p._help_spec()
        flat = []
        for sec in spec["sections"]:
            for row in sec.get("rows") or []:
                flat.append(f"{row.get('label', '')} {row.get('value', '')}")
        text = "\n".join(flat)
        missing = sorted(name for name in self._command_names() if name not in text)
        self.assertEqual(missing, [], f"帮助表缺少指令: {missing}")

    def test_help_spec_has_badges_and_version(self):
        p = Probe()
        spec = p._help_spec()
        self.assertIn("v2.0.0", spec["subtitle"])
        badges = {
            row.get("badge")
            for sec in spec["sections"]
            for row in sec.get("rows") or []
        }
        self.assertIn("管理员", badges)
        self.assertIn("所有人", badges)
        self.assertEqual(spec.get("columns"), 2)
        self.assertNotIn("max_rows", spec)

    def test_render_doc_columns_is_wide_and_short(self):
        p = Probe()
        with tempfile.TemporaryDirectory(prefix="memewiki-doc-") as tmp:
            p._cards_dir = Path(tmp)
            path = p._render_doc("help", p._help_spec())
            self.assertTrue(path.exists())
            with Image.open(path) as img:
                self.assertEqual(img.width, 1240)
                self.assertLess(img.height, 2000)


if __name__ == "__main__":
    unittest.main()
