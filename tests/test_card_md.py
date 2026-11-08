"""卡片正文的 Markdown 结构：## 小标题、- 列表、**粗体** 不再原样显示。"""

import tempfile
import unittest
from pathlib import Path

from PIL import Image, ImageFont

from test_main_regression import Probe


class MdParseTests(unittest.TestCase):
    def test_inline_runs_split_bold(self):
        runs = Probe._md_inline_runs("## 来源 **基米** 直播间")
        self.assertIn(("基米", True), runs)
        self.assertNotIn("#", "".join(seg for seg, _ in runs))

    def test_paragraphs_kinds(self):
        paras = Probe._md_paragraphs("## 来源\n第一段\n- 一条\n* 又一条")
        self.assertEqual([kind for kind, _ in paras], ["h", "p", "li", "li"])
        self.assertEqual(paras[0][1], "来源")

    def test_wrap_keeps_bold_and_text(self):
        font = ImageFont.load_default()
        lines = Probe._md_wrap("**基米**和直播间", font, 40)
        self.assertTrue(any(bold for line in lines for _, bold in line))
        joined = "".join(seg for line in lines for seg, _ in line)
        self.assertEqual(joined, "基米和直播间")

    def test_wrap_breaks_long_paragraph(self):
        font = ImageFont.load_default()
        text = "蓝色大肥鱼是网友对国产AI模型DeepSeek的调侃性代称。"
        lines = Probe._md_wrap(text, font, 60)
        self.assertGreater(len(lines), 1)
        for line in lines:
            joined = "".join(seg for seg, _ in line)
            self.assertLessEqual(font.getlength(joined), 60 + 1)


class BoldFaceTests(unittest.TestCase):
    def test_bold_face_detection(self):
        class _F:
            def __init__(self, path):
                self.path = path

        self.assertTrue(Probe._is_bold_face(_F("/usr/share/fonts/NotoSerifCJK-Bold.ttc")))
        self.assertTrue(Probe._is_bold_face(_F("C:/Windows/Fonts/msyhbd.ttc")))
        self.assertFalse(Probe._is_bold_face(_F("C:/Windows/Fonts/msyh.ttc")))
        self.assertFalse(Probe._is_bold_face(_F("assets/fonts/NotoSansSC-Regular.otf")))


class PaperStyleTests(unittest.TestCase):
    def test_paper_canvas_has_border_and_grid(self):
        img = Probe._paper_image(300, 200)
        self.assertEqual(img.size, (300, 200))
        self.assertNotEqual(img.getpixel((0, 0)), img.getpixel((150, 100)))


class PlainTextBoldTests(unittest.TestCase):
    def test_plain_text_drops_bold_markers(self):
        p = Probe()
        p._cfg = lambda key, default=None: default
        data = {
            "title": "基米", "tags": [], "origin": "**菜农来辣** 的口癖",
            "usage": "", "other": "", "note": "", "extra": [],
            "slug": "jimi", "source": {}, "custom": "",
        }
        text = p._entry_text(data, for_llm=False)
        self.assertIn("菜农来辣", text)
        self.assertNotIn("**", text)


class HtmlMarkdownTests(unittest.TestCase):
    def test_strong_becomes_bold_marker(self):
        text = Probe._html_to_text(
            "<h2>来源</h2><p>这是<strong>粗体</strong>和<b>加粗</b>。</p>"
        )
        self.assertIn("## 来源", text)
        self.assertIn("**粗体**", text)
        self.assertIn("**加粗**", text)


class CardMarkdownRenderTests(unittest.TestCase):
    def test_card_renders_markdown_structure(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Probe()
            p._cards_dir = Path(tmp)
            p._cfg = lambda key, default=None: default
            data = {
                "title": "基米",
                "tags": ["直播", "口癖"],
                "origin": "## 来源\n**菜农来辣** 的直播间口癖。",
                "usage": "## 用法\n- 形容打法\n- 运气好\n**基米**精神。",
                "other": "## 传播与衍生\n贴吧和 B 站切片。",
                "note": "",
                "extra": [],
                "aliases": [],
                "keywords": [],
                "custom": False,
                "slug": "jimi",
                "source": {},
            }
            path = Path(p._render_card(data))
            self.assertTrue(path.is_file())
            with Image.open(path) as img:
                self.assertEqual(img.width, 900)
                self.assertGreater(img.height, 300)


if __name__ == "__main__":
    unittest.main()
