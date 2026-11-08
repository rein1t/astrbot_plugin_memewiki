"""pack_data.html_to_text：站方 HTML 里的 <strong> 要保留成 Markdown 粗体。"""
import importlib.util
import unittest
from pathlib import Path

PACK = Path(__file__).resolve().parents[1] / "scripts" / "pack_data.py"
_spec = importlib.util.spec_from_file_location("mw_pack_data", PACK)
pack = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pack)


class PackDataMarkdownTests(unittest.TestCase):
    def test_strong_becomes_bold_marker(self):
        text = pack.html_to_text(
            "<h2>用法</h2><ul><li><strong>日常称呼</strong>：拿它替代正式名。</li></ul>"
        )
        self.assertIn("## 用法", text)
        self.assertIn("- **日常称呼**：拿它替代正式名。", text)

    def test_bold_tag_also_works(self):
        self.assertIn("**重点**", pack.html_to_text("<p>这是<b>重点</b>。</p>"))


if __name__ == "__main__":
    unittest.main()
