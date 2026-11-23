"""检查指令装饰器确实绑定到插件处理方法，不加载插件。"""
import ast
import unittest
from pathlib import Path


MAIN_PATH = Path(__file__).resolve().parents[1] / "main.py"
CORE_COMMANDS = {
    "archive_cmd": "梗档案",
    "meme_cmd": "梗",
    "slang_cmd": "黑话",
    "alias_cmd": "梗别名",
    "guess_cmd": "猜梗",
    "guess_score_cmd": "梗积分",
    "feedback_cmd": "梗反馈",
    "contribute_upload_cmd": "梗上传",
    "contribute_keyword_cmd": "梗关键词",
}


class CommandRegistrationTests(unittest.TestCase):
    def test_core_commands_are_decorated_on_async_handlers(self):
        tree = ast.parse(MAIN_PATH.read_text(encoding="utf-8"), filename=str(MAIN_PATH))
        plugin = next(
            node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "MemeWiki"
        )
        handlers = {
            node.name: node for node in plugin.body if isinstance(node, ast.AsyncFunctionDef)
        }
        for method, command in CORE_COMMANDS.items():
            with self.subTest(method=method, command=command):
                self.assertIn(method, handlers, "MemeWiki 必须直接定义此异步处理方法")
                decorators = [
                    dec for dec in handlers[method].decorator_list
                    if isinstance(dec, ast.Call)
                    and isinstance(dec.func, ast.Attribute)
                    and isinstance(dec.func.value, ast.Name)
                    and dec.func.value.id == "filter"
                    and dec.func.attr == "command"
                    and dec.args
                    and isinstance(dec.args[0], ast.Constant)
                    and dec.args[0].value == command
                ]
                self.assertTrue(decorators, f"{method} 缺少直接的 @filter.command({command!r})")
                if method == "archive_cmd":
                    aliases = next(
                        (kw.value for kw in decorators[0].keywords if kw.arg == "alias"),
                        None,
                    )
                    self.assertIsInstance(aliases, (ast.Set, ast.List, ast.Tuple))
                    self.assertIn(
                        "梗档案列表",
                        [item.value for item in aliases.elts if isinstance(item, ast.Constant)],
                    )
