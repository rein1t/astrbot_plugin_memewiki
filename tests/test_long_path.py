"""长路径定向核验（卡 30 附 23:46 的 96 条失败报告）。

对方临时脚本报「96 条全是超长文件名」，这在本插件里是**计划内**行为，不是同一个缺陷：

- 插件自己的写 / 读 / 原子替换三条路径都统一走 _fs_path，超过 260 字符会自动加
  Windows 长路径前缀（\\?\），所以插件不会因为目录深就写不进去；
- 详情缓存文件名 = percent-encoding(slug) + ".json"，超过 MAX_NAME_BYTES(240)
  字节就**主动不缓存**，落库时用列表摘要兜底（sync_memes._detail_name 返回 None，
  pack_data 也按同一上限跳过），不会去撞文件系统限制。

这里只断言上面两条真实行为，不对「对方脚本为什么失败」做猜测性断言。
"""
from __future__ import annotations

import contextlib
import importlib.util
import json
import shutil
import tempfile
import unittest
import urllib.parse
from pathlib import Path

from test_main_regression import MAIN_PATH, Probe, load_sync_module

MAX_NAME_FOR_TEST = 240


def long_parent(root: Path) -> Path:
    """逐级建目录，直到「再下一层就超过 260 字符」。"""
    parent = root
    while len(str(parent / "x")) < 215:
        parent = parent / ("d" * 38)
        parent.mkdir(parents=True, exist_ok=True)
    return parent


def pack_module():
    path = MAIN_PATH.parent / "scripts" / "pack_data.py"
    spec = importlib.util.spec_from_file_location("mw_pack_longpath_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class LongPathDetailCacheTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-longdetail-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.p = Probe()
        self.p._detail_dir = long_parent(self.root)
        # 回收站许可在这里不是被测对象：直接放行，专注长路径本身。
        self.p._term_permit = self.permit

    @staticmethod
    @contextlib.contextmanager
    def permit(*terms):
        yield True

    def test_detail_cache_round_trips_in_over_260_char_directory(self):
        slug = "长" * 26                      # percent-encoding 后 239 字节，刚好可缓存
        detail = {"item": {"title": "长路径词条", "content_html": "<p>正文</p>", "summary": "摘要"}}
        path = self.p._detail_file(slug)
        self.assertGreater(len(str(path)), 260, "用例本身要真的超过 260 字符才叫长路径")
        self.assertTrue(Probe._fs_path(path).startswith("\\\\?\\"), "写入前必须加长路径前缀")

        self.assertTrue(self.p._write_detail_cache(slug, detail))
        self.assertTrue(path.exists())

        loaded = self.p._local_detail(slug)
        self.assertEqual(loaded, detail["item"], "写进去和读回来必须是同一份内容")
        self.assertFalse(
            (path.parent / (path.name + ".tmp")).exists(),
            "原子写入不能留下临时文件",
        )

    def test_detail_file_name_matches_sync_side_naming(self):
        sync = load_sync_module()
        for slug in ("普通梗", "带 空格/斜杠", "长" * 26):
            main_name = self.p._detail_file(slug).name
            sync_name = sync._detail_name(slug)
            self.assertEqual(
                main_name,
                sync_name,
                "读缓存和同步写缓存的文件名规则必须逐字一致，否则写了也读不到",
            )
            self.assertEqual(main_name, urllib.parse.quote(slug, safe="") + ".json")

    def test_overlong_slug_is_skipped_on_purpose_not_written_and_lost(self):
        sync = load_sync_module()
        slug = "长" * 30                      # 275 字节 > 240，永远抓不了
        self.assertGreater(len((urllib.parse.quote(slug, safe="") + ".json").encode("utf-8")),
                           MAX_NAME_FOR_TEST)
        self.assertIsNone(sync._detail_name(slug), "超限 slug 必须由同步侧主动放弃缓存")
        self.assertLessEqual(
            len((urllib.parse.quote("长" * 26, safe="") + ".json").encode("utf-8")),
            MAX_NAME_FOR_TEST,
            "上限附近的边界值要能缓存，不能一刀切全拒",
        )

    def test_sync_and_pack_agree_on_the_same_name_limit(self):
        sync = load_sync_module()
        pack = pack_module()
        self.assertEqual(sync.MAX_NAME_BYTES, pack.MAX_NAME_BYTES,
                         "同步侧和打包侧的 240 字节上限必须一致，否则一侧写了另一侧不认")

    def test_read_of_absent_long_path_detail_returns_none(self):
        self.assertIsNone(self.p._local_detail("长" * 26),
                          "长路径下「文件不存在」要当成未命中，不能抛异常")

    def test_write_detail_cache_failure_leaves_no_partial_file(self):
        slug = "长" * 26
        path = self.p._detail_file(slug)
        # _write_text 在 Probe 的 exec 命名空间里解析 _replace_with_retry，
        # 所以要 patch 那个 globals，而不是 Probe 上的 staticmethod。
        globals_of_probe = Probe._write_text.__globals__
        with unittest.mock.patch.dict(globals_of_probe,
                                      {"_replace_with_retry":
                                       unittest.mock.Mock(side_effect=OSError("simulated"))}):
            with self.assertRaises(OSError):
                self.p._write_detail_cache(slug, {"item": {"title": "长路径词条"}})
        self.assertFalse(path.exists(), "替换失败不能留下半截文件")
        self.assertFalse((path.parent / (path.name + ".tmp")).exists())


class LongPathDiagnosisTests(unittest.TestCase):
    """把「插件问题」和「外部脚本问题」分开的证据点。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mw-longdiag-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_prefix_only_applied_when_needed(self):
        short = self.root / "a.txt"
        self.assertEqual(Probe._fs_path(short), str(short), "短路径不能无脑加前缀")
        parent = long_parent(self.root)
        deep = parent / ("file-" + "n" * 75 + ".txt")
        self.assertGreater(len(str(deep)), 260)
        self.assertTrue(Probe._fs_path(deep).startswith("\\\\?\\"))
        self.assertTrue(Probe._fs_path(Probe._fs_path(deep)) == Probe._fs_path(deep),
                        "已经带前缀的路径不能重复加")

    def test_json_detail_round_trips_through_same_fs_path_used_by_reader(self):
        parent = long_parent(self.root)
        slug = "长" * 26
        path = parent / (urllib.parse.quote(slug, safe="") + ".json")
        payload = {"item": {"title": "长路径词条", "tags": ["谐音"]}}
        Probe._write_text(path, json.dumps(payload, ensure_ascii=False))
        with open(Probe._fs_path(path), encoding="utf-8") as handle:
            self.assertEqual(json.load(handle), payload)


if __name__ == "__main__":
    unittest.main()
