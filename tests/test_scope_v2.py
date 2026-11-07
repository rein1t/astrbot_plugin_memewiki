"""P0: scope 识别、v2 存储与 .v1.bak 回归。"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from test_main_regression import Probe


class FakeGroupEvent:
    def __init__(self, umo: str, gid: str | None = None):
        self.unified_msg_origin = umo
        self._gid = gid

    def get_group_id(self):
        return self._gid


class ScopeTests(unittest.TestCase):
    def test_valid_scope_accepts_safe_ids_and_rejects_junk(self):
        self.assertEqual(Probe._valid_scope(""), "")
        self.assertEqual(
            Probe._valid_scope("aiocqhttp:GroupMessage:123456"),
            "aiocqhttp:GroupMessage:123456",
        )
        self.assertEqual(Probe._valid_scope("group:123"), "group:123")
        self.assertEqual(Probe._valid_scope("bad scope"), "")
        self.assertEqual(Probe._valid_scope("x" * 129), "")
        self.assertEqual(Probe._valid_scope(None), "")

    def test_scope_of_group_private_and_fallback(self):
        self.assertEqual(
            Probe._scope_of(FakeGroupEvent("aiocqhttp:GroupMessage:123", "123")),
            "aiocqhttp:GroupMessage:123",
        )
        self.assertEqual(
            Probe._scope_of(FakeGroupEvent("", "456")),
            "group:456",
        )
        self.assertEqual(Probe._scope_of(FakeGroupEvent("aiocqhttp:FriendMessage:9")), "")

    def test_scoped_load_v1_is_global(self):
        raw = {"mj": {"meaning": "马甲"}}
        glob, groups = Probe._scoped_load(raw)
        self.assertEqual(glob, raw)
        self.assertEqual(groups, {})

    def test_scoped_load_v2_keeps_valid_groups_only(self):
        raw = {
            "version": 2,
            "global": {"mj": {"meaning": "马甲"}},
            "groups": {
                "aiocqhttp:GroupMessage:1": {"awsl": {"meaning": "啊我死了"}},
                "bad scope!": {"x": {"meaning": "y"}},
            },
        }
        glob, groups = Probe._scoped_load(raw)
        self.assertEqual(glob, {"mj": {"meaning": "马甲"}})
        self.assertEqual(set(groups), {"aiocqhttp:GroupMessage:1"})
        self.assertEqual(groups["aiocqhttp:GroupMessage:1"]["awsl"]["meaning"], "啊我死了")

    def test_scoped_payload_roundtrip(self):
        glob = {"mj": {"meaning": "马甲"}}
        groups = {"group:1": {"awsl": {"meaning": "啊我死了"}}}
        payload = Probe._scoped_payload(glob, groups)
        self.assertEqual(payload["version"], 2)
        self.assertEqual(Probe._scoped_load(payload), (glob, groups))


    def test_cache_keys_do_not_leak_across_scopes(self):
        p = Probe()
        p._cache = {}
        p._cache_put(("group:1", "awsl"), "A")
        self.assertEqual(p._cache_get(("group:1", "awsl")), "A")
        self.assertIsNone(p._cache_get(("group:2", "awsl")))
        self.assertIsNone(p._cache_get(("", "awsl")))


class V1BackupTests(unittest.TestCase):
    def test_v1_backup_written_once_and_never_overwritten(self):
        p = Probe()
        with tempfile.TemporaryDirectory(prefix="memewiki-v1-") as tmp:
            path = Path(tmp) / "user_terms.json"
            path.write_text(json.dumps({"mj": {"meaning": "马甲"}}), encoding="utf-8")
            p._ensure_v1_backup(path)
            bak = path.with_name(path.name + ".v1.bak")
            self.assertTrue(bak.exists())
            self.assertEqual(json.loads(bak.read_text(encoding="utf-8")), {"mj": {"meaning": "马甲"}})
            # 后续主文件已经是 v2：不得覆盖最初的 v1 备份
            path.write_text(
                json.dumps({"version": 2, "global": {"new": {}}, "groups": {}}),
                encoding="utf-8",
            )
            p._ensure_v1_backup(path)
            self.assertEqual(json.loads(bak.read_text(encoding="utf-8")), {"mj": {"meaning": "马甲"}})


if __name__ == "__main__":
    unittest.main()
