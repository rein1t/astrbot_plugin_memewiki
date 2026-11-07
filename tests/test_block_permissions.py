"""P1：屏蔽词与管理权限。"""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from test_main_regression import Probe


class FakeEvent:
    def __init__(self, admin=False, uid="1234567890", name=""):
        self._admin = admin
        self._uid = uid
        self._name = name

    def is_admin(self):
        return self._admin

    def get_sender_id(self):
        return self._uid

    def get_sender_name(self):
        return self._name


class BlockTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="memewiki-block-"))
        self.p = Probe()
        self.p._data_dir = self.tmp
        self.p._community_path = self.tmp / "community.db"
        self.p._blocked_cache = {}
        self.p._state = {}
        self.p.config = {"blocklist_enable": True, "manage_admin_only": True}
        self.p._load_blocked_cache()

    def tearDown(self):
        import shutil
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_group_and_global_union(self):
        self.assertTrue(self.p._block_add("g1", "狗东"))
        self.assertTrue(self.p._block_add("", "飞八"))
        self.assertTrue(self.p._is_blocked("狗东", "g1"))
        self.assertTrue(self.p._is_blocked("飞八", "g2"))
        self.assertFalse(self.p._is_blocked("狗东", "g2"))
        self.assertFalse(self.p._is_blocked("狗东", ""))

    def test_remove_only_touches_its_bucket(self):
        self.p._block_add("g1", "狗东")
        self.assertTrue(self.p._block_remove("g1", "狗东"))
        self.assertFalse(self.p._is_blocked("狗东", "g1"))
        self.assertFalse(self.p._block_remove("g1", "狗东"))

    def test_blocklist_switch_disables_all(self):
        self.p._block_add("g1", "狗东")
        self.p.config["blocklist_enable"] = False
        self.assertFalse(self.p._is_blocked("狗东", "g1"))

    def test_manage_only_default_and_group_override(self):
        p = self.p
        self.assertTrue(p._manage_only("g1"))
        self.assertFalse(p._may_manage(FakeEvent(admin=False), "g1"))
        self.assertTrue(p._may_manage(FakeEvent(admin=True), "g1"))
        p.config["manage_admin_only"] = False
        self.assertTrue(p._may_manage(FakeEvent(admin=False), "g1"))
        # 群覆盖优先于全局配置
        p._set_group_setting("g2", "manage_admin_only", True)
        p.config["manage_admin_only"] = False
        self.assertFalse(p._may_manage(FakeEvent(admin=False), "g2"))
        self.assertTrue(p._may_manage(FakeEvent(admin=False), "g1"))

    def test_actor_suffix_only_when_open(self):
        p = self.p
        ev = FakeEvent(name="小明")
        self.assertEqual(p._actor_suffix(ev, "g1"), "")
        p.config["manage_admin_only"] = False
        self.assertIn("小明", p._actor_suffix(ev, "g1"))
        ev2 = FakeEvent(uid="9876543210")
        self.assertIn("3210", p._actor_suffix(ev2, "g1"))


if __name__ == "__main__":
    unittest.main()
