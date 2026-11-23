"""Privacy retention: old ranking/metric rows are pruned."""
from __future__ import annotations

import ast
import importlib
import sqlite3
import sys
import time
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / 'main.py'
package = type(sys)('mw_retention_test')
package.__path__ = [str(ROOT)]
sys.modules[package.__name__] = package
community_svc = importlib.import_module(package.__name__ + '.services.community_svc')
tree = ast.parse(SOURCE.read_text(encoding='utf-8-sig'))
day_fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_day_str')
cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'MemeWiki')
wanted = {'_cleanup_community'}
methods = [n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
if {n.name for n in methods} != wanted:
    raise AssertionError('Production cleanup methods changed; update extraction explicitly')
probe_cls = ast.ClassDef(name='Retention', bases=[], keywords=[], body=methods, decorator_list=[])
module = ast.fix_missing_locations(ast.Module(body=[day_fn, probe_cls], type_ignores=[]))
logger = types.SimpleNamespace(warning=lambda *a, **kw: None)
ns = {'sqlite3': sqlite3, 'time': time, 'logger': logger, 'community_svc': community_svc}
exec(compile(module, str(SOURCE), 'exec'), ns)
Retention = ns['Retention']
day_str = ns['_day_str']


class _KeepOpen(sqlite3.Connection):
    def close(self):
        pass


class RetentionTests(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(':memory:', factory=_KeepOpen)
        self.conn.executescript(
            """
            CREATE TABLE term_daily(scope TEXT, term TEXT, day TEXT, hits INTEGER);
            CREATE TABLE metric_daily(day TEXT, key TEXT, value INTEGER);
            """
        )
        now = time.time()
        old_day = day_str(now - 401 * 86400)
        new_day = day_str(now - 10 * 86400)
        self.conn.executemany(
            "INSERT INTO term_daily VALUES (?,?,?,?)",
            [('g', 'old', old_day, 1), ('g', 'new', new_day, 1)],
        )
        self.conn.executemany(
            "INSERT INTO metric_daily VALUES (?,?,?)",
            [(day_str(now - 91 * 86400), 'x', 1), (new_day, 'x', 1)],
        )

    def tearDown(self):
        sqlite3.Connection.close(self.conn)

    def obj(self):
        o = Retention()
        o._community = lambda: self.conn
        return o

    def test_community_cleanup_keeps_recent_and_drops_old_metric(self):
        self.obj()._cleanup_community(400)
        days = {r[0] for r in self.conn.execute("SELECT day FROM term_daily")}
        self.assertEqual(len(days), 1)
        self.assertIn(day_str(time.time() - 10 * 86400), days)
        metric_days = [r[0] for r in self.conn.execute("SELECT day FROM metric_daily")]
        self.assertEqual(len(metric_days), 1)
        self.assertNotEqual(metric_days[0], day_str(time.time() - 91 * 86400))


if __name__ == '__main__':
    unittest.main()
