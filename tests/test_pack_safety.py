"""Offline packer safety checks. Runs real CLI against disposable fixtures.

python -m unittest discover -s tests -p 'test_pack_safety.py' -v
No AstrBot, network, or production data required.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from urllib.parse import quote

PACK = Path(__file__).resolve().parents[1] / 'scripts' / 'pack_data.py'


class PackSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='memewiki-pack-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root / 'source'
        self.details = self.source / 'details'
        self.details.mkdir(parents=True)
        self.out = self.root / 'memes.db'

    def run_pack(self):
        proc = subprocess.run(
            [sys.executable, '-B', str(PACK), '--source', str(self.source), '--out', str(self.out)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding='utf-8',
            env={**os.environ, 'PYTHONIOENCODING': 'utf-8'}, timeout=30,
        )
        self.output = proc.stdout
        return proc.returncode

    def items(self, items):
        (self.source / 'items.json').write_text(json.dumps({'items': items}), encoding='utf-8-sig')

    def old_db(self, count=2):
        with sqlite3.connect(self.out) as conn:
            conn.execute('CREATE TABLE memes(title TEXT PRIMARY KEY)')
            conn.executemany('INSERT INTO memes VALUES (?)', [(f'old-{i}',) for i in range(count)])
        return self.out.read_bytes()

    def test_bom_items_and_duplicate_titles_have_correct_count(self):
        self.items([{'title': '梗', 'slug': 'one'}, {'title': '梗', 'slug': 'two'}])
        self.assertEqual(self.run_pack(), 0, self.output)
        with sqlite3.connect(self.out) as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM memes').fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT value FROM meta WHERE key='count'").fetchone()[0], '1')

    def test_truncated_items_preserves_old_db(self):
        original = self.old_db()
        (self.source / 'items.json').write_text('{"items": [', encoding='utf-8')
        self.assertNotEqual(self.run_pack(), 0, self.output)
        self.assertEqual(self.out.read_bytes(), original)

    def test_shrunken_new_database_preserves_old_db(self):
        original = self.old_db()
        self.items([{'title': 'one', 'slug': 'one'}])
        self.assertEqual(self.run_pack(), 2, self.output)
        self.assertEqual(self.out.read_bytes(), original)

    def test_corrupt_detail_threshold_preserves_old_db(self):
        original = self.old_db(count=1)
        self.items([{'title': 'one', 'slug': 'one'}])
        (self.details / 'one.json').write_text('{"item":', encoding='utf-8')
        self.assertEqual(self.run_pack(), 2, self.output)
        self.assertEqual(self.out.read_bytes(), original)

    def test_intentionally_uncacheable_long_slug_uses_list_summary(self):
        # sync_memes._detail_name deliberately skips names >240 bytes.
        slug = '长' * 30
        self.assertGreater(len(quote(slug, safe='') + '.json'), 255)
        self.items([{'title': 'long', 'slug': slug, 'summary': 'fallback'}])
        self.assertEqual(self.run_pack(), 0, self.output)
        with sqlite3.connect(self.out) as conn:
            self.assertEqual(conn.execute('SELECT summary FROM memes').fetchone()[0], 'fallback')

    def test_unreadable_old_database_is_not_overwritten(self):
        # Existing file may require manual recovery. A failed COUNT must not
        # silently disable the no-shrink guard and replace it.
        original = b'NOT A SQLITE DATABASE -- KEEP FOR RECOVERY'
        self.out.write_bytes(original)
        self.items([{'title': 'one', 'slug': 'one'}])
        self.assertNotEqual(self.run_pack(), 0, self.output)
        self.assertEqual(self.out.read_bytes(), original)


if __name__ == '__main__':
    unittest.main()
