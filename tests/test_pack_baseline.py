"""正文基线保护：pack_data.py 在「详情没抓到」时不能把已有正文静默退化成列表摘要。

全部走真实 CLI + 临时库，不联网、不碰生产数据。

python -m unittest discover -s tests -t tests -p 'test_pack_baseline.py' -v
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest

PACK = Path(__file__).resolve().parents[1] / 'scripts' / 'pack_data.py'
MEMES_DDL = (
    'CREATE TABLE memes (title TEXT PRIMARY KEY, slug TEXT, tags TEXT, usage TEXT,'
    ' origin TEXT, other TEXT, summary TEXT)'
)
EXTRAS_DDL = (
    'CREATE TABLE extras (title TEXT PRIMARY KEY, bvid TEXT NOT NULL DEFAULT \'\','
    " video_title TEXT NOT NULL DEFAULT '', creator TEXT NOT NULL DEFAULT '',"
    " published TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL DEFAULT '',"
    " aliases TEXT NOT NULL DEFAULT '', keywords TEXT NOT NULL DEFAULT '')"
)


class PackBaselineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='memewiki-baseline-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root / 'source'
        self.details = self.source / 'details'
        self.details.mkdir(parents=True)
        self.out = self.root / 'memes.db'
        # CLI 会探测脚本所属插件的 data/memes.db；复制入口和本地依赖以隔离基线。
        self.pack = self.root / 'scripts' / PACK.name
        self.pack.parent.mkdir()
        shutil.copyfile(PACK, self.pack)
        shutil.copyfile(PACK.parents[1] / 'recycle_guard.py', self.root / 'recycle_guard.py')

    # ---------- 夹具 ----------

    def items(self, items):
        payload = json.dumps({'items': items}, ensure_ascii=False)
        (self.source / 'items.json').write_text(payload, encoding='utf-8-sig')

    def detail(self, slug, item):
        name = ''.join(
            c if c.isalnum() and ord(c) < 128 else '%{:02X}'.format(b)
            for c in slug for b in c.encode('utf-8')
        ) + '.json'
        (self.details / name).write_text(json.dumps({'item': item}, ensure_ascii=False), encoding='utf-8')

    def build_db(self, path, rows):
        with sqlite3.connect(path) as conn:
            conn.execute(MEMES_DDL)
            conn.execute(EXTRAS_DDL)
            for row in rows:
                conn.execute(
                    'INSERT INTO memes VALUES (?,?,?,?,?,?,?)',
                    (
                        row['title'], row.get('slug', ''),
                        row.get('tags', ''), row.get('usage', ''),
                        row.get('origin', ''), row.get('other', ''),
                        row.get('summary', ''),
                    ),
                )
                conn.execute(
                    'INSERT INTO extras VALUES (?,?,?,?,?,?,?,?)',
                    (
                        row['title'], row.get('bvid', ''), row.get('video_title', ''),
                        row.get('creator', ''), row.get('published', ''),
                        row.get('updated_at', ''), row.get('aliases', ''),
                        row.get('keywords', ''),
                    ),
                )

    def tombstones(self, titles):
        with sqlite3.connect(self.source / 'search_archive.db') as conn:
            conn.execute('CREATE TABLE archive_recycle_keys (key TEXT PRIMARY KEY, term TEXT)')
            conn.executemany(
                'INSERT INTO archive_recycle_keys VALUES (?,?)',
                [(t.strip().casefold(), t) for t in titles],
            )

    def run_pack(self, baseline=None):
        cmd = [sys.executable, '-B', str(self.pack), '--source', str(self.source), '--out', str(self.out)]
        if baseline is not None:
            cmd += ['--baseline', str(baseline)]
        proc = subprocess.run(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding='utf-8',
            env={**os.environ, 'PYTHONIOENCODING': 'utf-8'}, timeout=60,
        )
        self.output = proc.stdout
        return proc.returncode

    def row(self, title):
        with sqlite3.connect(self.out) as conn:
            conn.row_factory = sqlite3.Row
            got = conn.execute('SELECT * FROM memes WHERE title=?', (title,)).fetchone()
            extras = conn.execute('SELECT * FROM extras WHERE title=?', (title,)).fetchone()
        return (dict(got) if got else None), (dict(extras) if extras else None)

    def old_rows(self):
        return [{
            'title': '甲', 'slug': 'jia', 'tags': '旧标签', 'usage': '旧用法',
            'origin': '旧来源', 'other': '', 'summary': '旧摘要',
            'bvid': 'BV1xx', 'creator': '阿婆主', 'updated_at': '2024-01-01',
            'aliases': '甲甲', 'keywords': '甲词',
        }]

    # ---------- 用例 ----------

    def test_cold_cache_keeps_known_body_instead_of_list_summary(self):
        """同条数、详情全缺（冷缓存/部分批次）：正文必须沿用基线，不能整片退化。"""
        self.build_db(self.out, self.old_rows())
        self.items([{'title': '甲', 'slug': 'jia', 'summary': '列表摘要甲', 'updated_at': '2024-01-01'}])
        self.assertEqual(self.run_pack(), 0, self.output)
        memes, extras = self.row('甲')
        self.assertEqual(memes['usage'], '旧用法')
        self.assertEqual(memes['origin'], '旧来源')
        self.assertEqual(memes['summary'], '旧摘要')
        self.assertEqual(memes['tags'], '旧标签')
        self.assertEqual(extras['bvid'], 'BV1xx')
        self.assertEqual(extras['creator'], '阿婆主')
        self.assertEqual(extras['aliases'], '甲甲')
        self.assertIn('用可信基线保住已知正文', self.output)

    def test_legacy_baseline_without_slug_keeps_body(self):
        """旧库没有 slug 列，详情缺失时仍保留同名词条的已知正文。"""
        baseline = self.root / 'legacy.db'
        with sqlite3.connect(baseline) as conn:
            self.addCleanup(conn.close)
            conn.execute('CREATE TABLE memes (title TEXT PRIMARY KEY, usage TEXT, origin TEXT)')
            conn.execute('INSERT INTO memes VALUES (?, ?, ?)', ('甲', '旧用法', '旧来源'))
        self.items([{'title': '甲', 'slug': 'jia', 'summary': '列表摘要甲'}])
        self.assertEqual(self.run_pack(baseline=baseline), 0, self.output)
        memes, _ = self.row('甲')
        self.assertEqual(memes['slug'], 'jia')
        self.assertEqual((memes['usage'], memes['origin']), ('旧用法', '旧来源'))

    def test_upstream_edited_entry_keeps_body_but_takes_new_summary(self):
        """站方这条改过：正文仍沿用基线（没详情），摘要/标签按本轮列表值。"""
        self.build_db(self.out, self.old_rows())
        self.items([{'title': '甲', 'slug': 'jia', 'summary': '列表新摘要', 'updated_at': '2025-05-05'}])
        self.assertEqual(self.run_pack(), 0, self.output)
        memes, _ = self.row('甲')
        self.assertEqual(memes['usage'], '旧用法')
        self.assertEqual(memes['summary'], '列表新摘要')

    def test_real_upstream_clear_is_not_resurrected(self):
        """详情在且正文清空：正文段按新值写空，绝不拿旧库正文顶回去。

        摘要仍是本轮列表自带的「列表摘要甲」——那是上游这次给的数据，不是旧库旧值；
        保护基线的前提是别把**旧库**的值塞回来，不是把本轮数据也一起丢掉。
        """
        self.build_db(self.out, self.old_rows())
        self.items([{'title': '甲', 'slug': 'jia', 'summary': '列表摘要甲', 'updated_at': '2024-01-01'}])
        self.detail('jia', {'title': '甲', 'content_html': '', 'summary': '', 'tags': []})
        self.assertEqual(self.run_pack(), 0, self.output)
        memes, extras = self.row('甲')
        self.assertEqual(memes['usage'], '')
        self.assertEqual(memes['origin'], '')
        self.assertEqual(memes['summary'], '列表摘要甲')
        self.assertEqual(memes['tags'], '')
        self.assertEqual(extras['bvid'], '')

    def test_recycled_tombstone_is_not_resurrected_from_baseline(self):
        """回收站里的词条不能靠基线正文复活。"""
        self.build_db(self.out, self.old_rows())
        self.tombstones(['甲'])
        self.items([{'title': '甲', 'slug': 'jia', 'summary': '列表摘要甲', 'updated_at': '2024-01-01'}])
        self.assertEqual(self.run_pack(), 0, self.output)
        memes, extras = self.row('甲')
        self.assertEqual(memes['usage'], '')
        self.assertEqual(memes['summary'], '列表摘要甲')
        self.assertEqual(extras['bvid'], '')
        self.assertIn('回收站墓碑', self.output)

    def test_changed_slug_does_not_carry_old_body_or_extras(self):
        """slug 变了说明是另一条词条：不能把旧正文/extras 挪过来窜标题。"""
        self.build_db(self.out, self.old_rows())
        self.items([{'title': '甲', 'slug': 'jia-new', 'summary': '列表摘要甲', 'updated_at': '2024-01-01'}])
        self.assertEqual(self.run_pack(), 0, self.output)
        memes, extras = self.row('甲')
        self.assertEqual(memes['usage'], '')
        self.assertEqual(memes['summary'], '列表摘要甲')
        self.assertEqual(extras['bvid'], '')

    def test_corrupt_explicit_baseline_is_ignored_not_faked(self):
        """显式基线坏了：只记一笔、照常出库，但不假装「已保住正文」。"""
        bad = self.root / 'broken.db'
        bad.write_bytes(b'NOT A SQLITE DATABASE -- KEEP FOR RECOVERY')
        self.items([{'title': '甲', 'slug': 'jia', 'summary': '列表摘要甲', 'updated_at': '2024-01-01'}])
        self.assertEqual(self.run_pack(baseline=bad), 0, self.output)
        memes, _ = self.row('甲')
        self.assertEqual(memes['usage'], '')
        self.assertEqual(memes['summary'], '列表摘要甲')
        self.assertIn('基线不可用', self.output)

    def test_new_entry_without_detail_keeps_list_summary(self):
        """全新词条没有历史正文：只剩列表摘要是合理结果，不算退化。"""
        self.build_db(self.out, self.old_rows())
        self.items([
            {'title': '甲', 'slug': 'jia', 'summary': '列表摘要甲', 'updated_at': '2024-01-01'},
            {'title': '乙', 'slug': 'yi', 'summary': '新词摘要', 'updated_at': '2026-01-01'},
        ])
        self.assertEqual(self.run_pack(), 0, self.output)
        memes, extras = self.row('乙')
        self.assertEqual(memes['usage'], '')
        self.assertEqual(memes['summary'], '新词摘要')
        self.assertEqual(extras['bvid'], '')
        kept, _ = self.row('甲')
        self.assertEqual(kept['usage'], '旧用法')

    def test_broken_primary_baseline_refuses_to_replace(self):
        """本次旧运行库读不出来：无法判断是否退化，宁可什么都不换。"""
        original = b'NOT A SQLITE DATABASE -- KEEP FOR RECOVERY'
        self.out.write_bytes(original)
        self.items([{'title': '甲', 'slug': 'jia', 'summary': '列表摘要甲'}])
        self.assertEqual(self.run_pack(), 2, self.output)
        self.assertEqual(self.out.read_bytes(), original)


if __name__ == '__main__':
    unittest.main()
