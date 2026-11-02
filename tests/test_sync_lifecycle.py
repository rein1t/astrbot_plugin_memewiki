"""Exercise extracted production subprocess lifecycle with disposable children."""
from __future__ import annotations

import ast
import asyncio
import os
from pathlib import Path
import subprocess
import sys
import types
import unittest
from unittest.mock import patch

SOURCE = Path(__file__).resolve().parents[1] / 'main.py'
NAMES = {'_run_sync_process', '_run_sync_process_blocking', 'terminate'}
tree = ast.parse(SOURCE.read_text(encoding='utf-8-sig'))
original = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'MemeWiki')
methods = [n for n in original.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in NAMES]
if {n.name for n in methods} != NAMES:
    raise AssertionError('Production methods changed; update extraction explicitly')
cls = ast.ClassDef(name='Lifecycle', bases=[], keywords=[], body=methods, decorator_list=[])
module = ast.fix_missing_locations(ast.Module(body=[cls], type_ignores=[]))
logger = types.SimpleNamespace(info=lambda *a, **kw: None, warning=lambda *a, **kw: None)
ns = {'asyncio': asyncio, 'subprocess': subprocess, 'logger': logger}
exec(compile(module, str(SOURCE), 'exec'), ns)
Lifecycle = ns['Lifecycle']


class SyncLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def instance(self):
        obj = Lifecycle()
        obj._sync_proc = None
        obj._sync_task = None
        obj._session = None
        return obj

    async def test_normal_child_exit_preserves_utf8_output_and_clears_handle(self):
        obj = self.instance()
        cmd = [sys.executable, '-c', "print('同步完成')"]
        rc, text = await obj._run_sync_process(cmd, dict(os.environ, PYTHONIOENCODING='utf-8'))
        self.assertEqual(rc, 0)
        self.assertIn('同步完成', text)
        self.assertIsNone(obj._sync_proc)

    async def test_nonzero_return_code_is_preserved(self):
        rc, _ = await self.instance()._run_sync_process(
            [sys.executable, '-c', 'raise SystemExit(7)'], dict(os.environ))
        self.assertEqual(rc, 7)

    async def test_unsupported_async_subprocess_uses_blocking_fallback(self):
        obj = self.instance()
        with patch.object(asyncio, 'create_subprocess_exec', side_effect=NotImplementedError):
            rc, text = await obj._run_sync_process(
                [sys.executable, '-c', "print('fallback')"], dict(os.environ))
        self.assertEqual(rc, 0)
        self.assertIn('fallback', text)

    async def test_terminate_kills_inflight_sync_child_before_discarding_handle(self):
        obj = self.instance()
        task = asyncio.create_task(obj._run_sync_process(
            [sys.executable, '-c', 'import time; time.sleep(60)'], dict(os.environ)))
        obj._sync_task = task
        proc = None
        try:
            async def wait_for_handle():
                while obj._sync_proc is None:
                    if task.done():
                        await task
                        self.fail('Child runner finished before handle was recorded')
                    await asyncio.sleep(0.01)
                return obj._sync_proc
            proc = await asyncio.wait_for(wait_for_handle(), timeout=5)
            await obj.terminate()
            self.assertIsNotNone(proc.returncode,
                'terminate() returned while test child is still alive: cancellation cleared _sync_proc before cleanup')
        finally:
            # Never leave test children behind, even when production cleanup fails.
            if proc is not None and proc.returncode is None:
                proc.kill()
                await asyncio.wait_for(proc.wait(), timeout=5)
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)


if __name__ == '__main__':
    unittest.main()
