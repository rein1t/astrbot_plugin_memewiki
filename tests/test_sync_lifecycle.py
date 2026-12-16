"""Exercise extracted production subprocess lifecycle with disposable children."""
from __future__ import annotations

import ast
import asyncio
import contextlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest.mock import patch

SOURCE = Path(__file__).resolve().parents[1] / 'main.py'
EXECUTED = {
    '_run_sync_process',
    '_run_sync_process_blocking',
    '_kill_sync_tree',
    '_track_sync_handle',
    '_untrack_sync_handle',
    '_reap_sync_procs',
    'terminate',
}
tree = ast.parse(SOURCE.read_text(encoding='utf-8-sig'))
original = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'MemeWiki')
methods = [n for n in original.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in EXECUTED]
if {n.name for n in methods} != EXECUTED:
    raise AssertionError('Production methods changed; update extraction explicitly')
cls = ast.ClassDef(name='Lifecycle', bases=[], keywords=[], body=methods, decorator_list=[])
module = ast.fix_missing_locations(ast.Module(body=[cls], type_ignores=[]))
logger = types.SimpleNamespace(info=lambda *a, **kw: None, warning=lambda *a, **kw: None)
# 生产代码引用的模块级常量（超时阈值与提示文案）从 main.py 原样取，不在测试里另写一份。
# 只取被抽出的方法实际引用到的名字，避免把整个常量区（含 Path 等依赖）拖进来。
referenced = {
    node.id for method in methods for node in ast.walk(method)
    if isinstance(node, ast.Name) and isinstance(node.id, str) and node.id.isupper()
}
CONSTANTS = [
    node for node in tree.body
    if isinstance(node, ast.Assign)
    and all(isinstance(t, ast.Name) for t in node.targets)
    and all(isinstance(t.id, str) and t.id.isupper() for t in node.targets)
    and node.targets[0].id in referenced
]
ns = {'asyncio': asyncio, 'subprocess': subprocess, 'contextlib': contextlib, 'logger': logger}
exec(compile(ast.fix_missing_locations(ast.Module(body=CONSTANTS, type_ignores=[])), str(SOURCE), 'exec'), ns)
exec(compile(module, str(SOURCE), 'exec'), ns)
Lifecycle = ns['Lifecycle']


# 子进程脚本：自己再起一个孙进程（模拟 sync_memes.py -> pack_data.py），
# 把孙进程 pid 写进文件，然后自己长睡。用来验证收树是否真的收干净。
CHILD_WITH_GRANDCHILD = (
    "import subprocess,sys,time\n"
    "g=subprocess.Popen([sys.executable, '-B','-c','import time;time.sleep(120)'])\n"
    "open(sys.argv[1],'w').write(str(g.pid))\n"
    "time.sleep(120)\n"
)


def pid_alive_posix(pid: int, *, proc_root: str = "/proc", kill=None) -> bool:
    """POSIX 存活判定：kill(pid, 0) 成功后再排除 Linux 僵尸进程。

    Linux 容器里被 SIGKILL 杀死的孤儿孙进程在 PID 1 回收前会处于 Z（僵尸）态，
    kill(pid, 0) 仍然成功；这里读 /proc/<pid>/stat 的状态字母，Z/X/x 都不是活进程。
    proc_root / kill 可注入，便于在非 Linux 上验证 /proc 文本解析逻辑。
    """
    if not pid:
        return False
    if kill is None:
        kill = os.kill
    try:
        kill(pid, 0)
    except OSError:
        return False
    try:
        stat = Path(proc_root, str(pid), "stat").read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return True
    rparen = stat.rfind(")")
    if rparen != -1:
        state = stat[rparen + 1:].strip().split(" ", 1)[0]
        if state in ("Z", "X", "x"):
            return False
    return True


def pid_alive(pid: int) -> bool:
    """进程还活着吗（跨平台，不依赖 psutil；Linux 排除已退出的僵尸进程）。"""
    if not pid:
        return False
    if os.name == 'nt':
        done = subprocess.run(
            ['tasklist', '/FI', 'PID eq %d' % pid, '/NH'],
            capture_output=True, text=True, timeout=30,
        )
        return str(pid) in (done.stdout or '')
    return pid_alive_posix(pid)


def wait_pid_dead(pid: int, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not pid_alive(pid):
            return True
        time.sleep(0.1)
    return not pid_alive(pid)


def kill_pid(pid: int) -> None:
    """测试兜底清理，绝不留脏进程。"""
    if not pid:
        return
    if os.name == 'nt':
        subprocess.run(['taskkill', '/F', '/T', '/PID', str(pid)],
                       capture_output=True, timeout=30)
    else:
        try:
            os.kill(pid, 9)
        except OSError:
            pass


def read_pidfile(path: Path) -> int:
    try:
        text = path.read_text(encoding='utf-8').strip()
    except OSError:
        return 0
    try:
        return int(text)
    except ValueError:
        return 0


class SyncLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def instance(self):
        obj = Lifecycle()
        obj._sync_proc = None
        obj._sync_procs = []
        obj._sync_gen = 0
        obj._sync_task = None
        obj._session = None
        return obj

    async def test_normal_child_exit_preserves_utf8_output_and_clears_handle(self):
        obj = self.instance()
        cmd = [sys.executable, '-B', '-c', "print('同步完成')"]
        rc, text = await obj._run_sync_process(cmd, dict(os.environ, PYTHONIOENCODING='utf-8'))
        self.assertEqual(rc, 0)
        self.assertIn('同步完成', text)
        self.assertIsNone(obj._sync_proc)

    async def test_nonzero_return_code_is_preserved(self):
        rc, _ = await self.instance()._run_sync_process(
            [sys.executable, '-B', '-c', 'raise SystemExit(7)'], dict(os.environ))
        self.assertEqual(rc, 7)

    async def test_unsupported_async_subprocess_uses_blocking_fallback(self):
        obj = self.instance()
        with patch.object(asyncio, 'create_subprocess_exec', side_effect=NotImplementedError):
            rc, text = await obj._run_sync_process(
                [sys.executable, '-B', '-c', "print('fallback')"], dict(os.environ))
        self.assertEqual(rc, 0)
        self.assertIn('fallback', text)

    async def test_terminate_kills_inflight_sync_child_before_discarding_handle(self):
        obj = self.instance()
        task = asyncio.create_task(obj._run_sync_process(
            [sys.executable, '-B', '-c', 'import time; time.sleep(60)'], dict(os.environ)))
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

    async def _read_grandchild_pid(self, path: Path, timeout: float = 20.0) -> int:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            pid = read_pidfile(path)
            if pid:
                return pid
            await asyncio.sleep(0.05)
        return 0

    async def test_cancel_in_thread_fallback_reaps_the_grandchild_too(self):
        """线程退路里取消外层协程，sync 自己起的 pack 孙进程也必须被收干净。"""
        obj = self.instance()
        pidfile = Path(self.id().replace('.', '_') + '_cancel.pid')
        pidfile = Path(tempfile.gettempdir()) / pidfile
        task = asyncio.create_task(obj._run_sync_process(
            [sys.executable, '-B', '-c', CHILD_WITH_GRANDCHILD, str(pidfile)], dict(os.environ)))
        obj._sync_task = task
        grandchild = 0
        try:
            with patch.object(asyncio, 'create_subprocess_exec', side_effect=NotImplementedError):
                grandchild = await self._read_grandchild_pid(pidfile)
                self.assertTrue(grandchild, 'blocking fallback never started the child process')
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            self.assertTrue(wait_pid_dead(grandchild),
                'cancelling the thread fallback left the grandchild alive (no process-tree reap)')
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            kill_pid(grandchild)
            try:
                pidfile.unlink()
            except OSError:
                pass

    async def test_terminate_reaps_thread_fallback_subtree(self):
        """terminate() 在线程退路下也要按进程树收割，不能只看 _sync_proc。"""
        obj = self.instance()
        pidfile = Path(tempfile.gettempdir()) / (self.id().replace('.', '_') + '_term.pid')
        task = asyncio.create_task(obj._run_sync_process(
            [sys.executable, '-B', '-c', CHILD_WITH_GRANDCHILD, str(pidfile)], dict(os.environ)))
        obj._sync_task = task
        grandchild = 0
        try:
            with patch.object(asyncio, 'create_subprocess_exec', side_effect=NotImplementedError):
                grandchild = await self._read_grandchild_pid(pidfile)
                self.assertTrue(grandchild, 'blocking fallback never started the child process')
                await asyncio.wait_for(obj.terminate(), timeout=30)
            self.assertTrue(wait_pid_dead(grandchild),
                'terminate() returned while the thread-fallback grandchild was still alive')
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            kill_pid(grandchild)
            try:
                pidfile.unlink()
            except OSError:
                pass

    async def test_stale_generation_child_kills_itself_before_communicate(self):
        """取消已发出后才出生的子进程必须自己收树，不能变成失控的孤儿。"""
        obj = self.instance()
        pidfile = Path(tempfile.gettempdir()) / (self.id().replace('.', '_') + '_stale.pid')
        obj._sync_gen = 7
        rc, text = await asyncio.to_thread(
            obj._run_sync_process_blocking,
            [sys.executable, '-B', '-c', CHILD_WITH_GRANDCHILD, str(pidfile)],
            dict(os.environ), 0)
        grandchild = read_pidfile(pidfile)
        try:
            self.assertEqual(rc, -1)
            self.assertEqual(text, '')
            self.assertEqual(obj._sync_procs, [],
                'stale handle stayed registered; a later terminate() would have nothing to reap')
            self.assertIsNone(obj._sync_proc)
            if grandchild:
                self.assertTrue(wait_pid_dead(grandchild),
                    'stale-generation child was left running after cancellation was already requested')
        finally:
            kill_pid(grandchild)
            try:
                pidfile.unlink()
            except OSError:
                pass

    async def test_kill_tree_reaps_descendants_of_already_exited_handle(self):
        """句柄自己已经退出也不能当收树完成：它的子孙还得追回来。

        2026-11-16 实测的残留就是这条：taskkill /T 先枚举再杀，枚举之后才出生的孙
        进程脱树继续跑，而二次调用 _kill_sync_tree 时外层 returncode 早已非 None。
        """
        obj = self.instance()
        pidfile = Path(tempfile.gettempdir()) / (self.id().replace(".", "_") + "_exited.pid")
        try:
            pidfile.unlink()
        except OSError:
            pass
        # 外层起完孙进程、写下 pid 就退出，模拟「句柄已死、树还没收干净」。
        child = (
            "import subprocess,sys,time\n"
            "g=subprocess.Popen([sys.executable, '-B','-c','import time;time.sleep(120)'])\n"
            "open(sys.argv[1],'w').write(str(g.pid))\n"
            "time.sleep(0.05)\n"
        )
        proc = subprocess.Popen(
            [sys.executable, '-B', "-c", child, str(pidfile)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            env=dict(os.environ, PYTHONIOENCODING="utf-8"),
            start_new_session=(os.name != "nt"),
        )
        grandchild = 0
        try:
            await self._read_grandchild_pid(pidfile)
            grandchild = read_pidfile(pidfile)
            self.assertTrue(grandchild, "child never started the grandchild")
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline and proc.poll() is None:
                time.sleep(0.05)
            self.assertIsNotNone(proc.returncode, "outer child did not exit; scenario not reproduced")
            self.assertTrue(pid_alive(grandchild), "grandchild should still be alive before the reap")
            await asyncio.to_thread(obj._kill_sync_tree, proc)
            self.assertTrue(wait_pid_dead(grandchild),
                "already-exited handle skipped the reap, so the grandchild kept running")
        finally:
            kill_pid(grandchild)
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
            try:
                pidfile.unlink()
            except OSError:
                pass

    async def test_hard_timeout_reaps_tree_and_reports_timeout(self):
        """硬超时返回之后，子进程和它起的孙进程都不能还在跑。"""
        obj = self.instance()
        pidfile = Path(tempfile.gettempdir()) / (self.id().replace(".", "_") + "_timeout.pid")
        try:
            pidfile.unlink()
        except OSError:
            pass
        grandchild = 0
        try:
            with patch.dict(obj._run_sync_process.__func__.__globals__, {"SYNC_HARD_TIMEOUT": 2.0}):
                with self.assertRaises(TimeoutError) as caught:
                    await asyncio.wait_for(
                        obj._run_sync_process(
                            [sys.executable, '-B', "-c", CHILD_WITH_GRANDCHILD, str(pidfile)],
                            dict(os.environ, PYTHONIOENCODING="utf-8")),
                        timeout=60)
            self.assertIn("已强制结束", str(caught.exception))
            grandchild = read_pidfile(pidfile)
            self.assertTrue(grandchild, "child never started the grandchild")
            self.assertTrue(wait_pid_dead(grandchild),
                "hard timeout returned while the grandchild of the sync child was still alive")
            self.assertEqual(obj._sync_procs, [])
            self.assertIsNone(obj._sync_proc)
        finally:
            kill_pid(grandchild)
            try:
                pidfile.unlink()
            except OSError:
                pass

class PidAliveZombieTests(unittest.TestCase):
    """P7：用注入的 /proc 文本验证僵尸进程排除（本机 Windows，未在真实 Linux 跑）。"""

    @staticmethod
    def _stat(root: str, pid: int, text: str) -> None:
        folder = Path(root) / str(pid)
        folder.mkdir()
        (folder / "stat").write_text(text, encoding="utf-8")

    def test_linux_zombie_and_dead_states_are_not_alive(self):
        with tempfile.TemporaryDirectory(prefix="mw-proc-") as root:
            noop = lambda _pid, _sig: None
            # Z（僵尸）：os.kill(pid, 0) 仍成功，但 /proc/<pid>/stat 已标 Z。
            self._stat(root, 4242, "4242 (python) Z 1 4242 4242 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 1 0 0\n")
            self.assertFalse(pid_alive_posix(4242, proc_root=root, kill=noop))
            # X/x（已死）：同样排除；进程名里带空格与括号也要按最后一个 ')' 切状态。
            self._stat(root, 4243, "4243 (my (odd) child) X 1 0 0\n")
            self.assertFalse(pid_alive_posix(4243, proc_root=root, kill=noop))
            self._stat(root, 4244, "4244 (python) S 1 4244 4244 0 -1 0 0\n")
            self.assertTrue(pid_alive_posix(4244, proc_root=root, kill=noop))

    def test_kill_failure_missing_proc_and_empty_pid(self):
        with tempfile.TemporaryDirectory(prefix="mw-proc-") as root:
            noop = lambda _pid, _sig: None
            # kill(pid, 0) 成功但 /proc 读不到（非 Linux/权限不足）：保守当作存活。
            self.assertTrue(pid_alive_posix(99999, proc_root=root, kill=noop))
            # kill 抛 OSError（ESRCH）：哪怕 /proc 残留状态也判死。
            def gone(_pid, _sig):
                raise ProcessLookupError
            self._stat(root, 4245, "4245 (python) S 1 0 0\n")
            self.assertFalse(pid_alive_posix(4245, proc_root=root, kill=gone))
            # 空 pid 不触碰 kill。
            calls = []
            self.assertFalse(pid_alive_posix(0, proc_root=root, kill=lambda p, s: calls.append(p)))
            self.assertEqual(calls, [])

    def test_current_process_is_alive_through_public_helper(self):
        self.assertTrue(pid_alive(os.getpid()))
        self.assertFalse(pid_alive(0))


if __name__ == '__main__':
    unittest.main()
