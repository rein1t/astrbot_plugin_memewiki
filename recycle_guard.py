"""档案删除与同步详情请求共用的轻量跨进程守卫。"""
from __future__ import annotations
import contextlib
import os
import sqlite3
import unicodedata
from pathlib import Path

class RecycleBusy(ValueError):
    pass

def recycle_key(value: str) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    text = "".join(c for c in text if c.isalnum())
    for width in range(1, len(text) // 2 + 1):
        if len(text) % width == 0 and text == text[:width] * (len(text) // width):
            return text[:width]
    return text

@contextlib.contextmanager
def recycle_lock(archive_path: Path):
    """非阻塞文件锁；网络等待不占 SQLite 写锁，删除冲突时明确失败供重试。"""
    lock_path = Path(str(archive_path) + ".recycle.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "a+b") as handle:
        if handle.seek(0, os.SEEK_END) == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (OSError, BlockingIOError) as exc:
            raise RecycleBusy("词库详情同步正在进行或另一删除尚未完成，本次未删除，请稍后重试。") from exc
        try:
            yield
        finally:
            handle.seek(0)
            if os.name == "nt":
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

def recycled_in_db(archive_path: Path, values) -> bool:
    """只读已存在的墓碑；旧数据库没有回收表时兼容，不创建/迁移词库。"""
    archive_path = Path(archive_path)
    if not archive_path.exists():
        return False
    keys = {recycle_key(value) for value in values} - {""}
    with contextlib.closing(sqlite3.connect(archive_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='archive_recycle_keys'").fetchone():
            return False
        return any(conn.execute("SELECT 1 FROM archive_recycle_keys WHERE key=?", (key,)).fetchone() for key in keys)

@contextlib.contextmanager
def detail_permit(archive_path: Path, title: str, slug: str):
    with recycle_lock(archive_path):
        yield not recycled_in_db(archive_path, (title, slug))
