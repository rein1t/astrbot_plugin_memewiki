"""档案删除与同步短写入共用的轻量跨进程守卫。"""
from __future__ import annotations

import contextlib
import os
import sqlite3
import time
import unicodedata
from pathlib import Path


class RecycleBusy(ValueError):
    pass


def _alnum(text: str) -> str:
    return "".join(c for c in text if c.isalnum())


def recycle_key(value: str) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).casefold().strip()
    alnum = _alnum(text)
    if not alnum:
        return "".join(text.split())
    # 单字重复（66/666/6666、哈哈/哈哈哈）各自是不同的词，不折成同一键。
    if len(alnum) >= 4 and alnum != alnum[0] * len(alnum):
        for width in range(2, len(alnum) // 2 + 1):
            if len(alnum) % width == 0 and alnum == alnum[:width] * (len(alnum) // width):
                return alnum[:width]
    return alnum


@contextlib.contextmanager
def recycle_lock(archive_path: Path, *, retries: int = 5, delay: float = 0.05):
    """短退避的跨进程排他锁；只包本地复核及提交，绝不包网络等待。"""
    lock_path = Path(str(archive_path) + ".recycle.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "a+b") as handle:
        if handle.seek(0, os.SEEK_END) == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        for attempt in range(max(0, retries) + 1):
            try:
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if attempt >= retries:
                    raise RecycleBusy("词库详情同步正在进行或另一删除尚未完成，本次未删除，请稍后重试。") from exc
                time.sleep(delay)
        try:
            yield
        finally:
            handle.seek(0)
            if os.name == "nt":
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _read_tombstones(conn: sqlite3.Connection) -> set[str]:
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('archive_recycle', 'archive_recycle_keys')"
    )}
    keys: set[str] = set()
    if "archive_recycle" in tables:
        # 旧归一化没有为纯符号标题写键；原始回收记录仍然可靠。
        keys.update(recycle_key(term) for (term,) in conn.execute("SELECT term FROM archive_recycle"))
    if "archive_recycle_keys" in tables:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(archive_recycle_keys)")}
        term_col = "term" if "term" in columns else "NULL"
        for key, term in conn.execute(f"SELECT key, {term_col} FROM archive_recycle_keys"):
            key = recycle_key(key)
            source = recycle_key(term)
            keys.add(source)
            # 可确认的旧单字折叠键（如 6 → 666）不再误封另一个词。
            # 未知原形的别名键仍保留：历史表没有记录其原始别名。
            if len(key) == 1 and len(source) > 1 and source == key * len(source):
                continue
            keys.add(key)
    keys.discard("")
    return keys


def read_tombstones(archive_path: Path, *, conn: sqlite3.Connection | None = None) -> set[str]:
    """严格读取墓碑快照；库不存在/旧库无表视为空，读失败则让调用方保守处理。"""
    if conn is not None:
        return _read_tombstones(conn)
    path = Path(archive_path)
    try:
        path.stat()
    except FileNotFoundError:
        return set()
    with contextlib.closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.05)) as db:
        db.execute("BEGIN")  # 两张墓碑表来自同一个 SQLite 读快照。
        return _read_tombstones(db)


def recycled_in_db(archive_path: Path, values) -> bool:
    """兼容布尔预检。墓碑无法读取时按可能已回收处理，不放行远程 I/O。"""
    keys = {recycle_key(value) for value in values} - {""}
    if not keys:
        return False
    try:
        return not keys.isdisjoint(read_tombstones(archive_path))
    except (sqlite3.Error, OSError):
        return True


@contextlib.contextmanager
def detail_permit(archive_path: Path, title: str, slug: str):
    with recycle_lock(archive_path):
        # 读失败与已回收不同：调用方须保留待重试队列，而不是永久了结。
        keys = {recycle_key(title), recycle_key(slug)} - {""}
        yield keys.isdisjoint(read_tombstones(archive_path))
