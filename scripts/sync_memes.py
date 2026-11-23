"""把 cnmeme.wiki 公开词库同步到本地（增量）。

默认行为（增量）：
  1. 列表按 updated_at 倒序翻页，一旦整页都是「已见过且 updated_at 未变」的词条就停止；
     没翻到的老词条沿用上次 items.json，保证列表仍然完整。
  2. 详情只为「新增」和「updated_at 变更」的词条抓取，已缓存的直接复用。
  3. 已有但缺详情的词条（首轮冷启动/上次没抓完）继续排队补，可用 --limit 限制单次条数。

--full 时退回全量：完整翻完列表、删除列表里已消失的词条、不限制详情数量。
"""

from __future__ import annotations

import argparse
import contextlib
import http.client
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

# 独立脚本和插件主进程必须使用同一把跨进程锁/去重规范。
if str(Path(__file__).resolve().parent.parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from recycle_guard import RecycleBusy, detail_permit, read_tombstones, recycle_key
from scripts.pack_data import safe_count

API_BASE = "https://cnmeme.wiki/api/v1/public/memes"
UA = "AstrBot-memewiki/1.0 (+https://github.com/in1t1a1/astrbot_plugin_memewiki)"
PAGE_LIMIT = 30
DEFAULT_SLEEP = 0.35
MAX_RETRY = 3
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
DETAIL_FAILURE_LIMIT = 15
MAX_NAME_BYTES = 240   # ext4/xfs 单个文件名上限 255 字节，留点余量
PENDING_FILE = "pending_details.json"   # 详情抓取失败/没抓完的重试队列

# 时间预算：插件两个入口的外层硬超时是 3600 秒（main.SYNC_HARD_TIMEOUT）。
# 这里的是「协作截止」——抓取到点就停下、把没抓的留进重试队列，把剩余时间让给
# 重建词库；外层 3600 秒只是最后兜底（超了直接杀进程树、保留旧库）。
DEFAULT_BUDGET = 3000.0        # 列表 + 详情的协作预算（秒），可由 --budget 覆盖
BUDGET_MIN = 60.0
# 上限由外层硬超时反推：3600 - pack 540 - 收尾 20，再留 40 秒余量。
BUDGET_MAX = 3000.0
OUTER_TIMEOUT = 3600.0         # 与 main.SYNC_HARD_TIMEOUT 对齐，仅用于推算预留
BUILD_FLOOR = 30.0             # 剩余不足 30 秒就不启动 pack，直接保留旧库
PACK_TIMEOUT_MAX = 540.0       # 单次重建的上限，不随剩余预算反向放大
REQUEST_TIMEOUT = 20.0         # 单次 socket 操作上限（不是整个请求的总时限）
REQUEST_TIMEOUT_MIN = 1.0
MIN_USEFUL = 2.0               # 剩余预算低于此值不再发起新请求/重试
FINISH_MARGIN = 20.0           # 留给收尾（写索引、汇总日志）的余量
SUMMARY_MARKER = "SYNC_SUMMARY "   # 给插件面板解析的一行机器可读汇总


class Deadline:
    """单调时钟上的协作截止；remaining() 永不返回负数。

    origin 用来让「外层硬超时」和「内部抓取预算」共享同一个 monotonic 起点，
    这样 pack 预留（outer.remaining() 减去收尾余量）才是准的。
    """

    def __init__(self, seconds: float, origin: float | None = None):
        self.seconds = max(0.0, float(seconds))
        self.started = time.monotonic() if origin is None else float(origin)
        self.at = self.started + self.seconds

    def remaining(self) -> float:
        return max(0.0, self.at - time.monotonic())

    def expired(self) -> bool:
        return self.remaining() <= MIN_USEFUL

    def extend(self, seconds: float) -> "Deadline":
        """返回一个「以同一 monotonic 起点、截止后移」的新视图（不改原对象）。"""
        other = Deadline(0.0)
        other.started = self.started
        other.seconds = self.seconds + max(0.0, float(seconds))
        other.at = other.started + other.seconds
        return other


def _backoff(wait: float, deadline: Deadline | None) -> float:
    """退避时把睡眠夹进剩余预算；返回 0 表示「预算不够，别等了」。"""
    if deadline is None:
        return max(0.0, wait)
    room = deadline.remaining() - MIN_USEFUL
    if room <= 0:
        return 0.0
    return min(max(0.0, wait), room)


def _emit_summary(**fields) -> None:
    """机器可读的一行汇总，插件按前缀解析成面板上的「本轮增量/尚余详情」。"""
    payload = {"ok": True}
    payload.update(fields)
    print(SUMMARY_MARKER + json.dumps(payload, ensure_ascii=False), flush=True)


def _fs_path(path) -> str:
    r"""Windows 长路径加 `\\?\` 前缀；POSIX 原样返回。

    详情文件名是 slug 的 percent-encoding，中文一字占 9 个字符，长 slug 很容易把
    绝对路径顶过 MAX_PATH(260)，1.7.3 下这类词条读写都会失败。
    """
    text = str(path)
    if os.name != "nt" or len(text) < 200 or text.startswith("\\\\?\\"):
        return text
    full = os.path.abspath(text)
    if full.startswith("\\\\"):
        return "\\\\?\\UNC\\" + full[2:]
    return "\\\\?\\" + full


def _replace_with_retry(src, dst, tries: int = 40, delay: float = 0.15) -> None:
    """原子替换，并容忍 Windows 的「文件被占用」。

    POSIX 上 `os.replace` 对「目标文件正被读」是安全的；Windows 上同一操作会抛
    `PermissionError: [WinError 32] 另一个程序正在使用此文件`。插件与同步脚本会同时
    碰同一份词库/缓存，所以统一重试，避免 Windows 上偶发「换库失败」。
    """
    src_s, dst_s = _fs_path(src), _fs_path(dst)
    dst = Path(dst)
    last: Exception | None = None
    for attempt in range(tries):
        try:
            os.replace(src_s, dst_s)
            return
        except PermissionError as exc:  # Windows 文件占用
            last = exc
            if attempt == 5:
                log(f"  文件被占用，正在重试替换：{dst}（最多 {tries} 次）")
            time.sleep(delay)
    if last is None:  # -O 下 assert 会被剥掉，不能靠它兜底
        raise OSError(f"替换文件失败：{dst}")
    raise last


@contextlib.contextmanager
def _staged_text(path: Path, text: str):
    """写入并 fsync 同目录唯一临时文件；详情仅在原子替换时加回收锁。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", dir=_fs_path(path.parent),
                                         prefix=".mw-sync-", suffix=".tmp", delete=False) as fh:
            tmp = fh.name
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        yield tmp
    finally:
        if tmp is not None:
            with contextlib.suppress(OSError):
                os.unlink(_fs_path(tmp))


def _write_text(path: Path, text: str) -> None:
    with _staged_text(path, text) as tmp:
        _replace_with_retry(tmp, path)


def _retry_after(value: str | None, default: float = 5.0) -> float:
    """解析 Retry-After：秒数或 HTTP-date（1.7.3 直接 int()，遇见日期就抛 ValueError）。"""
    if not value:
        return default
    text = str(value).strip()
    try:
        return max(0.0, float(text))
    except (TypeError, ValueError):
        pass
    try:
        stamp = parsedate_to_datetime(text)
        if stamp is None:
            return default
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return max(0.0, (stamp - datetime.now(timezone.utc)).total_seconds())
    except Exception:  # noqa: BLE001
        return default


def log(msg: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


def _timeout_for(deadline: Deadline | None, base: float = REQUEST_TIMEOUT) -> float:
    """单次 socket 操作超时：既不超 base，也不超剩余预算。

    注意这**不是**整个请求的总时限——服务端慢速分块时每次 recv 都重新计时，
    真正的总时限由协作 Deadline + 插件外层硬超时共同保证。
    """
    if deadline is None:
        return max(REQUEST_TIMEOUT_MIN, float(base))
    room = deadline.remaining()
    if room <= MIN_USEFUL:
        return 0.0
    return max(REQUEST_TIMEOUT_MIN, min(float(base), room))


def api_get(url: str, timeout: float = REQUEST_TIMEOUT) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(MAX_RESPONSE_BYTES + 1)
    if len(raw) > MAX_RESPONSE_BYTES:
        raise ValueError("站方响应超过 16 MiB 大小限制")
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("站方响应不是 JSON 对象")
    return data


def api_get_retry(url: str, what: str, permit=None, deadline: Deadline | None = None, *,
                  on_attempt=None) -> dict | None:
    """在预算内重试；on_attempt 记录请求是否临时失败，返回真则停止重试。"""
    for attempt in range(MAX_RETRY):
        if deadline is not None and deadline.expired():
            log(f"  时间预算已用完，本次不再请求（{what}）")
            return None
        timeout = _timeout_for(deadline)
        if timeout <= 0:
            log(f"  时间预算已用完，本次不再请求（{what}）")
            return None
        if permit is not None:
            try:
                with permit() as allowed:
                    if not allowed:
                        return None
            except (RecycleBusy, sqlite3.Error, OSError) as exc:
                log(f"  回收站守卫未放行，保留旧缓存（{what}）：{exc}")
                return None
        try:
            data = api_get(url, timeout=timeout)
        except urllib.error.HTTPError as exc:
            transient = exc.code == 429 or exc.code >= 500
            if on_attempt is not None and on_attempt(transient):
                return None
            if exc.code == 429:
                # 服务端可能给 HTTP-date，也可能给一个离谱的大数；都夹到 2 分钟以内，
                # 再夹进剩余预算——预算不够就放弃，别把时间耗在退避上。
                wait = min(120.0, _retry_after(exc.headers.get("Retry-After") if exc.headers else None, 5.0))
                wait = _backoff(wait, deadline)
                if wait <= 0:
                    log(f"  429 限流，但剩余时间不足以退避，本次放弃（{what}）")
                    return None
                log(f"  429 限流，等 {wait:.0f}s（{what}）")
                time.sleep(wait)
                continue
            if 400 <= exc.code < 500:
                log(f"  HTTP {exc.code}（{what}）")
                return None
            # 5xx 是服务端临时故障，值得重试；1.7.3 一律当失败直接放弃。
            wait = _backoff(2 + attempt * 2, deadline)
            if wait <= 0:
                log(f"  HTTP {exc.code}，剩余时间不足以退避，本次放弃（{what}）")
                return None
            log(f"  HTTP {exc.code}，退避后重试（{what}）")
            time.sleep(wait)
            continue
        except (OSError, http.client.HTTPException, ValueError) as exc:
            log(f"  请求失败：{type(exc).__name__} {exc}（{what}）")
            if on_attempt is not None and on_attempt(True):
                return None
            wait = _backoff(1 + attempt, deadline)
            if wait <= 0:
                return None
            time.sleep(wait)
        else:
            if on_attempt is not None:
                on_attempt(False)
            return data
    return None


def load_prev_items(data_dir: Path) -> tuple[list[dict], bool]:
    """上次的列表与冷启动完成状态；状态和数据从同一个原子文件读取。"""
    path = data_dir / "items.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        if not isinstance(data, dict) or not isinstance(data.get("items"), list):
            raise ValueError("旧列表格式错误")
        items = [it for it in data["items"] if _valid_list_item(it)]
        # 旧版本没写完成标记，无法区分全量与截断冷启；升级后须补一次全量列表。
        return items, data.get("incomplete") is not False or len(items) != len(data["items"])
    except FileNotFoundError:
        return [], True
    except (OSError, ValueError) as exc:
        log(f"旧列表不可用（{type(exc).__name__}），本次走全量")
        return [], True


def _valid_list_item(item) -> bool:
    return isinstance(item, dict) and all(
        isinstance(item.get(key), str) and item[key].strip() for key in ("title", "slug")
    )


def _updated_at(item: dict) -> str:
    return str(item.get("updated_at") or "")


def fetch_list(
    sleep: float,
    prev: list[dict],
    incremental: bool,
    max_pages: int = 0,
    deadline: Deadline | None = None,
) -> tuple[list[dict], dict]:
    """翻列表页。incremental=True 时遇到「整页都没更新」就提前停。

    返回 (fetched_items, stats)；stats 里 stopped_early 表示是否提前停止，
    complete 表示列表是否「翻到底且没有为省时间提前收工」，
    budget 表示这次是不是被时间预算截断的。时间预算用完时返回已翻到的部分
    （调用方会 merge_prev 补上没翻到的老词条），但只要一条都没翻到就返回空，
    让调用方保留旧数据。
    """
    seen = {str(it.get("slug")): _updated_at(it) for it in prev}
    fetched: list[dict] = []
    got: set[str] = set()
    new_count = changed = unchanged = 0
    offset = 0
    pages = 0
    clean_pages = 0
    stopped_early = False
    budget_stopped = False

    while True:
        if deadline is not None and deadline.expired():
            log(f"列表时间预算已用完（已取 {len(fetched)} 条），剩余列表沿用旧缓存")
            budget_stopped = True
            break
        data = api_get_retry(
            f"{API_BASE}?limit={PAGE_LIMIT}&offset={offset}", f"list@{offset}", deadline=deadline
        )
        if data is None:
            if deadline is not None and deadline.expired():
                log(f"列表时间预算已用完（已取 {len(fetched)} 条），剩余列表沿用旧缓存")
                budget_stopped = True
                break
            log(f"列表在 offset={offset} 中断，本次结果作废")
            return [], {}
        if (not isinstance(data, dict) or not isinstance(data.get("items"), list)
                or not isinstance(data.get("has_more"), bool) or not all(map(_valid_list_item, data["items"]))):
            log(f"列表在 offset={offset} 返回异常结构，本次结果作废")
            return [], {}
        batch = data["items"]
        if not batch:
            if data["has_more"]:
                log(f"列表在 offset={offset} 提前返回空页，本次结果作废")
                return [], {}
            break
        pages += 1
        offset += len(batch)

        page_unchanged = 0
        for it in batch:
            slug = str(it.get("slug") or "")
            # 翻页过程中列表会变（新梗不断插到前面），同一条可能在两页里各出现一次。
            # 1.7.3 不去重，items.json 里就会出现重复条目，title→slug 也会被覆盖。
            if slug and slug in got:
                continue
            if slug:
                got.add(slug)
            fetched.append(it)
            old = seen.get(slug)
            if old is None:
                new_count += 1
            elif old != _updated_at(it):
                changed += 1
            else:
                unchanged += 1
                page_unchanged += 1

        if pages % 20 == 0:
            log(f"列表进度 {len(fetched)} 条")

        if not data["has_more"]:
            break
        full_page = len(batch) >= PAGE_LIMIT
        clean_pages = clean_pages + 1 if (full_page and page_unchanged == len(batch)) else 0
        if incremental and clean_pages >= 1:
            stopped_early = True
            break
        if max_pages and pages >= max_pages:
            log(f"到达本次翻页上限 {max_pages} 页，剩余列表沿用旧缓存")
            stopped_early = True
            break
        if sleep > 0:
            wait = _backoff(sleep, deadline)
            if wait <= 0:
                log(f"列表时间预算已用完（已取 {len(fetched)} 条），剩余列表沿用旧缓存")
                budget_stopped = True
                break
            time.sleep(wait)

    if budget_stopped and not fetched:
        log("列表翻页未取到任何词条（时间预算不足），本次结果作废")
        return [], {}

    stats = {
        "pages": pages,
        "stopped_early": stopped_early,
        "budget": budget_stopped,
        "complete": not stopped_early and not budget_stopped,
        "new": new_count,
        "changed": changed,
        "unchanged": unchanged,
        "fetched": len(fetched),
    }
    log(
        f"列表翻页 {pages} 页：{len(fetched)} 条（新增 {new_count}、变更 {changed}、未变 {unchanged}）"
        + ("，已达本次翻页上限" if stopped_early else ("，已按时间预算停止" if budget_stopped else "，已翻到底"))
    )
    return fetched, stats


def merge_prev(fetched: list[dict], prev: list[dict]) -> list[dict]:
    """把「没翻到」的老词条接在后面，保持 updated_at 倒序、slug 去重。"""
    seen = {str(it.get("slug")) for it in fetched}
    merged = list(fetched)
    merged.extend(it for it in prev if str(it.get("slug")) not in seen)
    merged.sort(key=_updated_at, reverse=True)
    return merged


def _index_titles(items: list[dict]) -> dict[str, str]:
    titles: dict[str, str] = {}
    for it in items:
        if _valid_list_item(it):
            titles.setdefault(it["title"].strip(), it["slug"].strip())
    return titles


def write_index(data_dir: Path, items: list[dict], *, incomplete: bool = False) -> dict[str, str]:
    items = sorted(items, key=_updated_at, reverse=True)
    titles = _index_titles(items)
    detail_dir = data_dir / "details"
    cached = len(list(detail_dir.glob("*.json"))) if detail_dir.is_dir() else 0
    built_at = time.strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "built_at": built_at,
        "count": len(titles),
        "details_cached": cached,
        "incomplete": incomplete,
        "source": API_BASE,
        "titles": titles,
    }
    out = data_dir / "index.json"
    _write_text(out, json.dumps(payload, ensure_ascii=False))

    # pack_data.py 读 items.json（列表快照），必须一起落盘，否则重建 SQLite 会失败
    items_out = data_dir / "items.json"
    _write_text(
        items_out,
        json.dumps({"built_at": built_at, "count": len(items), "incomplete": incomplete, "items": items},
                   ensure_ascii=False),
    )

    log(
        f"索引已写入 {out}（{len(titles)} 条，详情缓存 {cached} 条，{out.stat().st_size // 1024} KB）"
        f" + items.json（{items_out.stat().st_size // 1024} KB）"
    )
    return titles


def _load_pending(data_dir: Path) -> set[str]:
    """上次没抓到/没抓完、仍需重试的 slug；队列文件坏了就当空。"""
    path = data_dir / PENDING_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return set()
    except Exception as exc:  # noqa: BLE001
        log(f"待抓详情队列不可用（{type(exc).__name__}），本次忽略")
        return set()
    slugs = data.get("slugs") if isinstance(data, dict) else None
    return {s for s in slugs if isinstance(s, str) and s} if isinstance(slugs, list) else set()


def _save_pending(data_dir: Path, slugs: set[str]) -> None:
    """把还没成功的重试队列落盘；空集合时删除文件。"""
    path = data_dir / PENDING_FILE
    if not slugs:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(_fs_path(path))
        return
    _write_text(path, json.dumps({"slugs": sorted(slugs)}, ensure_ascii=False))


def _archive_stamp(archive_path: Path) -> tuple:
    """SQLite 可能先写 WAL；两者未变时，请求前快检不用反复开库。"""
    def stamp(path: Path):
        try:
            info = path.stat()
        except FileNotFoundError:
            return None
        return info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns

    return stamp(archive_path), stamp(archive_path.with_name(archive_path.name + "-wal"))


def _detail_name(slug: str) -> str | None:
    """slug → 详情文件名；整句当 slug 的极端词条会超过文件名上限，直接跳过缓存。"""
    name = urllib.parse.quote(slug, safe="") + ".json"
    if len(name.encode("utf-8")) > MAX_NAME_BYTES:
        return None
    return name


class DetailRun:
    """一轮详情抓取的分项账本：真实待抓、本轮成功、明确跳过、还没解决的各记各的。

    total 是真实待抓条数，已经排除回收站命中、slug 超长这类永远抓不了的；
    skipped 单独记它们，绝不拿来和 total 相减去「抵消」真实的待抓。上一版把它们全塞进
    一个 resolved 集合，才会出现「limit 截断还剩 5 条」却报 pending=0 的假完成。
    """

    __slots__ = ("total", "ok", "failed", "skipped", "stopped", "done", "settled", "unresolved")

    def __init__(self) -> None:
        self.total = 0        # 真实待抓条数（本轮该抓的全部，含没轮到的）
        self.ok = 0           # 本轮真正写成功
        self.failed = 0       # 请求失败/写盘失败，留在续抓队列
        self.skipped = 0      # 明确跳过、以后也不用再抓（回收站/slug 超长/途中被删）
        self.stopped = 0      # 被 --limit 或时间预算挡下，留在续抓队列
        self.done: set[str] = set()        # 写成功的 slug
        self.settled: set[str] = set()     # 了结的 slug（含永久跳过），即老的 resolved
        self.unresolved: set[str] = set()  # 还没抓到、下一轮要继续的 slug

    def __iter__(self):
        # 兼容老的二元组解包：total, resolved = fetch_details(...)。
        return iter((self.total, self.settled))

    @property
    def pending(self) -> int:
        return len(self.unresolved)


def as_detail_run(value) -> DetailRun:
    """把 fetch_details 的返回值（或测试塞进来的二元组）统一压成 DetailRun。"""
    if isinstance(value, DetailRun):
        return value
    total, resolved = value
    run = DetailRun()
    run.total = int(total or 0)
    run.settled = set(resolved or ())
    return run


def fetch_details(data_dir: Path, titles: dict[str, str], sleep: float, limit: int = 0,
                  refresh: set[str] | None = None, deadline: Deadline | None = None,
                  stop_at: Deadline | None = None) -> DetailRun:
    """抓详情。只抓「缺缓存」和「updated_at 变更 / 上次没抓成」的词条；成功后原子覆盖。

    返回 DetailRun：total 真实待抓、ok 本轮成功、skipped 永久跳过、failed 失败、
    stopped 被 limit/预算挡下，unresolved 就是下一轮还要抓的集合（含失败与被挡下的）。
    冷启动与新增词条同样计入 total —— 它们的详情缓存本来就没有，正是最该抓的一批。

    deadline/stop_at 是协作截止：到点就停止抓取、未抓的留在重试队列里，
    把剩余时间让给重建词库。停下来的词条**不算已了结**，下一轮自动续抓。
    """
    archive_path = data_dir / "search_archive.db"
    detail_dir = data_dir / "details"
    detail_dir.mkdir(parents=True, exist_ok=True)
    refresh = refresh or set()
    run = DetailRun()

    saved_stamp = None
    tombstones: set[str] | None = None

    def current_tombstones() -> set[str]:
        nonlocal saved_stamp, tombstones
        stamp = _archive_stamp(archive_path)
        if stamp == saved_stamp and tombstones is not None:
            return tombstones
        keys = read_tombstones(archive_path)
        saved_stamp = stamp if _archive_stamp(archive_path) == stamp else None
        tombstones = keys
        return keys

    try:
        current_tombstones()
    except (sqlite3.Error, OSError) as exc:
        log(f"无法读取回收站墓碑，暂停详情同步并保留待抓队列：{exc}")

    pending: list[tuple[str, str, Path]] = []
    too_long = 0
    for title, slug in titles.items():
        if tombstones is not None and not tombstones.isdisjoint((recycle_key(title), recycle_key(slug))):
            run.settled.add(slug)
            run.skipped += 1
            continue
        name = _detail_name(slug)
        if name is None:
            too_long += 1
            run.settled.add(slug)
            run.skipped += 1
            continue
        path = detail_dir / name
        # 不删旧缓存；确认详情新值和墓碑状态后再替换。
        if slug in refresh or not os.path.exists(_fs_path(path)):
            pending.append((title, slug, path))

    run.total = total = len(pending)
    run.unresolved = {slug for _, slug, _ in pending}
    if too_long:
        log(f"跳过 {too_long} 条 slug 过长（文件名超限）的词条")
    if not total:
        log("详情已是最新，无需抓取")
        return run
    if tombstones is None:
        run.stopped = total
        return run
    todo = pending[:limit] if limit > 0 else pending
    log(f"待抓详情 {total} 条" + (f"，本次抓 {len(todo)} 条（上限 {limit}）" if len(todo) < total else ""))

    failures = handled = 0  # 按实际请求计数；成功或非临时 HTTP 错误重置熔断计数。

    def on_attempt(transient_failure: bool) -> bool:
        nonlocal failures
        failures = failures + 1 if transient_failure else 0
        return failures >= DETAIL_FAILURE_LIMIT

    request_deadline = stop_at or deadline
    for idx, (title, slug, path) in enumerate(todo, 1):
        if request_deadline is not None and request_deadline.expired():
            log(f"详情时间预算已用完，本次剩余 {len(todo) - idx + 1} 条留到下次（增量队列）")
            break
        handled += 1
        url = API_BASE + "/" + urllib.parse.quote(slug, safe="")
        keys = (recycle_key(title), recycle_key(slug))
        deleted = False
        def request_permit():
            nonlocal deleted
            # 每次实际发请求前无锁复核；新响应磁盘提交前再以短锁严格重读。
            deleted = not current_tombstones().isdisjoint(keys)
            return contextlib.nullcontext(not deleted)

        data = api_get_retry(url, slug[:40], permit=request_permit, deadline=request_deadline, on_attempt=on_attempt)
        item = data.get("item") if isinstance(data, dict) else None
        if not deleted and isinstance(item, dict) and item:
            try:
                with _staged_text(path, json.dumps(data, ensure_ascii=False)) as tmp:
                    # Windows 文件占用退避必须在锁外，重试换盘时再拿锁复核。
                    for attempt in range(3):
                        try:
                            with detail_permit(archive_path, title, slug) as allowed:
                                if allowed:
                                    os.replace(_fs_path(tmp), _fs_path(path))
                                else:
                                    deleted = True
                            break
                        except PermissionError:
                            if attempt == 2:
                                raise
                            time.sleep(0.05)
            except (UnicodeError, OSError, RecycleBusy, sqlite3.Error) as exc:
                run.failed += 1
                log(f"  写盘失败（{type(exc).__name__}）：{slug[:30]}")
            else:
                if not deleted:
                    run.ok += 1
                    run.done.add(slug)
                    run.settled.add(slug)
                    run.unresolved.discard(slug)
        elif not deleted:
            run.failed += 1
        if deleted:
            run.settled.add(slug)
            run.unresolved.discard(slug)
            run.skipped += 1
        if idx % 100 == 0 or idx == len(todo):
            log(f"详情进度 {idx}/{len(todo)}  成功 {run.ok} 失败 {run.failed}")
        if failures >= DETAIL_FAILURE_LIMIT:
            log(f"详情连续 {failures} 次请求失败，提前停止；待抓详情留到下次（增量队列）")
            break
        wait = _backoff(sleep, request_deadline)
        if wait > 0 and idx < len(todo):
            time.sleep(wait)
    run.stopped = total - handled
    return run


def main() -> int:
    parser = argparse.ArgumentParser(description="同步 cnmeme.wiki 词库到本地（默认增量）")
    parser.add_argument("--data-dir", default=str(Path(__file__).resolve().parent.parent / "data"))
    parser.add_argument("--sleep", type=float, default=DEFAULT_SLEEP)
    parser.add_argument("--list-only", action="store_true", help="只更新索引，不抓详情")
    parser.add_argument("--limit", type=int, default=0, help="本次最多抓多少条详情（0 = 全部）")
    parser.add_argument("--reuse-items", action="store_true", help="复用 data-dir 里已有的 items.json，不重新拉列表")
    parser.add_argument("--full", action="store_true", help="全量：完整翻列表、清理已下架词条、不限详情条数")
    parser.add_argument("--max-pages", type=int, default=0, help="增量模式下最多翻多少页（0 = 不限制）")
    parser.add_argument(
        "--budget",
        type=float,
        default=DEFAULT_BUDGET,
        help=(
            f"列表+详情的协作时间预算（秒），夹在 {BUDGET_MIN:.0f}–{BUDGET_MAX:.0f} 之间。"
            "到点就停止抓取、把没抓的留进重试队列，剩余时间用来重建词库"
        ),
    )
    args = parser.parse_args()

    budget = min(BUDGET_MAX, max(BUDGET_MIN, float(args.budget)))
    if abs(budget - float(args.budget)) > 0.5:
        log(f"时间预算 {args.budget:.0f}s 超出允许范围，按 {budget:.0f}s 执行")
    # 外层硬超时与内部抓取预算共享同一 monotonic 起点，pack 预留才是准的。
    outer = Deadline(OUTER_TIMEOUT)
    crawl = Deadline(budget, origin=outer.started)
    log(f"本次时间预算：抓取 {budget:.0f}s，其余留给重建词库与收尾（外层上限 {OUTER_TIMEOUT:.0f}s）")

    data_dir = Path(args.data_dir).expanduser()
    data_dir.mkdir(parents=True, exist_ok=True)
    log(f"数据目录：{data_dir}")
    # 1.7.3 的默认值是「插件安装目录/data」，但 AstrBot 跑起来读的是
    # data/plugin_data/astrbot_plugin_memewiki/，不带 --data-dir 手动同步等于写进
    # 一个插件永远不会读的目录（README 里还正好是这么教的）。这里至少喊一声。
    if data_dir.resolve() == (Path(__file__).resolve().parent.parent / "data").resolve():
        log("注意：没有传 --data-dir，正在用插件安装目录下的 data/。")
        log("      AstrBot 运行时读的是 AstrBot/data/plugin_data/astrbot_plugin_memewiki/；")
        log("      给运行中的机器人同步词库请加 --data-dir 指向那里（README「手动同步」一节）。")

    prev, incomplete = load_prev_items(data_dir)
    incremental = not args.full and bool(prev) and not incomplete
    if args.full:
        log(f"全量模式：完整翻列表，已有列表 {len(prev)} 条")
    elif incremental:
        log(f"增量模式：已有列表 {len(prev)} 条，遇到未变的整页即停止")
    elif prev:
        log(f"旧列表未翻到底（已有 {len(prev)} 条），本次不在未变页早退")
    else:
        log("没有旧列表，本次按全量处理")

    allow_shrink = False
    old_titles = _index_titles(prev)
    if args.reuse_items and prev:
        items = prev
        log(f"复用已有列表：{len(items)} 条")
        stats: dict = {}
    else:
        items, stats = fetch_list(args.sleep, prev, incremental, args.max_pages, crawl)
        if not stats or (not items and stats.get("complete") is not True):
            log("没取到完整列表，保留现有数据并退出")
            return 1
        list_complete = stats.get("complete") is True
        allow_shrink = args.full and list_complete
        # 仅完整的显式全量可以移除旧词；冷启补完/升级补标记仍是默认增量语义。
        if prev and (not args.full or not list_complete):
            items = merge_prev(items, prev)
            log(f"合并旧列表后共 {len(items)} 条")
        incomplete = incomplete and not list_complete
    items = sorted(items, key=_updated_at, reverse=True)
    titles = _index_titles(items)
    if not safe_count(len(titles), len(old_titles), allow_shrink=allow_shrink):
        log(f"新列表仅 {len(titles)} 条，少于已有 {len(old_titles)} 条；超过缩水护栏，拒绝覆盖")
        return 2
    if not titles:
        log("没有可用词条，保留现有数据并退出")
        return 1

    # 先记重抓账再提交新的 updated_at，即便仅翻列表或中途崩溃，脏缓存也能重试。
    prev_map = {it["slug"].strip(): _updated_at(it) for it in prev}
    live_slugs = set(titles.values())
    changed = {it["slug"].strip() for it in items if it["slug"].strip() in live_slugs
               and it["slug"].strip() in prev_map and prev_map[it["slug"].strip()] != _updated_at(it)}
    old_pending = _load_pending(data_dir)
    refresh = changed | (old_pending & live_slugs)
    if refresh:
        log(f"需刷新详情 {len(refresh)} 条（updated_at 变更 {len(changed)} 条，仍在列表的旧待抓 {len(old_pending & live_slugs)} 条）")
    # 此时不先裁掉旧队列中的 slug：如果接下来的索引替换失败，旧索引仍需要它们。
    _save_pending(data_dir, old_pending | refresh)
    if args.list_only:
        write_index(data_dir, items, incomplete=incomplete)
        _save_pending(data_dir, refresh)
        _emit_summary(
            list_pages=int(stats.get("pages") or 0),
            list_fetched=int(stats.get("fetched") or 0),
            new=int(stats.get("new") or 0),
            changed=int(stats.get("changed") or 0),
            list_complete=bool(stats.get("complete", False)),
            budget=int(round(budget)),
            detail_pending=len(refresh),
            detail_total=len(refresh),
            pack="list-only",
            complete=bool(stats.get("complete", False)) and not refresh,
        )
        return 0
    run = as_detail_run(fetch_details(
        data_dir, titles, args.sleep, args.limit, refresh, crawl, crawl
    ))
    write_index(data_dir, items, incomplete=incomplete)
    # 成功替换索引后，才裁掉已成功/已下架/已回收或无法缓存的 slug。
    _save_pending(data_dir, run.unresolved)
    left = run.pending
    if left:
        log(f"还剩 {left} 条详情未抓，下次继续（增量队列）")

    # 重建 SQLite（插件优先读它）。这里的时间来自「外层硬超时剩余 - 收尾余量」，
    # 和抓取预算共享同一个 monotonic 起点，不会因为两次独立计时而超支。
    packs = {
        "list_pages": int(stats.get("pages") or 0),
        "list_fetched": int(stats.get("fetched") or 0),
        "new": int(stats.get("new") or 0),
        "changed": int(stats.get("changed") or 0),
        "list_complete": bool(stats.get("complete", False)),
        "budget": int(round(budget)),
        "crawl_left": int(crawl.remaining()),
        "detail_pending": left,
        "detail_total": run.total,
        "detail_ok": run.ok,
        "detail_skipped": run.skipped,
        "detail_failed": run.failed,
    }
    pack = Path(__file__).with_name("pack_data.py")
    if not pack.exists():
        # 1.7.3 是静默跳过：同步「成功」了，但插件读的库根本没更新。
        log(f"错误：找不到 {pack}，无法重建 memes.db")
        _emit_summary(**packs, ok=False, pack="missing", complete=False, reason="找不到 pack_data.py")
        return 4

    room = outer.remaining() - FINISH_MARGIN
    if room <= BUILD_FLOOR:
        # 时间不够重建：保留旧库（旧库仍然是可用的），把本轮算作部分完成。
        log(
            f"剩余时间不足（{max(0.0, room):.0f}s < {BUILD_FLOOR:.0f}s），跳过重建，旧 memes.db 已保留"
        )
        _emit_summary(
            **packs,
            ok=False,
            pack="skipped",
            complete=False,
            reason=f"剩余时间不足 {BUILD_FLOOR:.0f} 秒，本次未重建词库，旧库继续可用",
        )
        return 5

    # pack 自己的上限恒为 PACK_TIMEOUT_MAX，只会因剩余时间更少而缩短，不会被放大。
    pack_timeout = min(PACK_TIMEOUT_MAX, room)
    log(f"重建 SQLite 词库…（上限 {pack_timeout:.0f}s）")
    try:
        # 6000+ 条全量重建在慢盘上要几分钟，1.7.3 没有超时，卡死就永远挂着。
        cmd = [sys.executable, "-B", "-X", "utf8", str(pack), "--source", str(data_dir),
               "--out", str(data_dir / "memes.db")]
        if allow_shrink:
            cmd.append("--allow-shrink")
        proc = subprocess.run(
            cmd,
            timeout=pack_timeout,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            # 子进程默认按控制台代码页输出（Windows 是 cp936），父进程按 utf-8 解码
            # 会变成乱码；这里把两边都钉死成 utf-8。
            env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        )
        rc = proc.returncode
        for line in (proc.stdout or "").splitlines():
            log(f"  pack| {line}")
        for line in (proc.stderr or "").splitlines():
            log(f"  pack! {line}")
    except subprocess.TimeoutExpired:
        log(f"错误：pack_data 超过 {pack_timeout:.0f} 秒未完成，旧 memes.db 已保留")
        _emit_summary(**packs, ok=False, pack="timeout", complete=False, reason="重建词库超时，旧库继续可用")
        return 3
    if rc != 0:
        log(f"错误：pack_data 退出码 {rc}，旧 memes.db 已保留")
        _emit_summary(
            **packs, ok=False, pack="failed", complete=False, reason=f"重建词库失败（rc={rc}），旧库继续可用"
        )
        return rc

    complete = bool(packs["list_complete"]) and not left
    _emit_summary(**packs, pack="ok", complete=complete)
    if complete:
        log("同步完成")
    else:
        log(
            f"本轮同步完成（列表 {'已翻到底' if packs['list_complete'] else '未翻到底'}，"
            f"详情尚余 {left} 条待下轮续抓）"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
