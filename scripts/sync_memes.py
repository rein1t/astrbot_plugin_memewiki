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
import sqlite3
import json
import os
import subprocess
import sys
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
from recycle_guard import RecycleBusy, detail_permit, recycled_in_db

API_BASE = "https://cnmeme.wiki/api/v1/public/memes"
UA = "AstrBot-memewiki/1.0 (+https://github.com/in1t1a1/astrbot_plugin_memewiki)"
PAGE_LIMIT = 30
DEFAULT_SLEEP = 0.35
MAX_RETRY = 3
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


def _write_text(path, text: str) -> None:
    """UTF-8 + LF 原子写：先写同目录 .tmp，再替换。

    1.7.3 的 index.json / items.json 也是 `tmp.write_text(...)` 后直接 replace，看起来
    原子，但 write_text 不 fsync——断电时可能换上去一个空文件。详情缓存则是连 tmp 都
    没有，直接覆盖写（见 fetch_details）。
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        with open(_fs_path(tmp), "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        _replace_with_retry(tmp, path)
    except BaseException:
        try:
            os.unlink(_fs_path(tmp))
        except OSError:
            pass
        raise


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
        return json.loads(resp.read().decode("utf-8"))


def api_get_retry(url: str, what: str, permit=None, deadline: Deadline | None = None) -> dict | None:
    """带重试的单次请求。deadline 控制「还剩多少时间可用」：预算不够就不再重试。"""
    for attempt in range(MAX_RETRY):
        if deadline is not None and deadline.expired():
            log(f"  时间预算已用完，本次不再请求（{what}）")
            return None
        timeout = _timeout_for(deadline)
        if timeout <= 0:
            log(f"  时间预算已用完，本次不再请求（{what}）")
            return None
        try:
            with permit() if permit is not None else contextlib.nullcontext(True) as allowed:
                return api_get(url, timeout=timeout) if allowed else None
        except (RecycleBusy, sqlite3.Error) as exc:
            log(f"  回收站守卫未放行，保留旧缓存（{what}）：{exc}")
            return None
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                # 服务端可能给 HTTP-date，也可能给一个离谱的大数；都夹到 2 分钟以内，
                # 再夹进剩余预算——预算不够就放弃，别把时间耗在退避上。
                wait = min(120.0, _retry_after(exc.headers.get("Retry-After"), 5.0))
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
        except Exception as exc:  # noqa: BLE001
            wait = _backoff(1 + attempt, deadline)
            log(f"  请求失败：{type(exc).__name__} {exc}（{what}）")
            if wait <= 0:
                return None
            time.sleep(wait)
    return None


def load_prev_items(data_dir: Path) -> list[dict]:
    """上次的列表快照；坏了就当没有（退回全量）。"""
    path = data_dir / "items.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        items = data.get("items") or []
        return [it for it in items if isinstance(it, dict) and it.get("slug")]
    except FileNotFoundError:
        return []
    except Exception as exc:  # noqa: BLE001
        log(f"旧列表不可用（{type(exc).__name__}），本次走全量")
        return []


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
        if not data:
            if deadline is not None and deadline.expired():
                log(f"列表时间预算已用完（已取 {len(fetched)} 条），剩余列表沿用旧缓存")
                budget_stopped = True
                break
            log(f"列表在 offset={offset} 中断，本次结果作废")
            return [], {}
        batch = data.get("items") or []
        if not batch:
            if data.get("has_more"):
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

        full_page = len(batch) >= PAGE_LIMIT
        clean_pages = clean_pages + 1 if (full_page and page_unchanged == len(batch)) else 0
        if incremental and clean_pages >= 1:
            stopped_early = True
            break
        if max_pages and pages >= max_pages:
            log(f"到达本次翻页上限 {max_pages} 页，剩余列表沿用旧缓存")
            stopped_early = True
            break
        if not data.get("has_more"):
            break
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


def write_index(data_dir: Path, items: list[dict]) -> dict[str, str]:
    titles: dict[str, str] = {}
    for it in items:
        title = (it.get("title") or "").strip()
        slug = it.get("slug") or ""
        if title and slug and title not in titles:
            titles[title] = slug

    detail_dir = data_dir / "details"
    cached = len(list(detail_dir.glob("*.json"))) if detail_dir.is_dir() else 0
    built_at = time.strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "built_at": built_at,
        "count": len(titles),
        "details_cached": cached,
        "source": API_BASE,
        "titles": titles,
    }
    out = data_dir / "index.json"
    _write_text(out, json.dumps(payload, ensure_ascii=False))

    # pack_data.py 读 items.json（列表快照），必须一起落盘，否则重建 SQLite 会失败
    items_out = data_dir / "items.json"
    _write_text(
        items_out,
        json.dumps({"built_at": built_at, "count": len(items), "items": items}, ensure_ascii=False),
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
    return {str(s) for s in slugs or [] if s}


def _save_pending(data_dir: Path, slugs: set[str]) -> None:
    """把还没成功的重试队列落盘；空集合时删除文件。"""
    path = data_dir / PENDING_FILE
    if not slugs:
        try:
            os.unlink(_fs_path(path))
        except OSError:
            pass
        return
    _write_text(path, json.dumps({"slugs": sorted(slugs)}, ensure_ascii=False))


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

    pending: list[tuple[str, str]] = []
    too_long = 0
    for title, slug in titles.items():
        if recycled_in_db(archive_path, (title, slug)):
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
        # 1.7.3 是「先 unlink 旧缓存，再排队」：中途被打断/断网时，本来完好的缓存已经
        # 删掉了，下次全量重抓；抓失败的那条更是永久丢内容。改成只标记「需要刷新」，
        # 抓成功后再原子覆盖。
        if slug in refresh or not os.path.exists(_fs_path(path)):
            pending.append((title, slug))

    total = len(pending)
    run.total = total
    run.unresolved = {slug for _, slug in pending}
    if too_long:
        log(f"跳过 {too_long} 条 slug 过长（文件名超限）的词条")
    if not total:
        log("详情已是最新，无需抓取")
        return run
    todo = pending[:limit] if limit else pending
    log(f"待抓详情 {total} 条" + (f"，本次抓 {len(todo)} 条（上限 {limit}）" if limit and len(todo) < total else ""))

    ok = fail = 0
    stopped_early = 0
    for idx, (title, slug) in enumerate(todo, 1):
        if deadline is not None and deadline.expired():
            stopped_early = len(todo) - idx + 1
            run.stopped += stopped_early
            log(f"详情时间预算已用完，本次剩余 {stopped_early} 条留到下次（增量队列）")
            break
        url = API_BASE + "/" + urllib.parse.quote(slug, safe="")
        permit = lambda: detail_permit(archive_path, title, slug)
        data = api_get_retry(url, slug[:40], permit=permit, deadline=stop_at or deadline)
        if not data or not data.get("item"):
            fail += 1
            run.failed += 1
        else:
            name = _detail_name(slug)
            try:
                if name is None:
                    raise OSError("文件名超限")
                # 1.7.3 直接 write_text 覆盖：写到一半被杀会留下半截 JSON，而 pack_data
                # 会把解析失败当成「这条没详情」，词条内容就静默丢了。
                # 请求后再次持锁复查；删除已提交时绝不把在途结果写入详情。
                with permit() as allowed:
                    if not allowed:
                        # 请求途中被删除：结果丢弃，这条算明确了结，不再续抓。
                        run.settled.add(slug)
                        run.unresolved.discard(slug)
                        run.skipped += 1
                        continue
                    _write_text(detail_dir / name, json.dumps(data, ensure_ascii=False))
                    ok += 1
                    run.ok += 1
                    run.done.add(slug)
                    run.settled.add(slug)
                    run.unresolved.discard(slug)
            except (OSError, RecycleBusy, sqlite3.Error) as exc:
                fail += 1
                run.failed += 1
                log(f"  写盘失败（{type(exc).__name__}）：{slug[:30]}")
        if idx % 100 == 0 or idx == len(todo):
            log(f"详情进度 {idx}/{len(todo)}  成功 {ok} 失败 {fail}")
        wait = _backoff(sleep, deadline)
        if wait <= 0:
            continue
        time.sleep(wait)
    # 被 limit 挡下的那些从头到尾没进循环，slug 仍在 unresolved 里。
    run.stopped += max(0, len(pending) - len(todo))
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

    prev = load_prev_items(data_dir)
    incremental = (not args.full) and bool(prev) and (not args.reuse_items)
    if args.full:
        log(f"全量模式：完整翻列表，已有列表 {len(prev)} 条")
    elif prev:
        log(f"增量模式：已有列表 {len(prev)} 条，遇到未变的整页即停止")
    else:
        log("没有旧列表，本次按全量处理")

    if args.reuse_items and prev:
        items = prev
        log(f"复用已有列表：{len(items)} 条")
        stats: dict = {}
    else:
        items, stats = fetch_list(args.sleep, prev, incremental, args.max_pages, crawl)
        if not items:
            log("没取到完整列表，保留现有数据并退出")
            return 1
        if incremental and prev:
            items = merge_prev(items, prev)
            log(f"合并旧列表后共 {len(items)} 条")
        if prev and len(items) < len(prev):
            log(f"新列表仅 {len(items)} 条，少于已有 {len(prev)} 条；疑似 API 截断，拒绝覆盖")
            return 2

    titles = write_index(data_dir, items)
    if args.list_only:
        _emit_summary(
            list_pages=int(stats.get("pages") or 0),
            list_fetched=int(stats.get("fetched") or 0),
            new=int(stats.get("new") or 0),
            changed=int(stats.get("changed") or 0),
            list_complete=bool(stats.get("complete", False)),
            budget=int(round(budget)),
            detail_pending=0,
            detail_total=0,
            pack="list-only",
            complete=bool(stats.get("complete", False)),
        )
        return 0

    # updated_at 变过的词条要重新抓详情；上次抓失败/没抓完的也并进重试队列，
    # 否则新的 updated_at 已被 write_index 落盘，下一轮就再也看不出「该重抓」。
    prev_map = {str(it.get("slug")): _updated_at(it) for it in prev}
    changed = {
        str(it.get("slug"))
        for it in items
        if str(it.get("slug")) in prev_map and prev_map[str(it.get("slug"))] != _updated_at(it)
    }
    pending = _load_pending(data_dir) & set(titles.values())
    refresh = changed | pending
    if refresh:
        log(f"需刷新详情 {len(refresh)} 条（updated_at 已变更 {len(changed)} 条，上次待重试 {len(pending)} 条）")
        _save_pending(data_dir, refresh)
    run = as_detail_run(fetch_details(
        data_dir, titles, args.sleep, args.limit, refresh, crawl, crawl
    ))
    # 待续抓队列以这一轮的真实未解决集合为准：冷启动/新增缺缓存也会进来，
    # 旧队列里已下架/进回收站的 slug 因为不在 titles 里自然被剔掉，不会被复活。
    _save_pending(data_dir, run.unresolved)
    left = run.pending
    if left:
        log(f"还剩 {left} 条详情未抓，下次继续（增量队列）")
    write_index(data_dir, items)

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
        proc = subprocess.run(
            [sys.executable, str(pack), "--source", str(data_dir), "--out", str(data_dir / "memes.db")],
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
