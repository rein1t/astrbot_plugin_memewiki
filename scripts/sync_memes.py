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


def api_get(url: str, timeout: int = 20) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def api_get_retry(url: str, what: str, permit=None) -> dict | None:
    for attempt in range(MAX_RETRY):
        try:
            with permit() if permit is not None else contextlib.nullcontext(True) as allowed:
                return api_get(url) if allowed else None
        except (RecycleBusy, sqlite3.Error) as exc:
            log(f"  回收站守卫未放行，保留旧缓存（{what}）：{exc}")
            return None
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                # 服务端可能给 HTTP-date，也可能给一个离谱的大数；都夹到 2 分钟以内。
                wait = min(120.0, _retry_after(exc.headers.get("Retry-After"), 5.0))
                log(f"  429 限流，等 {wait:.0f}s（{what}）")
                time.sleep(wait)
                continue
            if 400 <= exc.code < 500:
                log(f"  HTTP {exc.code}（{what}）")
                return None
            # 5xx 是服务端临时故障，值得重试；1.7.3 一律当失败直接放弃。
            log(f"  HTTP {exc.code}，退避后重试（{what}）")
            time.sleep(2 + attempt * 2)
            continue
        except Exception as exc:  # noqa: BLE001
            log(f"  请求失败：{type(exc).__name__} {exc}（{what}）")
            time.sleep(1 + attempt)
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


def fetch_list(sleep: float, prev: list[dict], incremental: bool, max_pages: int = 0) -> tuple[list[dict], dict]:
    """翻列表页。incremental=True 时遇到「整页都没更新」就提前停。

    返回 (fetched_items, stats)；stats 里 stopped_early 表示是否提前停止。
    """
    seen = {str(it.get("slug")): _updated_at(it) for it in prev}
    fetched: list[dict] = []
    got: set[str] = set()
    new_count = changed = unchanged = 0
    offset = 0
    pages = 0
    clean_pages = 0
    stopped_early = False

    while True:
        data = api_get_retry(f"{API_BASE}?limit={PAGE_LIMIT}&offset={offset}", f"list@{offset}")
        if not data:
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
        time.sleep(sleep)

    stats = {
        "pages": pages,
        "stopped_early": stopped_early,
        "new": new_count,
        "changed": changed,
        "unchanged": unchanged,
        "fetched": len(fetched),
    }
    log(
        f"列表翻页 {pages} 页：{len(fetched)} 条（新增 {new_count}、变更 {changed}、未变 {unchanged}）"
        + ("，已提前停止" if stopped_early else "，已翻到底")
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


def fetch_details(data_dir: Path, titles: dict[str, str], sleep: float, limit: int = 0,
                  refresh: set[str] | None = None) -> tuple[int, set[str]]:
    """抓详情。只抓「缺缓存」和「updated_at 变更 / 上次没抓成」的词条；成功后原子覆盖。

    返回 (待抓总数（含本次因 limit 没抓的）, 本次已了结、不用再重试的 slug 集合)。
    文件名超限的词条永远抓不了，也算「已了结」，免得重试队列里越积越多。
    """
    archive_path = data_dir / "search_archive.db"
    detail_dir = data_dir / "details"
    detail_dir.mkdir(parents=True, exist_ok=True)
    refresh = refresh or set()
    resolved: set[str] = set()

    pending: list[tuple[str, str]] = []
    too_long = 0
    for title, slug in titles.items():
        if recycled_in_db(archive_path, (title, slug)):
            resolved.add(slug)
            continue
        name = _detail_name(slug)
        if name is None:
            too_long += 1
            resolved.add(slug)
            continue
        path = detail_dir / name
        # 1.7.3 是「先 unlink 旧缓存，再排队」：中途被打断/断网时，本来完好的缓存已经
        # 删掉了，下次全量重抓；抓失败的那条更是永久丢内容。改成只标记「需要刷新」，
        # 抓成功后再原子覆盖。
        if slug in refresh or not os.path.exists(_fs_path(path)):
            pending.append((title, slug))

    total = len(pending)
    if too_long:
        log(f"跳过 {too_long} 条 slug 过长（文件名超限）的词条")
    if not total:
        log("详情已是最新，无需抓取")
        return 0, resolved
    todo = pending[:limit] if limit else pending
    log(f"待抓详情 {total} 条" + (f"，本次抓 {len(todo)} 条（上限 {limit}）" if limit and len(todo) < total else ""))

    ok = fail = 0
    for idx, (title, slug) in enumerate(todo, 1):
        url = API_BASE + "/" + urllib.parse.quote(slug, safe="")
        permit = lambda: detail_permit(archive_path, title, slug)
        data = api_get_retry(url, slug[:40], permit=permit)
        if not data or not data.get("item"):
            fail += 1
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
                        resolved.add(slug)
                        continue
                    _write_text(detail_dir / name, json.dumps(data, ensure_ascii=False))
                    ok += 1
                    resolved.add(slug)
            except (OSError, RecycleBusy, sqlite3.Error) as exc:
                fail += 1
                log(f"  写盘失败（{type(exc).__name__}）：{slug[:30]}")
        if idx % 100 == 0 or idx == len(todo):
            log(f"详情进度 {idx}/{len(todo)}  成功 {ok} 失败 {fail}")
        time.sleep(sleep)
    return total, resolved


def main() -> int:
    parser = argparse.ArgumentParser(description="同步 cnmeme.wiki 词库到本地（默认增量）")
    parser.add_argument("--data-dir", default=str(Path(__file__).resolve().parent.parent / "data"))
    parser.add_argument("--sleep", type=float, default=DEFAULT_SLEEP)
    parser.add_argument("--list-only", action="store_true", help="只更新索引，不抓详情")
    parser.add_argument("--limit", type=int, default=0, help="本次最多抓多少条详情（0 = 全部）")
    parser.add_argument("--reuse-items", action="store_true", help="复用 data-dir 里已有的 items.json，不重新拉列表")
    parser.add_argument("--full", action="store_true", help="全量：完整翻列表、清理已下架词条、不限详情条数")
    parser.add_argument("--max-pages", type=int, default=0, help="增量模式下最多翻多少页（0 = 不限制）")
    args = parser.parse_args()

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
        items, stats = fetch_list(args.sleep, prev, incremental, args.max_pages)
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
    remaining, resolved = fetch_details(data_dir, titles, args.sleep, args.limit, refresh)
    _save_pending(data_dir, refresh - resolved)
    if remaining and args.limit and remaining > args.limit:
        log(f"还剩 {remaining - args.limit} 条详情未抓，下次继续（增量队列）")
    write_index(data_dir, items)

    # 重建 SQLite（插件优先读它）
    pack = Path(__file__).with_name("pack_data.py")
    if pack.exists():
        log("重建 SQLite 词库…")
        try:
            # 6000+ 条全量重建在慢盘上要几分钟，1.7.3 没有超时，卡死就永远挂着。
            proc = subprocess.run(
                [sys.executable, str(pack), "--source", str(data_dir), "--out", str(data_dir / "memes.db")],
                timeout=540,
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
            log("错误：pack_data 超过 540 秒未完成，旧 memes.db 已保留")
            return 3
        if rc != 0:
            log(f"错误：pack_data 退出码 {rc}，旧 memes.db 已保留")
            return rc
    else:
        # 1.7.3 是静默跳过：同步「成功」了，但插件读的库根本没更新。
        log(f"错误：找不到 {pack}，无法重建 memes.db")
        return 4

    log("同步完成")
    return 0


if __name__ == "__main__":
    sys.exit(main())
