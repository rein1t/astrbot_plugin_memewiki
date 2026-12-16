"""社区统计：榜单缓冲、年度数据、词条前缀树与统计刷新。"""

from __future__ import annotations

import contextlib
import re
import sqlite3
import threading
import unicodedata
from datetime import datetime
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from astrbot.api.event import AstrMessageEvent


def _metrics_snapshot(plugin, day: str, *, logger) -> dict[str, int]:
    out: dict[str, int] = {}
    with plugin._ranking_db_lock():
        conn = None
        try:
            conn = plugin._community()
            for row in conn.execute(
                "SELECT key, value FROM metric_daily WHERE day = ?", (day,)
            ).fetchall():
                out[str(row["key"])] = int(row["value"] or 0)
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[memewiki] 读取指标失败: {exc}")
        finally:
            if conn is not None:
                conn.close()
        with plugin._ranking_lock():
            pending = plugin._metrics.copy()
    for (when, key), value in pending.items():
        if when == day:
            out[key] = out.get(key, 0) + value
    return out


def _metrics_trend(plugin, days: int, *, day_str, logger, time) -> list[dict]:
    days = max(1, min(int(days or 7), 90))
    now = time.time()
    start = day_str(now - (days - 1) * 86400)
    agg: dict[str, dict[str, int]] = {}
    with plugin._ranking_db_lock():
        conn = None
        try:
            conn = plugin._community()
            for row in conn.execute(
                "SELECT day, key, value FROM metric_daily WHERE day >= ?", (start,)
            ).fetchall():
                day = str(row["day"])
                key = str(row["key"])
                bucket = agg.setdefault(day, {})
                bucket[key] = bucket.get(key, 0) + int(row["value"] or 0)
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[memewiki] 读取趋势失败: {exc}")
        finally:
            if conn is not None:
                conn.close()
        with plugin._ranking_lock():
            pending = plugin._metrics.copy()
    for (day, key), value in pending.items():
        if day >= start:
            bucket = agg.setdefault(day, {})
            bucket[key] = bucket.get(key, 0) + value
    out: list[dict] = []
    for offset in range(days - 1, -1, -1):
        day = day_str(now - offset * 86400)
        bucket = agg.get(day) or {}
        out.append(
            {
                "day": day,
                "prefetch": int(bucket.get("prefetch.total") or 0),
                "local": int(bucket.get("prefetch.local") or 0),
                "online": int(bucket.get("prefetch.online") or 0),
            }
        )
    return out


def _annual_data(plugin, scope: str, year: int, *, logger) -> dict:
    data: dict[str, Any] = {
        "scope": scope,
        "year": year,
        "label": plugin._group_label(scope),
        "mentions": 0,
        "terms": 0,
        "msg_count": 0,
        "ranking": [],
        "new_terms": [],
        "months": [0] * 12,
        "misses": [],
    }
    y0, y1 = f"{year:04d}-01-01", f"{year:04d}-12-31"
    start = datetime(year, 1, 1).timestamp()
    end = datetime(year + 1, 1, 1).timestamp()
    conn = None
    try:
        conn = plugin._community()
        row = conn.execute(
            "SELECT label, msg_count FROM group_meta WHERE scope = ?", (scope,)
        ).fetchone()
        if row:
            data["msg_count"] = int(row["msg_count"] or 0)
        total = conn.execute(
            "SELECT COALESCE(SUM(hits), 0), COUNT(DISTINCT term) FROM term_daily"
            " WHERE scope = ? AND day >= ? AND day <= ?",
            (scope, y0, y1),
        ).fetchone()
        data["mentions"] = int(total[0] or 0)
        data["terms"] = int(total[1] or 0)
        rows = conn.execute(
            "SELECT term, SUM(hits) AS hits FROM term_daily"
            " WHERE scope = ? AND day >= ? AND day <= ? GROUP BY term"
            " ORDER BY hits DESC, term ASC LIMIT 10",
            (scope, y0, y1),
        ).fetchall()
        data["ranking"] = [
            {"term": str(r["term"]), "hits": int(r["hits"] or 0)} for r in rows
        ]
        rows = conn.execute(
            "SELECT term, total FROM term_meta WHERE scope = ?"
            " AND first_ts >= ? AND first_ts < ? ORDER BY total DESC LIMIT 5",
            (scope, start, end),
        ).fetchall()
        data["new_terms"] = [
            {"term": str(r["term"]), "hits": int(r["total"] or 0)} for r in rows
        ]
        for r in conn.execute(
            "SELECT substr(day, 6, 2) AS m, SUM(hits) AS hits FROM term_daily"
            " WHERE scope = ? AND day >= ? AND day <= ? GROUP BY m",
            (scope, y0, y1),
        ):
            try:
                idx = int(r["m"]) - 1
            except (TypeError, ValueError):
                continue
            if 0 <= idx < 12:
                data["months"][idx] = int(r["hits"] or 0)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 年度报告数据失败: {exc}")
    finally:
        if conn is not None:
            conn.close()

    # 档案在另一个库；单独开连接，失败不影响榜单部分。
    try:
        if plugin._archive_path.exists():
            aconn = plugin._archive_conn()
            try:
                rows = aconn.execute(
                    "SELECT term, searches FROM archive WHERE status = 'miss'"
                    " AND created_at >= ? AND created_at < ?"
                    " ORDER BY searches DESC, updated_at DESC LIMIT 3",
                    (start, end),
                ).fetchall()
                data["misses"] = [
                    {"term": str(r[0]), "searches": int(r[1] or 0)} for r in rows
                ]
            finally:
                aconn.close()
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 年度报告档案统计失败: {exc}")
    return data


def _annual_summary(plugin, scope: str, year: int, data: dict | None = None) -> str:
    if data is None:
        data = plugin._annual_data(scope, year)
    lines = [f"{data['label']} · {year} 年度梗报告"]
    if data["mentions"] <= 0:
        lines.append("这一年群里还没捕捉到梗，多聊点带梗的，明年再来看看。")
        return "\n".join(lines)
    lines.append(f"全年提到梗 {data['mentions']} 次，涉及 {data['terms']} 个梗。")
    if data["ranking"]:
        top = data["ranking"][0]
        lines.append(f"最常出现：{top['term']}（{top['hits']} 次）。")
    if data["msg_count"]:
        lines.append(f"群消息累计约 {data['msg_count']} 条。")
    if data["new_terms"]:
        lines.append("年度新梗：" + "、".join(x["term"] for x in data["new_terms"]))
    if data["misses"]:
        lines.append("最想问没查到：" + "、".join(x["term"] for x in data["misses"]))
    lines.append("只统计词库已知梗，不记录聊天原文。")
    return "\n".join(lines)


def _report_cache_seconds(plugin) -> int:
    try:
        return max(0, int(plugin._cfg("report_cache_minutes", 10) or 0)) * 60
    except (TypeError, ValueError, OverflowError):
        return 600


def _community(plugin):
    """community.db 的短连接：榜单、指标、群档案、同步日志都放这里。

    和 memes.db 分开：词库每次同步会整体重建，群数据不能被一起冲掉。
    调用方用完必须 close()；Windows 上不缓存常驻句柄。
    """
    return plugin._store_conn(plugin._community_path, plugin._init_community_schema, row_factory=sqlite3.Row)


def _init_community_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        BEGIN IMMEDIATE;
        CREATE TABLE IF NOT EXISTS group_meta (
            scope TEXT PRIMARY KEY,
            label TEXT NOT NULL DEFAULT '',
            first_seen REAL NOT NULL DEFAULT 0,
            last_seen REAL NOT NULL DEFAULT 0,
            msg_count INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS group_labels (
            scope TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            updated_at REAL NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS term_daily (
            scope TEXT NOT NULL,
            term TEXT NOT NULL,
            day TEXT NOT NULL,
            hits INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (scope, term, day)
        );
        CREATE TABLE IF NOT EXISTS term_meta (
            scope TEXT NOT NULL,
            term TEXT NOT NULL,
            first_ts REAL NOT NULL,
            last_ts REAL NOT NULL,
            total INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (scope, term)
        );
        CREATE INDEX IF NOT EXISTS idx_term_daily_scope_day
            ON term_daily(scope, day);
        CREATE TABLE IF NOT EXISTS metric_daily (
            day TEXT NOT NULL,
            key TEXT NOT NULL,
            value INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (day, key)
        );
        CREATE TABLE IF NOT EXISTS sync_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at REAL NOT NULL,
            finished_at REAL NOT NULL,
            trigger TEXT NOT NULL DEFAULT '',
            rc INTEGER NOT NULL DEFAULT 0,
            summary TEXT NOT NULL DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS guess_score (
            scope TEXT NOT NULL,
            uid TEXT NOT NULL,
            name TEXT NOT NULL DEFAULT '',
            score INTEGER NOT NULL DEFAULT 0,
            rounds INTEGER NOT NULL DEFAULT 0,
            best INTEGER NOT NULL DEFAULT 0,
            last_ts REAL NOT NULL DEFAULT 0,
            PRIMARY KEY (scope, uid)
        );
        """
    )
    # 旧规则把句子里出现的「6」也计进梗榜，那批计数已经失真；
    # 一次性清掉单字母/数字的旧账，之后只由「整条消息就是它」重新累计。
    if int(conn.execute("PRAGMA user_version").fetchone()[0] or 0) < 2:
        conn.execute(
            "DELETE FROM term_daily WHERE length(term) = 1"
            " AND term GLOB '[0-9A-Za-z]'"
        )
        conn.execute(
            "DELETE FROM term_meta WHERE length(term) = 1"
            " AND term GLOB '[0-9A-Za-z]'"
        )
        conn.execute("PRAGMA user_version = 2")


def _is_blocked(plugin, term: str, scope: str = '') -> bool:
    """屏蔽功能已在 2026-11-08 移除，保留空实现给旧调用点。"""
    return False


def _ranking_on(plugin, scope: str = '') -> bool:
    """群覆盖 → 全局覆盖 → 配置；面板的榜单开关写 settings.json。"""
    value = plugin._group_setting(scope, "ranking", None)
    if value is not None:
        return plugin._truthy(value, True)
    value = plugin._state.get("ranking")
    if value is not None:
        return plugin._truthy(value, True)
    return plugin._truthy(plugin._cfg("ranking_enable", True), True)


def _note_group_seen(plugin, scope: str, event, *, time) -> None:
    """只记「这个群还活着」的计数，不记发送者/原文；由 5 秒刷盘统一落库。"""
    if not scope:
        return
    now = time.time()
    label = ""
    try:
        label = str(event.get_group_name() or "")[:80]
    except Exception:  # noqa: BLE001
        label = ""
    with plugin._ranking_lock():
        entry = plugin._group_seen_buffer.get(scope)
        if entry is None:
            plugin._group_seen_buffer[scope] = {
                "label": label,
                "first_seen": now,
                "last_seen": now,
                "msg_count": 1,
            }
        else:
            entry["last_seen"] = now
            entry["msg_count"] = int(entry.get("msg_count") or 0) + 1
            if label and not entry.get("label"):
                entry["label"] = label


def _trie_terms_for(plugin, scope: str, *, term_trie) -> tuple[Any, Any | None]:
    """建全局树与该群小树；只读内存，调用方放进 to_thread。

    梗榜只认 memes.wiki 的词条标题（别名归一到标题）：群黑话、全局黑话
    和联网补录都不进树。单个数字/字母也进树，但是否计数由
    `_buffer_ranking` 再判一次——只有整条消息就是它时才算（见 `_is_single_alnum`）。
    """
    global_trie = term_trie()
    for title in plugin._all_titles():
        global_trie.add(title)
    for alias in plugin._aliases:
        global_trie.add(alias)
    scope_trie = None
    if scope:
        scope_trie = term_trie()
        for alias in plugin._aliases_groups.get(scope) or {}:
            scope_trie.add(alias)
    return global_trie, scope_trie


async def _build_trie(plugin, scope: str, *, asyncio, logger) -> None:
    key = scope or ""
    try:
        global_trie, scope_trie = await asyncio.to_thread(plugin._trie_terms_for, scope)
        plugin._trie = global_trie
        plugin._trie_ready = True
        if scope and scope_trie is not None:
            plugin._scope_tries[scope] = scope_trie
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 构建梗榜字典树失败: {exc}")
    finally:
        plugin._trie_building.discard(key)


def _trie_snapshot(plugin, scope: str, *, asyncio) -> tuple[Any | None, Any | None]:
    need = not plugin._trie_ready or (bool(scope) and scope not in plugin._scope_tries)
    if need:
        key = scope or ""
        if key not in plugin._trie_building:
            plugin._trie_building.add(key)
            try:
                asyncio.get_running_loop().create_task(plugin._build_trie(scope))
            except RuntimeError:
                plugin._trie_building.discard(key)
    if not plugin._trie_ready:
        return None, None
    return plugin._trie, plugin._scope_tries.get(scope) if scope else None


def _ranking_term_allowed(term: str) -> bool:
    text = unicodedata.normalize("NFKC", str(term or "")).strip()
    return bool(text) and not (len(text) == 1 and
        (text.isdigit() or "\u3400" <= text <= "\u9fff" or "\U00020000" <= text <= "\U000323af"))


def _message_text(event) -> str:
    """只读取真实 Plain 消息，不拼接 At/Reply/发送者等元数据。"""
    segments = None
    getter = getattr(event, "get_messages", None)
    if callable(getter):
        try:
            segments = getter()
        except Exception:
            pass
    if segments is None:
        segments = getattr(getattr(event, "message_obj", None), "message", None)
    if isinstance(segments, (list, tuple)):
        parts = []
        for segment in segments:
            if isinstance(segment, dict):
                kind = str(segment.get("type") or "").lower()
                value = (segment.get("data") or {}).get("text", "") if kind in ("plain", "text") else ""
            else:
                segment_type = getattr(segment, "type", None)
                kind = str(getattr(segment_type, "value", segment_type) or type(segment).__name__).lower()
                value = getattr(segment, "text", "") if kind in ("plain", "text") else ""
            parts.append(str(value or ""))
        text = " ".join(parts)
    else:
        text = str(getattr(event, "message_str", "") or "")
    text = re.sub(r"\[CQ:[^\]]*\]", " ", text, flags=re.I)
    return re.sub(r"@[^\s@]+", " ", text).strip()


def _ranking_message_text(event) -> str:
    """梗榜只信 OneBot 原始群消息的顶层正文，缺失/损坏时不回退。"""
    raw = getattr(getattr(event, "message_obj", None), "raw_message", None)
    if not isinstance(raw, dict) or raw.get("post_type") != "message" or raw.get("message_type") != "group":
        return ""

    def qq_id(value):
        if isinstance(value, bool) or not isinstance(value, (int, str)):
            return ""
        text = str(value)
        return str(int(text)) if 0 < len(text) <= 20 and text.isascii() and text.isdecimal() and int(text) > 0 else ""

    uid, sid, gid = (qq_id(raw.get(key)) for key in ("user_id", "self_id", "group_id"))
    if not uid or not sid or not gid or uid == sid:
        return ""
    try:
        if qq_id(event.get_group_id()) != gid:
            return ""
    except Exception:
        return ""
    segments = raw.get("message")
    if not isinstance(segments, list):
        return ""
    parts, previous = [], ""
    for segment in segments:
        if not isinstance(segment, dict):
            return ""
        kind, data = segment.get("type"), segment.get("data")
        if not isinstance(kind, str) or not kind or not isinstance(data, dict):
            return ""
        if kind == "text":
            value = data.get("text")
        elif kind == "markdown":
            # 只收原始段的明确字符串正文，不递归模板、引用或其它元数据。
            value = data.get("markdown") if "markdown" in data else data.get("content")
        else:
            parts.append(" ")
            previous = ""
            continue
        if not isinstance(value, str):
            return ""
        # 相邻同类正文延续原文；跨非正文段/正文类型加边界，防拼出新词或数字。
        if previous != kind:
            parts.append(" ")
        parts.append(value)
        previous = kind
    text = re.sub(r"\[CQ:[^\]]*\]", " ", "".join(parts), flags=re.I)
    return re.sub(r"@[^\s@]+", " ", text).strip()


def _ranking_lock(plugin):
    lock = getattr(plugin, "_rank_mem_lock", None)
    return lock if lock is not None else plugin.__dict__.setdefault("_rank_mem_lock", threading.Lock())


def _ranking_db_lock(plugin):
    lock = getattr(plugin, "_rank_write_lock", None)
    return lock if lock is not None else plugin.__dict__.setdefault("_rank_write_lock", threading.RLock())


def _ranking_delete(plugin, scope: str, term: str = '') -> int:
    if not scope:
        raise ValueError("请先选择一个群")
    # 与后台刷盘互斥，清掉旧缓冲后删除数据库，防止在途刷盘写回。
    with plugin._ranking_db_lock():
        plugin._flush_stats_locked()
        with contextlib.closing(plugin._community()) as conn, conn:
            args = (scope, term) if term else (scope,)
            where = "scope=? AND term=?" if term else "scope=?"
            count = conn.execute("SELECT COUNT(*) FROM term_daily WHERE " + where, args).fetchone()[0]
            conn.execute("DELETE FROM term_daily WHERE " + where, args)
            conn.execute("DELETE FROM term_meta WHERE " + where, args)
        with plugin._ranking_lock():
            plugin._rank_buffer = {k: v for k, v in plugin._rank_buffer.items()
                                 if k[0] != scope or (term and k[1] != term)}
        return int(count)


def _buffer_ranking(
    plugin,
    scope: str,
    text: str,
    *,
    asyncio,
    day_str,
    is_single_alnum,
    ranking_skip_terms,
) -> None:
    """纯内存计数；首次使用词典树时后台建树，本条消息先不计。"""
    if not scope or not text:
        return
    global_trie, scope_trie = plugin._trie_snapshot(scope)
    if global_trie is None:
        return
    day = day_str()
    seen: set[str] = set()
    for trie in (global_trie, scope_trie):
        if trie is None:
            continue
        for matched in trie.match(text):
            term = plugin._alias_target(matched, scope) or matched
            if term in seen:
                continue
            if term in ranking_skip_terms:
                continue
            if not plugin._ranking_term_allowed(term) or not plugin._ranking_term_allowed(matched):
                continue
            if matched.isdecimal() and not re.search(r"(?<!\d)" + re.escape(matched) + r"(?!\d)", text):
                continue
            # 单英文字母仍只接受整条消息，数字和单汉字已无条件排除。
            if is_single_alnum(term) and text.casefold() != term.casefold():
                continue
            seen.add(term)
            if plugin._is_blocked(term, scope):
                continue
            key = (scope, term, day)
            with plugin._ranking_lock():
                plugin._rank_buffer[key] = plugin._rank_buffer.get(key, 0) + 1
    with plugin._ranking_lock():
        flush = len(plugin._rank_buffer) > 200
    if flush and not plugin._stats_flushing:
        try:
            task = asyncio.get_running_loop().create_task(plugin._flush_stats())
        except RuntimeError:
            pass
        else:
            # P5：fire-and-forget 任务也保留强引用，避免被 GC 提前回收；terminate 统一收割。
            tasks = plugin.__dict__.setdefault("_bg_tasks", set())
            tasks.add(task)
            task.add_done_callback(tasks.discard)


def _metric(plugin, key: str, value: int = 1, *, day_str) -> None:
    """指标只加内存；由 _flush_stats 统一写 metric_daily。"""
    if not key:
        return
    bucket = (day_str(), key)
    with plugin._ranking_lock():
        plugin._metrics[bucket] = plugin._metrics.get(bucket, 0) + int(value)


def _flush_stats_blocking(plugin) -> None:
    with plugin._ranking_db_lock():
        plugin._flush_stats_locked()


def _flush_stats_locked(plugin, *, logger, time) -> None:
    with plugin._ranking_lock():
        rank, plugin._rank_buffer = plugin._rank_buffer, {}
        seen, plugin._group_seen_buffer = plugin._group_seen_buffer, {}
        metrics, plugin._metrics = plugin._metrics, {}
    if not rank and not seen and not metrics:
        return
    now = time.time()
    conn = None
    try:
        conn = plugin._community()
        with conn:
            for (scope, term, day), hits in rank.items():
                if not plugin._ranking_term_allowed(term):
                    continue
                conn.execute(
                    "INSERT INTO term_daily(scope, term, day, hits) VALUES(?,?,?,?) "
                    "ON CONFLICT(scope, term, day) DO UPDATE SET "
                    "hits = hits + excluded.hits",
                    (scope, term, day, int(hits)),
                )
                conn.execute(
                    "INSERT INTO term_meta(scope, term, first_ts, last_ts, total) "
                    "VALUES(?,?,?,?,?) "
                    "ON CONFLICT(scope, term) DO UPDATE SET "
                    "last_ts = excluded.last_ts, total = total + excluded.total",
                    (scope, term, now, now, int(hits)),
                )
            for scope, info in seen.items():
                conn.execute(
                    "INSERT INTO group_meta(scope, label, first_seen, last_seen, msg_count) "
                    "VALUES(?,?,?,?,?) "
                    "ON CONFLICT(scope) DO UPDATE SET "
                    "last_seen = excluded.last_seen, "
                    "msg_count = group_meta.msg_count + excluded.msg_count, "
                    "label = CASE WHEN excluded.label <> '' THEN excluded.label "
                    "ELSE group_meta.label END, "
                    "first_seen = CASE WHEN group_meta.first_seen <= 0 "
                    "THEN excluded.first_seen ELSE group_meta.first_seen END",
                    (
                        scope,
                        str(info.get("label") or ""),
                        float(info.get("first_seen") or now),
                        float(info.get("last_seen") or now),
                        int(info.get("msg_count") or 0),
                    ),
                )
            for (day, key), value in metrics.items():
                conn.execute(
                    "INSERT INTO metric_daily(day, key, value) VALUES(?,?,?) "
                    "ON CONFLICT(day, key) DO UPDATE SET "
                    "value = value + excluded.value",
                    (day, key, int(value)),
                )
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 榜单/指标落库失败，缓冲已并回: {exc}")
        with plugin._ranking_lock():
            for key, value in rank.items():
                plugin._rank_buffer[key] = plugin._rank_buffer.get(key, 0) + value
            for scope, info in seen.items():
                old = plugin._group_seen_buffer.get(scope)
                if old is None:
                    plugin._group_seen_buffer[scope] = dict(info)
                else:
                    old["msg_count"] = int(old.get("msg_count") or 0) + int(info.get("msg_count") or 0)
                    old_first = float(old.get("first_seen") or 0)
                    new_first = float(info.get("first_seen") or 0)
                    old["first_seen"] = (
                        min(old_first, new_first) if (old_first > 0 and new_first > 0)
                        else (old_first or new_first)
                    )
                    old["last_seen"] = max(float(old.get("last_seen") or 0), float(info.get("last_seen") or 0))
                    if not old.get("label"):
                        old["label"] = info.get("label") or ""
            for key, value in metrics.items():
                plugin._metrics[key] = plugin._metrics.get(key, 0) + value
    finally:
        if conn is not None:
            conn.close()


async def _flush_stats(plugin, *, asyncio, logger) -> None:
    if plugin._stats_flushing:
        return
    plugin._stats_flushing = True
    try:
        await asyncio.to_thread(plugin._flush_stats_blocking)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 榜单刷盘异常: {exc}")
    finally:
        plugin._stats_flushing = False


async def _stats_loop(plugin, *, asyncio, logger) -> None:
    while True:
        try:
            await asyncio.sleep(5)
            await plugin._flush_stats()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 榜单后台上报异常: {exc}")


def _cleanup_all(plugin) -> None:
    keep_days = max(7, int(plugin._cfg("ranking_keep_days", 400) or 400))
    plugin._cleanup_community(keep_days)


def _cleanup_community(plugin, keep_days: int = 400, *, day_str, logger, time) -> None:
    cutoff = day_str(time.time() - max(1, keep_days) * 86400)
    conn = None
    try:
        conn = plugin._community()
        with conn:
            conn.execute("DELETE FROM term_daily WHERE day < ?", (cutoff,))
            conn.execute(
                "DELETE FROM metric_daily WHERE day < ?",
                (day_str(time.time() - 90 * 86400),),
            )
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 清理榜单旧数据失败: {exc}")
    finally:
        if conn is not None:
            conn.close()


def _ranking_rows(
    plugin,
    scope: str,
    days: int,
    *,
    day_str,
    ranking_skip_terms,
    time,
) -> tuple[list[dict], int, int]:
    """返回 (Top 行, 总捕捉次数, 涉及词数)；days<=0 表示全部。"""
    cutoff_day = day_str(time.time() - days * 86400) if days > 0 else ""
    cutoff_ts = time.time() - days * 86400 if days > 0 else 0.0
    sql = (
        "SELECT d.term AS term, SUM(d.hits) AS hits, m.first_ts AS first_ts, "
        "m.total AS total FROM term_daily d "
        "LEFT JOIN term_meta m ON m.scope = d.scope AND m.term = d.term "
        "WHERE d.scope = ?"
    )
    args: list[Any] = [scope]
    if cutoff_day:
        sql += " AND d.day >= ?"
        args.append(cutoff_day)
    sql += " GROUP BY d.term ORDER BY hits DESC"
    rows: list[dict] = []
    total = 0
    conn = None
    try:
        conn = plugin._community()
        for row in conn.execute(sql, tuple(args)).fetchall():
            term = str(row["term"])
            hits = int(row["hits"] or 0)
            if plugin._is_blocked(term, scope):
                continue
            if term in ranking_skip_terms or not plugin._ranking_term_allowed(term):
                continue
            # 历史数据里可能还留着黑话/联网补录的词；只展示 memes.wiki 里
            # 现在仍然存在的标题，避免旧账继续霸榜。
            if term.lower() not in plugin._title_lower_set():
                continue
            total += hits
            rows.append(
                {
                    "term": term,
                    "hits": hits,
                    "first_ts": float(row["first_ts"] or 0),
                    "new": bool(cutoff_ts and float(row["first_ts"] or 0) >= cutoff_ts),
                }
            )
    finally:
        if conn is not None:
            conn.close()
    return rows[:10], total, len(rows)


async def rank_cmd(plugin, event: AstrMessageEvent, *, asyncio, prune_timed_cache, time):
    scope = plugin._scope_of(event)
    if not scope:
        yield event.plain_result("梗榜按群统计，私聊里看不到；去群里发 /梗榜。")
        return
    raw = re.sub(r"^/?梗榜\s*", "", (event.message_str or "").strip())
    arg = raw.strip()
    if arg in ("清空", "确认", "清空 确认") or arg.startswith("删除 "):
        if not plugin._may_manage(event, scope):
            yield event.plain_result(plugin._refuse_manage())
            return
        if arg.startswith("删除 "):
            term = arg[3:].strip()
            if not term:
                yield event.plain_result("用法：/梗榜 删除 词条名")
                return
            await asyncio.to_thread(plugin._ranking_delete, scope, term)
            yield event.plain_result(f"已从本群梗榜删除「{term}」的统计；档案和词库不变。")
            return
        uid = str(plugin._sender_identity(event)[0] or "")
        key = (scope, "rank_clear", uid)
        pending = plugin._pending_confirm.get(key)
        if not pending or pending[0] < time.time():
            if arg in ("确认", "清空 确认"):
                yield event.plain_result("没有待确认的清榜操作。")
                return
            now = time.time()
            plugin._pending_confirm[key] = (now + 30, "rank_clear")
            if len(plugin._pending_confirm) > plugin._PENDING_CONFIRM_MAX:
                prune_timed_cache(plugin._pending_confirm, now, plugin._PENDING_CONFIRM_MAX)
            yield event.plain_result("清空本群所有梗榜统计。30 秒内再次发送 /梗榜 清空 确认；不影响档案、词库或其它群。")
            return
        if arg not in ("确认", "清空 确认"):
            yield event.plain_result("请发送 /梗榜 清空 确认，或等待 30 秒取消。")
            return
        plugin._pending_confirm.pop(key, None)
        await asyncio.to_thread(plugin._ranking_delete, scope)
        yield event.plain_result("已清空本群梗榜；档案和词库不变，新消息将重新统计。")
        return
    if arg in ("总", "全部", "all"):
        days, label = 0, "全部时间"
    elif arg in ("月", "30", "30天"):
        days, label = 30, "近 30 天"
    else:
        days, label = 7, "近 7 天"
    rows, total, terms = await asyncio.to_thread(plugin._ranking_rows, scope, days)
    if not rows:
        yield event.plain_result("这几天还没捕捉到梗，多聊点带梗的。")
        return
    peak = max(int(r["hits"]) for r in rows) or 1
    spec = {
        "title": f"本群{label}梗榜",
        "subtitle": f"共捕捉 {total} 次，涉及 {terms} 个梗",
        "sections": [
            {
                "type": "list",
                "rows": [
                    {
                        "label": f"{idx}. {row['term']}",
                        "value": f"{row['hits']} 次",
                        "bar": int(row["hits"]) / peak,
                        "badge": "新" if row.get("new") else "",
                    }
                    for idx, row in enumerate(rows, 1)
                ],
            },
            {"type": "note", "text": "只统计词库已知梗，不记录聊天原文。"},
        ],
        "footer": "梗百科 v2.1.1 · 群梗榜",
    }
    plugin._metric("lookup.cmd")
    async for item in plugin._rich(event, spec, plugin._spec_to_text(spec), "rank"):
        yield item


async def annual_cmd(plugin, event: AstrMessageEvent, *, asyncio, logger, time):
    scope = plugin._scope_of(event)
    if not scope:
        yield event.plain_result("年度报告要看群里的数据，请在群里发 /梗年报。")
        return
    raw = (event.message_str or "").strip()
    match = re.search(r"梗年报\s*(\d{4})", raw)
    year = int(match.group(1)) if match else time.localtime().tm_year
    if year < 2000 or year > 2100:
        yield event.plain_result("年份看起来不对，用 /梗年报 2025 这样写。")
        return
    data = await asyncio.to_thread(plugin._annual_data, scope, year)
    if data["mentions"] <= 0 and not data["misses"]:
        yield event.plain_result(
            f"{year} 年群里还没捕捉到梗，多聊点带梗的，明年再来看看。"
        )
        return
    plugin._metric("report.generated")
    if plugin._want_image():
        try:
            path = await asyncio.to_thread(plugin._render_annual_report, scope, year)
            yield event.image_result(path.resolve().as_posix())
            return
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 年报图片渲染失败，回退文字: {exc}")
    yield event.plain_result(plugin._annual_summary(scope, year, data))


async def _watch_group_message(plugin, event, *, logger) -> None:
    """群消息旁路：只做内存操作；建树/落库都在后台任务里。"""
    try:
        scope = plugin._scope_of(event)
        if not scope:
            return
        if plugin._is_self(event):
            return
        # 猜梗局内：群里其它消息一律不统计、不接话，避免插卡和泄题。
        if getattr(plugin, "_guess", {}).get(scope):
            return
        text = plugin._ranking_message_text(event)
        if not text or text.startswith("/"):
            return
        try:
            max_chars = int(plugin._setting(scope, "ranking_scan_max_chars", 80) or 80)
        except (TypeError, ValueError):
            max_chars = 80
        if max_chars > 0 and len(text) > max_chars:
            return
        plugin._note_group_seen(scope, event)
        if plugin._ranking_on(scope):
            plugin._buffer_ranking(scope, text)
    except Exception as exc:  # noqa: BLE001
        # 旁路永远不能把主消息流程搞挂；出错只记 debug，不刷屏。
        logger.debug(f"[memewiki] 群消息旁路异常: {exc}")
