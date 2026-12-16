"""查梗链路：HTML 清洗、本地索引与缓存、详情落盘、联网搜索兜底、LLM Gate 与预取。"""

from __future__ import annotations

import contextlib
import hashlib
import html as htmllib
import json
import platform
import re
import sqlite3
import sys
import threading
import urllib.parse
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, TYPE_CHECKING

from .. import gate

if TYPE_CHECKING:
    from astrbot.api.event import AstrMessageEvent


def _html_to_text(raw: str) -> str:
    s = re.sub(r"<(strong|b)(?:\s[^>]*)?>(.*?)</\1>", r"**\2**", raw or "",
               flags=re.I | re.S)
    s = re.sub(r"<h2[^>]*>", "\n## ", s, flags=re.I)
    s = re.sub(r"<li[^>]*>", "\n- ", s, flags=re.I)
    s = re.sub(r"</p>|<br\s*/?>", "\n", s, flags=re.I)
    s = re.sub(r"</?[A-Za-z][^<>]*>|<!--.*?-->", "", s, flags=re.S)
    s = htmllib.unescape(s)
    s = re.sub(r"[ \t]+", " ", s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s.strip()


def _html_to_md(raw: str) -> str:
    """把站上 content_html 还原成 Markdown（反馈提交整篇 content_md 用）。"""
    from html.parser import HTMLParser as _HTMLParser

    class _MD(_HTMLParser):
        def __init__(self):
            super().__init__(convert_charrefs=True)
            self.out: list[str] = []
            self.lists: list[str] = []
            self.counters: list[int] = []
            self.link = ""
            self.skip = 0

        def handle_starttag(self, tag, attrs):
            a = dict(attrs)
            if tag in ("table", "iframe", "video", "figure", "script", "style"):
                self.skip += 1
                return
            if self.skip:
                return
            if tag in ("h1", "h2", "h3", "h4"):
                self._blank(2)
                self.out.append("#" * int(tag[1]) + " ")
            elif tag == "p":
                self._blank(2)
            elif tag == "br":
                self.out.append("\n")
            elif tag in ("ul", "ol"):
                self._blank(2)
                self.lists.append(tag)
                self.counters.append(0)
            elif tag == "li":
                self.out.append("\n")
                if self.lists and self.lists[-1] == "ol":
                    self.counters[-1] += 1
                    self.out.append(f"{self.counters[-1]}. ")
                else:
                    self.out.append("- ")
            elif tag in ("strong", "b"):
                self.out.append("**")
            elif tag in ("em", "i"):
                self.out.append("*")
            elif tag == "code":
                self.out.append("`")
            elif tag == "a":
                self.out.append("[")
                self.link = str(a.get("href") or "")
            elif tag == "img":
                self.out.append(f"![{a.get('alt') or ''}]({a.get('src') or ''})")

        def handle_endtag(self, tag):
            if tag in ("table", "iframe", "video", "figure", "script", "style"):
                self.skip = max(0, self.skip - 1)
                return
            if self.skip:
                return
            if tag in ("h1", "h2", "h3", "h4"):
                self._blank(2)
            elif tag == "p":
                self._blank(2)
            elif tag in ("ul", "ol"):
                if self.lists:
                    self.lists.pop()
                if self.counters:
                    self.counters.pop()
                self._blank(2)
            elif tag == "li":
                self.out.append("\n")
            elif tag in ("strong", "b"):
                self.out.append("**")
            elif tag in ("em", "i"):
                self.out.append("*")
            elif tag == "code":
                self.out.append("`")
            elif tag == "a":
                self.out.append(f"]({self.link})")
                self.link = ""

        def handle_data(self, data):
            if self.skip:
                return
            text = re.sub(r"\s+", " ", data)
            if text.strip():
                self.out.append(text)

        def _blank(self, n: int):
            cur = "".join(self.out)
            have = len(cur) - len(cur.rstrip("\n"))
            if have < n:
                self.out.append("\n" * (n - have))

    parser = _MD()
    parser.feed(raw or "")
    text = "".join(parser.out)
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    text = re.sub(r"\n\s*-\s*\n+", "\n- ", text)
    return text.strip() + "\n"


def _extras_enabled(plugin) -> bool:
    """当前词库有没有 extras 表；没有时所有出处功能静默降级。

    只探测一次：`_load_local_index()` 换库时会把 `_extras_ok` 置 None 重探。
    """
    if plugin._extras_ok is None:
        ok = False
        conn = plugin._db()
        if conn is not None:
            try:
                conn.execute("SELECT 1 FROM extras LIMIT 1")
                ok = True
            except sqlite3.Error:
                ok = False
            finally:
                conn.close()
        plugin._extras_ok = ok
    return bool(plugin._extras_ok)


def _source_of(plugin, title: str) -> dict:
    """按标题取出处；没有该条、没有字段或老库没表时返回 `{}`。"""
    if not title or not plugin._extras_enabled():
        return {}
    conn = plugin._db()
    if conn is None:
        return {}
    try:
        row = conn.execute(
            "SELECT bvid, video_title, creator, published, updated_at "
            "FROM extras WHERE title = ?",
            (title,),
        ).fetchone()
    except sqlite3.Error:
        return {}
    finally:
        conn.close()
    if not row:
        return {}
    bvid, video_title, creator, published, updated_at = row
    return {
        "bvid": str(bvid or ""),
        "video_title": str(video_title or ""),
        "creator": str(creator or ""),
        "published": str(published or ""),
        "updated_at": str(updated_at or ""),
    }


def _source_from_item(item: dict) -> dict:
    """把线上详情的 source_video 归一成 extras 的字段名；没有就返回 {}。"""
    if not isinstance(item, dict):
        return {}
    sv = item.get("source_video") or {}
    if not isinstance(sv, dict):
        return {}
    bvid = str(sv.get("bvid") or "").strip()
    if not bvid:
        return {}
    return {
        "bvid": bvid,
        "video_title": str(sv.get("title") or "").strip(),
        "creator": str(sv.get("creator_name") or "").strip(),
        "published": str(sv.get("published_at") or "").strip(),
        "updated_at": str(item.get("updated_at") or "").strip(),
    }


def _age_label(published: str) -> str:
    """把首播日期变成一句「这是哪年的梗」；解析不了就闭嘴。"""
    text = str(published or "").strip()
    if len(text) < 10:
        return ""
    try:
        day = datetime.strptime(text[:10], "%Y-%m-%d")
    except ValueError:
        return ""
    now = datetime.now()
    if (day.year, day.month) > (now.year, now.month):
        return ""
    if day.year == now.year:
        return f"这是今年 {day.month} 月的梗"
    return f"这是 {day.year} 年的梗，别当新梗说"


def _build_term_indexes(plugin, conn, *, logger) -> None:
    """P2：把 extras 的别名/关键词摊成「叫法 → 标题」，离线也能精确命中。"""
    plugin._alias_index = {}
    plugin._kw_index = {}
    if not plugin._extras_enabled():
        return
    try:
        rows = conn.execute("SELECT title, aliases, keywords FROM extras").fetchall()
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 读取别名/关键词索引失败: {exc}")
        return
    for title, aliases, keywords in rows:
        title = str(title or "").strip()
        if not title:
            continue
        for raw, target in ((aliases, plugin._alias_index), (keywords, plugin._kw_index)):
            try:
                values = json.loads(raw or "[]")
            except (TypeError, ValueError):
                values = []
            if not isinstance(values, list):
                continue
            for value in values:
                key = str(value or "").strip()
                if key and key != title and key not in target:
                    target[key] = title


def _load_local_index(plugin, *, font_source, logger):
    plugin._prefix_cache = None
    # 换库也可能把一个没有 extras 的老库换成新库，探测结果必须重来。
    plugin._extras_ok = None
    plugin._titles_cache = None
    plugin._titles_lower_cache = None
    plugin._alias_index = {}
    plugin._kw_index = {}
    plugin._recycle_title_slugs = {}
    plugin._titles = {}
    plugin._aliases = plugin._load_aliases()
    logger.info(
        f"[memewiki] 运行环境：{platform.system()} {platform.release()} / Python "
        f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}，"
        f"数据目录 {plugin._data_dir}，卡片字体 {font_source()}"
    )
    # 优先用 SQLite；没有 db 才退回 index.json + details/
    db_path = plugin._readable_db_path()
    if db_path is not None:
        conn = plugin._db()
        if conn is not None:
            try:
                count = conn.execute("SELECT value FROM meta WHERE key='count'").fetchone()
                built = conn.execute("SELECT value FROM meta WHERE key='built_at'").fetchone()
                logger.info(f"[memewiki] 词库 {count[0] if count else '?'} 条"
                            f"（生成于 {built[0] if built else '?'}，来自 {db_path}）")
                if plugin._extras_enabled():
                    try:
                        extra = conn.execute(
                            "SELECT COUNT(*) FROM extras WHERE bvid != ''"
                        ).fetchone()
                        logger.info(f"[memewiki] 出处信息 {extra[0] if extra else 0} 条")
                    except sqlite3.Error:
                        pass
                plugin._recycle_title_slugs = dict(conn.execute("SELECT title, slug FROM memes"))
                plugin._build_term_indexes(conn)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[memewiki] 读取词库信息失败: {exc}")
            finally:
                conn.close()
        plugin._invalidate_recycle_index()
        return
    try:
        data = json.loads(plugin._index_path.read_text(encoding="utf-8-sig"))
        plugin._titles = data.get("titles") or {}
        logger.info(f"[memewiki] 本地索引 {len(plugin._titles)} 条（生成于 {data.get('built_at', '?')}）")
    except FileNotFoundError:
        plugin._titles = {}
    except Exception as exc:
        logger.warning(f"[memewiki] 读取本地索引失败: {exc}")
        plugin._titles = {}
    finally:
        plugin._invalidate_recycle_index()


def _load_aliases(plugin, *, logger, scoped_load) -> dict[str, dict]:
    """读别名表 aliases.json：叫法 → {target, author, upload…}。

    和黑话表（user_terms.json）分开：黑话回答「这个词什么意思」，别名回答
    「这个词其实是哪个词条」。文件不存在就当没有，别名是可选功能。
    2.0 兼容 v1 扁平表（视为全局）、v2 分组表，以及值为字符串的老格式。
    """
    plugin._aliases_groups = {}
    try:
        data = json.loads(plugin._aliases_path.read_text(encoding="utf-8-sig"))
    except FileNotFoundError:
        return {}
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 读取别名表失败（{plugin._aliases_path}）: {exc}")
        return {}
    if not isinstance(data, dict):
        logger.warning('[memewiki] 别名表格式不对，应为 {"叫法": "正式标题"} 的对象')
        return {}
    glob, groups = scoped_load(data)

    def clean(table: dict) -> dict[str, dict]:
        out: dict[str, dict] = {}
        for alias, value in table.items():
            alias = str(alias).strip()
            entry = plugin._alias_entry(value)
            if not alias or not entry or alias == entry["target"]:
                continue
            out[alias] = entry
        return out

    plugin._aliases_groups = {scope: clean(table) for scope, table in groups.items()}
    out = clean(glob)
    total = len(out) + sum(len(t) for t in plugin._aliases_groups.values())
    if total:
        logger.info(f"[memewiki] 别名表 {total} 条（{plugin._aliases_path}）")
    return out


def _save_aliases(plugin, *, scoped_payload, write_text) -> None:
    """写回别名表：先留 .bak / 升级前 .v1.bak，再原子替换（同黑话表）。"""
    plugin._invalidate_recycle_index()
    plugin._backup_previous(plugin._aliases_path)
    plugin._ensure_v1_backup(plugin._aliases_path)
    payload = scoped_payload(plugin._aliases, plugin._aliases_groups)
    write_text(
        plugin._aliases_path,
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
    )


def _reconcile_aliases(plugin, *, logger, time) -> dict:
    """同步后对账：站上已有的别名、本身是标题的别名删掉；指向已下架词条的标 stale。

    只在 extras 存在时跑——老库没有 extras，删了就再也找不回来。
    """
    summary = {
        "at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "scanned": 0,
        "removed": 0,
        "stale": 0,
        "sample": [],
        "skipped": "",
    }
    if not plugin._extras_enabled():
        summary["skipped"] = "no_extras"
        return summary
    try:
        titles = set(plugin._all_titles())
    except Exception as exc:  # noqa: BLE001
        summary["skipped"] = f"titles_error:{exc}"
        return summary
    if not titles:
        summary["skipped"] = "no_titles"
        return summary
    conn = plugin._db()
    if conn is None:
        summary["skipped"] = "no_db"
        return summary
    try:
        rows = conn.execute("SELECT aliases FROM extras WHERE aliases != ''").fetchall()
    except sqlite3.Error as exc:  # noqa: BLE001
        summary["skipped"] = f"extras_error:{exc}"
        return summary
    finally:
        conn.close()

    upstream: set[str] = set()
    for (raw,) in rows:
        try:
            values = json.loads(raw or "[]")
        except (TypeError, ValueError):
            continue
        if not isinstance(values, list):
            continue
        for value in values:
            text = str(value).strip()
            if text:
                upstream.add(text)

    changed = False
    for table in [plugin._aliases, *plugin._aliases_groups.values()]:
        for alias in list(table):
            entry = plugin._alias_entry(table.get(alias))
            if not entry:
                table.pop(alias, None)
                changed = True
                continue
            summary["scanned"] += 1
            if alias in upstream or alias in titles:
                table.pop(alias, None)
                summary["removed"] += 1
                changed = True
                if len(summary["sample"]) < 5:
                    summary["sample"].append(f"{alias}（站上已有）")
                continue
            stale = entry.get("target") not in titles
            if stale and not entry.get("stale"):
                entry["stale"] = True
                table[alias] = entry
                summary["stale"] += 1
                changed = True
            elif not stale and entry.get("stale"):
                entry.pop("stale", None)
                table[alias] = entry
                changed = True
    if changed:
        plugin._save_aliases()
        plugin._invalidate_term_cache()
    with _state_lock(plugin):
        plugin._state["alias_reconcile"] = summary
    try:
        plugin._save_state()
    except Exception:  # noqa: BLE001
        pass
    logger.info(
        f"[memewiki] 别名对账：扫描 {summary['scanned']}，删除 {summary['removed']}，"
        f"失效 {summary['stale']}"
    )
    return summary


async def _reconcile_aliases_locked(plugin, *, aliases_io) -> dict:
    async with plugin._aliases_lock:
        return await aliases_io(plugin._reconcile_aliases)


def _all_titles(plugin, *, logger) -> list[str]:
    """内置词条标题全量（内存缓存）。SQLite 优先，index.json 兜底。"""
    if plugin._titles_cache is not None:
        return plugin._titles_cache
    titles: list[str] = []
    db = getattr(plugin, "_db", None)
    conn = db() if callable(db) else None
    if conn is not None:
        try:
            titles = [str(row[0]) for row in conn.execute("SELECT title FROM memes").fetchall()]
        except sqlite3.Error as exc:  # noqa: BLE001
            logger.debug(f"[memewiki] 读取标题全量失败: {exc}")
        finally:
            conn.close()
    if not titles:
        titles = list(plugin._titles)
    plugin._titles_cache = titles
    return titles


def _title_lower_set(plugin) -> set[str]:
    if plugin._titles_lower_cache is None:
        plugin._titles_lower_cache = {str(t).lower() for t in plugin._all_titles()}
    return plugin._titles_lower_cache


def _title_exists(plugin, query: str, *, logger) -> bool:
    """这个词是不是库里的标题 —— 一次主键查询，微秒级。"""
    q = (query or "").strip()
    if not q:
        return False
    conn = plugin._db()
    if conn is None:
        return q in plugin._titles
    try:
        row = conn.execute("SELECT 1 FROM memes WHERE title = ? LIMIT 1", (q,)).fetchone()
        return bool(row)
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.debug(f"[memewiki] 判断标题失败: {exc}")
        return q in plugin._titles
    finally:
        conn.close()


def _search_titles(plugin, query: str, limit: int = 12, *, logger) -> list[str]:
    """按「包含」关系找库里的标题（面板联想和 /别名 提示都用它）。

    `instr(title, ?) > 0` 用不上主键，但只在人手动加别名时调用，
    6684 条实测 30–40ms，交互上无感。
    """
    q = (query or "").strip()
    if not q:
        return []
    out: list[str] = []
    conn = plugin._db()
    try:
        if conn is not None:
            rows = conn.execute(
                "SELECT title FROM memes WHERE instr(title, ?) > 0 "
                "ORDER BY length(title) ASC LIMIT ?",
                (q, max(1, int(limit))),
            ).fetchall()
            out = [str(row[0]) for row in rows]
        else:
            out = [t for t in plugin._titles if q in t][: max(1, int(limit))]
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.debug(f"[memewiki] 搜标题失败: {exc}")
    finally:
        if conn is not None:
            conn.close()
    return out


def _prefix_index(plugin, *, logger) -> dict[str, list[str]]:
    """「前 2–8 字 → 标题列表」索引，懒构建一次，换库时重建（~45ms）。

    为什么不用 `WHERE ? LIKE title || '%'`：那样用不上主键，6684 条每次全表扫；
    内存索引单次查询实测 0.0001ms。
    """
    if plugin._prefix_cache is not None:
        return plugin._prefix_cache
    index: dict[str, list[str]] = {}
    try:
        conn = plugin._db()
        if conn is not None:
            try:
                rows = conn.execute("SELECT title FROM memes").fetchall()
            finally:
                conn.close()
            titles = [row[0] for row in rows if row and row[0]]
        else:
            titles = list(plugin._titles)
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 构建前缀索引失败: {exc}")
        # 1.7.3 这里把空索引写进缓存，读库偶发失败一次就会「永久查不到前缀词」。
        return {}
    titles.sort(key=len)
    for title in titles:
        for size in range(2, min(8, len(title) - 1) + 1):
            index.setdefault(title[:size], []).append(title)
    plugin._prefix_cache = index
    return index


def _prefix_candidates(plugin, query: str, limit: int = 6, scope: str = '') -> list[str]:
    """消息是条目的前半截：`妈妈` → [妈妈契约, 妈妈生的, …]。

    寒暄与闲聊词直接排除——否则「你好」「哈哈」天天出现，会把不相干的条目
    塞进上下文。被屏蔽的词等同未收录，不进入候选。
    """
    q = (query or "").strip()
    if not (2 <= len(q) <= 8):
        return []
    if plugin._is_blocked(q, scope):
        return []
    if q in plugin._PREFIX_SKIP or q in plugin._CHAT_EXACT or q in plugin._STOP_WORDS:
        return []
    if q in plugin._CHAT_PHRASES:
        return []
    if plugin._SENTQ_PATTERN.search(q) or plugin._DEREF_PATTERN.match(q):
        return []
    items = [
        title
        for title in plugin._prefix_index().get(q, [])
        if not plugin._is_blocked(title, scope)
    ]
    return items[:limit]


def _local_exact(plugin, query: str, scope: str = '') -> dict | None:
    """P2 精确档：标题 → 本地别名（冲突时用户赢）→ 站上别名 → 关键词 → 黑话。

    标题包含不算精确；它交给 `_pick_candidates` 出候选列表。
    """
    q = (query or "").strip()
    if not q or plugin._is_blocked(q, scope):
        return None
    conn = plugin._db()
    if conn is not None:
        try:
            row = conn.execute("SELECT title FROM memes WHERE title = ?", (q,)).fetchone()
        except sqlite3.Error:
            row = None
        finally:
            conn.close()
        if row and row[0] and not plugin._is_blocked(row[0], scope):
            return {"kind": "entry", "title": row[0], "reason": "标题"}
    target = plugin._effective_aliases(scope).get(q)
    if target and not plugin._is_blocked(target, scope):
        return {"kind": "entry", "title": target, "reason": "本地别名"}
    target = plugin._alias_index.get(q)
    if target and not plugin._is_blocked(target, scope):
        return {"kind": "entry", "title": target, "reason": "站上别名"}
    target = plugin._kw_index.get(q)
    if target and not plugin._is_blocked(target, scope):
        return {"kind": "entry", "title": target, "reason": "关键词"}
    tables: list[dict] = []
    if scope:
        tables.append(plugin._user_terms_groups.get(scope) or {})
    tables.append(plugin._user_terms or {})
    for table in tables:
        if q in table and not plugin._is_blocked(q, scope):
            return {"kind": "slang", "title": q, "entry": table[q], "reason": "黑话"}
    if q in plugin._slang and not plugin._is_blocked(q, scope):
        return {"kind": "slang", "title": q, "meaning": plugin._slang[q], "reason": "黑话"}
    return None


def _pick_candidates(plugin, query: str, scope: str = '', limit: int = 5) -> list[dict]:
    """P2 候选打分：前缀 100 / 标题包含 80 / 站上别名 70 / 本地别名·黑话 65 /
    关键词 60 / 标签 40；同分短标题优先。只做本地，在线补位在 `_cand_online_fill`。"""
    q = (query or "").strip()
    if len(q) < 2 or plugin._is_blocked(q, scope):
        return []
    found: dict[str, tuple[int, str, str]] = {}

    def add(title: str, score: int, reason: str, kind: str = "entry") -> None:
        title = str(title or "").strip()
        if not title or title == q or plugin._is_blocked(title, scope):
            return
        old = found.get(title)
        if old is None or score > old[0]:
            found[title] = (score, reason, kind)

    for title in plugin._prefix_candidates(q, limit=8, scope=scope):
        add(title, 100, "标题前缀")
    conn = plugin._db()
    if conn is not None:
        try:
            rows = conn.execute(
                "SELECT title, tags FROM memes WHERE instr(title, ?) > 0"
                " OR instr(tags, ?) > 0 LIMIT 300",
                (q, q),
            ).fetchall()
        except sqlite3.Error:
            rows = []
        finally:
            conn.close()
        for title, tags in rows:
            if q in str(title or ""):
                add(str(title), 80, "标题包含")
            elif q in str(tags or ""):
                add(str(title), 40, "标签包含")
    for alias, target in plugin._alias_index.items():
        if q in alias:
            add(target, 70, "站上别名")
    for keyword, target in plugin._kw_index.items():
        if q in keyword:
            add(target, 60, "关键词包含")
    for alias, target in plugin._effective_aliases(scope).items():
        if q in alias:
            add(target, 65, "本地别名")
    tables: list[dict] = []
    if scope:
        tables.append(plugin._user_terms_groups.get(scope) or {})
    tables.append(plugin._user_terms or {})
    for table in tables:
        for name in table:
            if q in str(name):
                add(str(name), 65, "黑话", "slang")
    for name in plugin._slang:
        if q in str(name):
            add(str(name), 65, "黑话", "slang")
    items = [
        {"title": title, "reason": reason, "kind": kind, "score": score}
        for title, (score, reason, kind) in found.items()
    ]
    items.sort(key=lambda it: (-it["score"], len(it["title"]), it["title"]))
    return items[:limit]


async def _cand_online_fill(
    plugin,
    query: str,
    scope: str,
    items: list[dict],
    limit: int = 5,
    *,
    api_base,
    prune_timed_cache,
    time,
) -> list[dict]:
    """本地不足 3 条时补一次在线搜索，权重最低；60 秒缓存。"""
    if len(items) >= limit or await plugin._recycled_async(query):
        return items
    now = time.time()
    cached = plugin._cand_online.get(query)
    if cached and cached[0] > now:
        pool = cached[1]
    else:
        data = await plugin._external_for_term(query, lambda: plugin._api_get(api_base, {"q": query, "limit": 20}))
        raw = (data or {}).get("items") or []
        pool = [
            {"title": str(it.get("title") or "").strip()}
            for it in raw
            if isinstance(it, dict)
        ]
        pool = [it for it in pool if it["title"]]
        now = time.time()
        plugin._cand_online[query] = (now + 60, pool)
        if len(plugin._cand_online) > plugin._CAND_ONLINE_MAX:
            prune_timed_cache(plugin._cand_online, now, plugin._CAND_ONLINE_MAX)
    seen = {it.get("title") for it in items}
    for it in pool:
        title = it["title"]
        if title in seen or title == query or plugin._is_blocked(title, scope):
            continue
        items.append({"title": title, "reason": "站上命中", "kind": "entry", "score": 30})
        seen.add(title)
        if len(items) >= limit:
            break
    items.sort(key=lambda it: (-int(it.get("score") or 0), len(it["title"]), it["title"]))
    return items[:limit]


def _pending_pick_put(plugin, scope: str, uid: str, items: list[dict], *, time) -> None:
    now = time.time()
    for key, (deadline, _) in list(plugin._pending_pick.items()):
        if deadline < now:
            plugin._pending_pick.pop(key, None)
    plugin._pending_pick[(scope, uid)] = (now + 120, list(items))


def _pending_pick_get(plugin, scope: str, uid: str, *, time) -> list[dict] | None:
    hit = plugin._pending_pick.get((scope, uid))
    if not hit:
        return None
    deadline, items = hit
    if deadline < time.time():
        plugin._pending_pick.pop((scope, uid), None)
        return None
    return items


def _pick_data(plugin, item: dict, scope: str = '') -> dict | None:
    title = str(item.get("title") or "").strip()
    if not title:
        return None
    # 关键词命中的条目可能只存在于站上，列表里带着完整 data 走，选中时直接复用。
    if item.get("kind") == "data" and isinstance(item.get("data"), dict):
        return item["data"]
    if item.get("kind") == "slang":
        tables: list[dict] = []
        if scope:
            tables.append(plugin._user_terms_groups.get(scope) or {})
        tables.append(plugin._user_terms or {})
        for table in tables:
            if title in table:
                return plugin._user_term_data(title, table[title])
        meaning = plugin._slang.get(title)
        if meaning:
            return {
                "title": title,
                "tags": ["群内黑话"],
                "usage": meaning,
                "origin": "",
                "other": "",
                "note": "",
                "extra": [],
                "slug": "",
                "custom": "群内黑话",
            }
        return None
    conn = plugin._db()
    row = None
    if conn is not None:
        try:
            row = conn.execute(
                "SELECT title, slug, tags, usage, origin, other, summary"
                " FROM memes WHERE title = ?",
                (title,),
            ).fetchone()
        except sqlite3.Error:
            row = None
        finally:
            conn.close()
    return plugin._db_row_data(row) if row else None


def _keyword_pick_list(plugin, term: str, scope: str, data: dict) -> list[dict] | None:
    """关键词精确命中但还有多条标题包含时，改出候选列表。

    关键词往往很宽（`直播`、`英雄联盟`），单卡会让人以为搜错了；
    标题/别名精确仍直接出卡，只有关键词这一档放宽。
    """
    title = str(data.get("title") or "").strip()
    others = [c for c in plugin._pick_candidates(term, scope, limit=5)
              if c.get("title") != title]
    if len(others) < 2:
        return None
    head = {"title": title, "reason": "关键词", "kind": "data", "score": 100, "data": data}
    return [head] + others[:4]


async def _pick_list_reply(
    plugin,
    event: AstrMessageEvent,
    term: str,
    scope: str,
    uid: str,
    items: list[dict],
    title: str = '',
):
    plugin._pending_pick_put(scope, uid, items)
    spec = {
        "title": title or f"没找到「{term}」这个词条，可能是这些",
        "sections": [
            {
                "type": "list",
                "rows": [
                    {"label": item["title"], "value": item["reason"]}
                    for item in items
                ],
            }
        ],
        "footer": "回复 /梗 序号 看详情（120 秒内有效）",
    }
    text = plugin._spec_to_text(spec) + "\n回复 /梗 序号 看详情（120 秒内有效）"
    async for item in plugin._rich(event, spec, text, "pick"):
        yield item


async def _entry_reply(
    plugin,
    event: AstrMessageEvent,
    data: dict,
    *,
    asyncio,
    logger,
    source_video_line,
):
    video = ""
    if bool(plugin._cfg("show_source", True)):
        source = data.get("source") if isinstance(data.get("source"), dict) else {}
        video = source_video_line(source)
    mode = str(plugin._cfg("reply_mode") or "image").strip().lower()
    if mode.startswith("image") or mode.startswith("图片"):
        try:
            path = await asyncio.to_thread(plugin._render_card, data)
            result = event.image_result(Path(path).resolve().as_posix())
            if video:
                # 图 + 链接放同一条消息，不另发一条，也不让主人只看到卡片。
                result = result.message("出处视频：" + video)
            yield result
            return
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 图片渲染失败，退回文字: {exc}")
    yield event.plain_result(plugin._entry_text(data, for_llm=False))


def _extract_reason(text: str) -> str:
    """取词失败的原因，只用于日志（排查「为什么没触发」）。"""
    t = (text or "").strip()
    if not t:
        return "空消息"
    if len(t) > 40:
        return f"太长({len(t)} 字)"
    return f"不像词条({t[:20]!r})"


def _local_match(plugin, query: str, scope: str = '', *, logger) -> str | None:
    """只认完整梗名：消息里必须出现完整标题，反过来（消息是标题前缀）不算。

    例：「你是什么」不能命中「你是什么冠军」；「你说你是什么冠军」可以。
    被屏蔽的标题跳过，继续找次长的——等同词库里没有这一条。
    """
    q = (query or "").strip()
    if not q:
        return None
    if plugin._is_blocked(q, scope):
        return None

    conn = plugin._db()
    if conn is not None:
        try:
            row = conn.execute("SELECT title FROM memes WHERE title = ?", (q,)).fetchone()
            if row and not plugin._is_blocked(row[0], scope):
                return row[0]
            rows = conn.execute(
                "SELECT title FROM memes WHERE length(title) >= 2 AND instr(?, title) > 0 "
                "ORDER BY length(title) DESC LIMIT 20",
                (q,),
            ).fetchall()
            for row in rows:
                title = row[0]
                if title and not plugin._is_blocked(title, scope):
                    return title
            return None
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 查词库失败: {exc}")
            return None
        finally:
            conn.close()

    if not plugin._titles:
        return None
    if q in plugin._titles and not plugin._is_blocked(q, scope):
        return q
    best = None
    for title in plugin._titles:
        if plugin._is_blocked(title, scope):
            continue
        if len(title) >= 2 and title in q:
            if best is None or len(title) > len(best):
                best = title
    return best


def _db_row_data(plugin, row) -> dict[str, Any]:
    title, slug, tags, usage, origin, other, summary = row
    usage = usage or ""
    origin = origin or ""
    if not usage and not origin:
        other = other or summary or ""
    data = {
        "title": title,
        "tags": [t for t in (tags or "").split("、") if t],
        "usage": usage,
        "origin": origin,
        "other": other or "",
        "note": "",
        "extra": [],
        "slug": slug or "",
        "source": plugin._source_of(title),
        "aliases": [],
        "keywords": [],
    }
    if plugin._extras_enabled():
        try:
            conn = plugin._db()
            if conn is not None:
                try:
                    extra = conn.execute(
                        "SELECT aliases, keywords FROM extras WHERE title = ?", (title,)
                    ).fetchone()
                finally:
                    conn.close()
                if extra:
                    for key, raw in (("aliases", extra[0]), ("keywords", extra[1])):
                        try:
                            values = json.loads(raw or "[]")
                        except (TypeError, ValueError):
                            values = []
                        if isinstance(values, list):
                            data[key] = [
                                str(value).strip() for value in values if str(value).strip()
                            ]
        except sqlite3.Error:
            pass
    return data


def _detail_file(plugin, slug: str) -> Path:
    return plugin._detail_dir / (urllib.parse.quote(slug, safe="") + ".json")


def _local_detail(plugin, slug: str, *, fs_path) -> dict | None:
    try:
        with open(fs_path(plugin._detail_file(slug)), encoding="utf-8-sig") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    item = data.get("item")
    # 详情文件里 item 不是对象（手改坏了）时按「没有详情」处理，别把半个类型传下去
    return item if isinstance(item, dict) else None


def _write_detail_cache(plugin, slug: str, detail: dict, *, write_text) -> bool:
    title = str((detail.get("item") or {}).get("title") or "")
    with plugin._term_permit(slug, title) as allowed:
        if not allowed:
            return False
        write_text(plugin._detail_file(slug), json.dumps(detail, ensure_ascii=False))
        return True


async def _detail_cached(plugin, slug: str, *, api_base, asyncio, logger) -> dict | None:
    """先读磁盘；没有再走 API 并落盘。"""
    item = await asyncio.to_thread(plugin._local_detail, slug)
    if item:
        return item
    detail = await plugin._external_for_term(slug, lambda: plugin._api_get(api_base + "/" + urllib.parse.quote(slug, safe="")))
    item = (detail or {}).get("item")
    if item:
        try:
            # 落盘含 fsync + 失败重试（Windows 上可能短暂 sleep），别卡在事件循环里。
            if not await asyncio.to_thread(plugin._write_detail_cache, slug, detail):
                # 不覆盖删除前的本地缓存，也不把被丢弃的新响应当查询结果。
                return await asyncio.to_thread(plugin._local_detail, slug)
        except Exception as exc:
            logger.warning(f"[memewiki] 写详情缓存失败: {exc}")
    return item


def _clip(s: str, n: int) -> str:
    s = (s or "").strip()
    return s[:n] + "…" if len(s) > n else s


def _one_line(s: str, n: int = 90) -> str:
    """把搜索结果里的一段文本压成一行：去 HTML、去 markdown 记号、压空白。"""
    t = _html_to_text(str(s or ""))
    t = re.sub(r"[#*`>_\[\]|]+", " ", t)
    t = re.sub(r"\s+", " ", t).strip(" -—·:：,，")
    return t[:n] + "…" if len(t) > n else t


def _json_pairs(raw: str) -> list[tuple[str, str]]:
    """从搜索 JSON（可能已被截断）里抠出 (title, snippet) 对。

    1.7.3 用两个独立正则分别抓 title / snippet 再 zip：只要有一条结果缺字段
    （或 snippet 先于 title 出现），后面所有配对都会错位，变成「标题 A —— 摘要 B」。
    这里按出现顺序配对，snippet 只跟紧邻的上一个 title 走。
    """
    def unquote(lit: str) -> str:
        try:
            return json.loads(lit)
        except (ValueError, TypeError):
            return lit.strip('"')

    keys = list(re.finditer(r'"(title|snippet)"\s*:\s*("(?:[^"\\]|\\.)*")', raw))
    pairs: list[tuple[str, str]] = []
    i = 0
    while i < len(keys):
        match = keys[i]
        if match.group(1) == "title":
            title = unquote(match.group(2))
            snippet = ""
            if i + 1 < len(keys) and keys[i + 1].group(1) == "snippet":
                snippet = unquote(keys[i + 1].group(2))
                i += 1
            pairs.append((title, snippet))
        i += 1
    return pairs


def _humanize_search(text: str, limit: int) -> str:
    """把搜索工具返回的 JSON 结果转成几行可读文本（结果里有 title/snippet 时）。

    搜索 provider（DeepSeek / Tavily / Bocha …）多数返回 `{"results":[{title,url,snippet}]}`，
    直接截断注入等于把半截 JSON 塞给模型——读得懂但很费，也常被截在字符串中间。
    这里把它摊成「1. 标题 —— 摘要」；解析不了就原样截断。
    """
    raw = (text or "").strip()
    if not raw:
        return ""

    pairs: list[tuple[str, str]] = []
    parsed = None
    if raw.startswith("{"):
        try:
            parsed = json.loads(raw)
        except (ValueError, TypeError):
            parsed = None

    if isinstance(parsed, dict):
        for item in (parsed.get("results") or [])[:5]:
            if isinstance(item, dict):
                pairs.append(
                    (
                        str(item.get("title") or ""),
                        str(item.get("snippet") or item.get("content") or ""),
                    )
                )
    elif parsed is None:
        pairs = _json_pairs(raw)[:5]

    rows: list[str] = []
    for title, snippet in pairs[:5]:
        t, s = _one_line(title), _one_line(snippet)
        if not t and not s:
            continue
        rows.append(f"{t} —— {s}" if t and s else (t or s))
    if not rows:
        return _clip(raw, limit)
    # 先聚合再编号：1.7.3 在空行处 continue，编号会跳号（1. 3. 4.）
    return _clip("\n".join(f"{i}. {row}" for i, row in enumerate(rows, 1)), limit)


def _entry_data(
    plugin,
    item: dict,
    q: str,
    note: str = '',
    extra_titles: list[str] | None = None,
    scope: str = '',
) -> dict[str, Any]:
    body = plugin._html_to_text(item.get("content_html") or "") or (item.get("summary") or "")
    sections = plugin._split_sections(body)
    usage = sections.get("usage") or ""
    origin = sections.get("origin") or ""
    other = sections.get("other") or ""
    if not usage and not origin:
        other = body
    raw_tags = item.get("tags")
    if isinstance(raw_tags, str):
        # 1.7.3 直接把字符串当序列迭代，[str(t) for t in "a、b"] 会把标签拆成单字。
        raw_tags = re.split(r"[、,，;；|/]", raw_tags)
    elif not isinstance(raw_tags, (list, tuple, set)):
        raw_tags = []
    tags = [str(t).strip() for t in raw_tags if str(t).strip()]
    title = str(item.get("title") or q).strip()
    aliases = item.get("aliases") if isinstance(item.get("aliases"), (list, tuple)) else []
    keywords = item.get("keywords") if isinstance(item.get("keywords"), (list, tuple)) else []
    return {
        "title": title,
        "tags": tags,
        "usage": usage.strip(),
        "origin": origin.strip(),
        "other": other.strip(),
        "note": (note or "").strip(),
        "extra": extra_titles or [],
        "slug": str(item.get("slug") or ""),
        # 线上详情自带 source_video；本地命中再去 extras 表补，老库自然为空。
        "source": plugin._source_from_item(item) or plugin._source_of(title),
        "aliases": [str(a).strip() for a in aliases if str(a).strip()],
        "keywords": [str(k).strip() for k in keywords if str(k).strip()],
    }


def _entry_text(
    plugin,
    data: dict,
    for_llm: bool = True,
    lite: bool = False,
    full: bool = False,
    *,
    source_video_line,
) -> str:
    """full=True 时不截断来源/用法/补充（猜梗公布答案用）。"""
    if lite and for_llm:
        # 预算吃紧时的轻量条目：只留标题、用法前 120 字、标签。
        lines = [f"【梗百科】{data['title']}"]
        if data["tags"]:
            lines.append("标签：" + "、".join(data["tags"]))
        if data["usage"]:
            lines.append("【怎么用 / 怎么接】\n" + plugin._clip(data["usage"], 120))
        return "\n".join(lines)
    lines = [f"【梗百科】{data['title']}"]
    show_source = bool(plugin._cfg("show_source", True))
    source = data.get("source") if isinstance(data.get("source"), dict) else {}
    age = plugin._age_label(str(source.get("published") or "")) if (for_llm and show_source) else ""
    if age:
        lines.append(age)
    if data["note"]:
        lines.append(data["note"])
    if data["tags"]:
        lines.append("标签：" + "、".join(data["tags"]))

    if for_llm:
        # 给模型看：用法在前，方便直接接梗
        if data["usage"]:
            head = "【含义】" if data.get("custom") else "【怎么用 / 怎么接】"
            lines.append(head + "\n" + plugin._clip(data["usage"], 600))
        if data["origin"]:
            lines.append("【出处（仅用于理解，别照搬）】\n" + plugin._clip(data["origin"], 450))
        if show_source:
            video = source_video_line(source)
            if video:
                lines.append("【出处视频（仅用于理解，别照搬）】" + video)
    else:
        # 给用户看：先来源，后用法
        if data["origin"]:
            origin = data["origin"] if full else plugin._clip(data["origin"], 450)
            lines.append("【来源】\n" + origin)
        if data["usage"]:
            head = "【含义】" if data.get("custom") else "【用法】"
            usage = data["usage"] if full else plugin._clip(data["usage"], 600)
            lines.append(head + "\n" + usage)
        if show_source:
            video = source_video_line(source)
            if video:
                lines.append("【出处视频】" + video)

    if data["other"]:
        other = data["other"] if full else plugin._clip(data["other"], 400)
        lines.append(other)
    if data["extra"]:
        lines.append("同批检索到的其它相关词条：" + "、".join(data["extra"]))
    lines.append(data.get("custom") or f"cnmeme.wiki/词条/{data['slug']}")
    text = "\n".join(lines)
    if not for_llm:
        # 纯文字模式不渲染 Markdown，别把 ** 原样发给用户。
        text = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
    return text


def _hit_exact(item: dict, q: str) -> bool:
    """标题精确，或 q 正好等于站上某个别名/关键词。

    只做列表成员判断，不做子串：`kskbl` 是别名，`ksk` 不是。
    标签太宽（`游戏梗` 能匹配几千条），不算精确命中。
    """
    if not isinstance(item, dict):
        return False
    query = (q or "").strip()
    if not query:
        return False
    if str(item.get("title") or "").strip() == query:
        return True
    for key in ("aliases", "keywords"):
        values = item.get(key) or []
        if isinstance(values, (list, tuple)) and query in {
            str(value).strip() for value in values
        }:
            return True
    return False


async def _search_online(
    plugin,
    query: str,
    strict: bool = False,
    scope: str = '',
    *,
    api_base,
    asyncio,
) -> dict | None:
    if await plugin._recycled_async(query):
        return None
    data = await plugin._external_for_term(query, lambda: plugin._api_get(api_base, {"q": query, "limit": 5}))
    if not data:
        return None
    items = data.get("items") or []
    # 屏蔽词等同未收录：联网结果里同名条目直接剔除，别把屏蔽词又带回来。
    items = [
        it for it in items if not plugin._is_blocked(str(it.get("title") or ""), scope)
    ]
    if not items:
        return None

    q = query.strip()
    picked = None
    hit_kind = ""  # title / alias / keyword / contains
    for it in items:
        if not plugin._hit_exact(it, q):
            continue
        picked = it
        title = str(it.get("title") or "").strip()
        aliases = it.get("aliases")
        if title == q:
            hit_kind = "title"
        elif isinstance(aliases, (list, tuple)) and q in {
            str(value).strip() for value in aliases
        }:
            hit_kind = "alias"
        else:
            hit_kind = "keyword"
        break
    if picked is None:
        # 同样只认"完整标题出现在查询里"，不做前缀式模糊匹配
        for it in items:
            title = (it.get("title") or "").strip()
            if len(title) >= 2 and title in q:
                picked = it
                hit_kind = "contains"
                break

    # 预查模式更严格：只接受标题/别名/关键词明确命中的条目，
    # 否则会把"我真的特别爱你"这种普通短句当成梗，注入无关内容。
    if picked is None and strict:
        return None

    note = ""
    if picked is None:
        picked = items[0]
        note = f"（词库里没有完全同名的条目，最接近的是「{picked.get('title')}」）\n"
    elif hit_kind == "alias":
        note = f"「{q}」是「{picked.get('title')}」的别称\n"
    elif hit_kind == "keyword":
        note = f"「{q}」是「{picked.get('title')}」的关键词之一\n"
    elif hit_kind == "contains":
        note = f"（没有同名条目，这条标题是「{picked.get('title')}」）\n"

    # 1.7.3 直接 picked["slug"]：API 返回里没有 slug 的条目会 KeyError，
    # 整条查询掉进「词库暂时查不了」的兜底，明明有 title/tags 可用。
    slug = str(picked.get("slug") or "")
    item = (await plugin._detail_cached(slug) if slug else None) or picked
    extra = None
    if hit_kind != "title":
        others = [it.get("title") for it in items if it.get("slug") != picked.get("slug")]
        extra = [t for t in others if t][:3] or None
    data = await asyncio.to_thread(plugin._entry_data, item, q, note, extra)
    data["hit_kind"] = hit_kind
    return data


async def _local_lookup(
    plugin,
    query: str,
    strict: bool = False,
    scope: str = '',
    *,
    asyncio,
    logger,
) -> dict | None:
    """本地词库命中则秒回；命中但库里没正文时才补一次 API。"""
    def read_local():
        title = plugin._local_match(query, scope=scope)
        if not title:
            return None, "", ""
        note = "" if title.strip() == query.strip() else f"（没有同名条目，这条标题是「{title}」）\n"
        conn = plugin._db()
        if conn is None:
            return None, plugin._titles.get(title, ""), note
        try:
            with contextlib.closing(conn):
                row = conn.execute(
                    "SELECT title, slug, tags, usage, origin, other, summary "
                    "FROM memes WHERE title = ?", (title,)
                ).fetchone()
            if row:
                data = plugin._db_row_data(row)
                if note:
                    data["note"] = note
                return data, "", ""
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 读词库失败: {exc}")
        return None, "", ""

    data, slug, note = await asyncio.to_thread(read_local)
    if data is not None or not slug:
        return data
    item = await plugin._detail_cached(slug)
    return await asyncio.to_thread(plugin._entry_data, item, query, note) if item else None


async def _find(plugin, query: str, strict: bool = False, scope: str = '') -> dict | None:
    if plugin._is_blocked(query, scope):
        return None
    hit = plugin._find_user_term(query, scope=scope)
    if hit:
        name, entry = hit
        return plugin._user_term_data(name, entry)
    local = await plugin._local_lookup(query, strict=strict, scope=scope)
    if local:
        return local
    return await plugin._search_online(query, strict=strict, scope=scope)


def _split_sections(text: str) -> dict[str, str]:
    """把词条正文按小标题拆开，分出「用法」「出处」「其它」。"""
    parts = re.split(r"\n##\s*", "\n" + (text or ""))
    usage, origin, other = [], [], []
    for part in parts:
        part = part.strip()
        if not part:
            continue
        head, _, rest = part.partition("\n")
        head = head.strip()
        if any(k in head for k in ("用法", "怎么用", "如何用", "例句", "接梗")):
            usage.append(rest.strip() or head)
        elif any(k in head for k in ("来源", "出处", "背景", "起源", "介绍")):
            origin.append(rest.strip() or head)
        else:
            other.append((head + "\n" + rest).strip() if rest else head)
    return {
        "usage": "\n".join(usage).strip(),
        "origin": "\n".join(origin).strip(),
        "other": "\n".join(other).strip(),
    }


async def lookup(
    plugin,
    query: str,
    strict: bool = False,
    scope: str = '',
    *,
    miss_sentinel,
) -> str:
    query = (query or "").strip()
    if not query:
        return "查询词为空。"

    cached = plugin._cache_get((scope, query))
    if cached:
        return cached

    slang = plugin._lookup_slang(query, scope=scope)
    if slang:
        text = f"【群内梗】{query}\n{slang}"
        plugin._cache_put((scope, query), text)
        return text

    # 自定义黑话优先级最高（用户自己编的，比 wiki 更贴近群）
    hit = plugin._find_user_term(query, scope=scope)
    if hit:
        name, entry = hit
        uid = str(entry.get("author") or "")
        nick = str(entry.get("author_name") or "")
        who = f"{uid} / {nick}" if (uid and nick) else (uid or nick or "群友")
        text = (f"【群内黑话】{name}\n{entry.get('meaning', '')}\n（由 {who} 定义）")
        plugin._cache_put((scope, query), text)
        return text

    # 先查本地全量字典（毫秒级），未命中再走在线检索
    data = await plugin._find(query, strict=strict, scope=scope)
    if data:
        text = plugin._entry_text(data, for_llm=True)
        plugin._cache_put((scope, query), text)
        return text

    return f"{miss_sentinel}「{query}」。这可能是刚出现的新梗、群内自造词，或者拼写不对。"


async def _api_get(
    plugin,
    url: str,
    params: dict[str, Any] | None = None,
    *,
    asyncio,
    logger,
    retry_after,
) -> dict | None:
    session = await plugin._get_session()
    for attempt in range(2):
        try:
            async with session.get(url, params=params) as resp:
                if resp.status == 200:
                    return await resp.json(content_type=None)
                if resp.status == 429:
                    wait = retry_after(resp.headers.get("Retry-After"), 3.0)
                    await asyncio.sleep(min(wait, 5))
                    continue
                if resp.status == 404:
                    return None
                logger.warning(f"[memewiki] HTTP {resp.status} {url}")
                return None
        except Exception as exc:
            logger.warning(f"[memewiki] 请求失败({type(exc).__name__}): {exc}")
            if attempt == 0:
                await asyncio.sleep(1)
    return None


def _strip_mentions(plugin, text: str) -> str:
    t = (text or "").strip()
    for _ in range(5):
        m = plugin._AT_MENTION.match(t)
        if not m:
            break
        t = t[m.end():].strip()
    while t.startswith("@") and (len(t) == 1 or t[1].isspace()):
        t = t[1:].lstrip()
    return t


def _wake_words(plugin) -> tuple[str, ...]:
    words = plugin._WAKE_WORDS  # 非空时优先使用显式覆盖（如单测）。
    if not words:
        try:
            words = plugin.context.get_config().get("wake_prefix", ())
        except Exception:  # noqa: BLE001
            return ()
    if isinstance(words, str):
        words = (words,)
    if not isinstance(words, (list, tuple)):
        return ()
    prefixes = (w.strip() for w in words if isinstance(w, str) and any(c.isalnum() for c in w))
    return tuple(sorted(prefixes, key=len, reverse=True))


def _clean_text(plugin, text: str) -> str:
    t = plugin._strip_mentions(text)
    for w in plugin._wake_words():
        if not t.startswith(w):
            continue
        rest = t[len(w):]
        if not rest:
            t = rest
            break
        # 英文唤醒词不能咬掉别的英文单词的前缀：1.7.3 会把 "dssq" 削成 "sq"。
        if w[-1].isascii() and w[-1].isalnum():
            nxt = rest[0]
            # 后面紧跟英文字母/数字/下划线 ⇒ 这是另一个单词的前缀（dssq ≠ ds+sq），
            # 不算唤醒词；紧跟中文（「ds什么梗」）、标点、空白都算真的喊了名字。
            if nxt.isascii() and (nxt.isalnum() or nxt in "_-"):
                continue
        t = rest
        break
    return t.strip(plugin._EDGE_CHARS)


def _extract_meme_query(plugin, text: str) -> str | None:
    t = plugin._clean_text(text)
    if not t:
        return None
    # 「X是什么梗」先在**没清理过的原句**上试一次：`_clean_text` 会把标题首尾的
    # `.`「」等剥掉，`.jpg 是什么梗` 会变成 `jpg 是什么梗` 就查不到了。
    raw_t = plugin._strip_mentions(text)
    m0 = plugin._ASK_PATTERN.search(raw_t)
    if m0:
        head0 = raw_t[: m0.start()].strip().strip(" ，,。.！!？?")
        if head0 and plugin._title_exists(head0):
            return head0
    # 再走「更聪明的那个」：_asked_term 会用 _ASK_ABOUT 抠出具体词并剥掉
    # 「我想知道/那个/这」这类前缀，且只认 2–10 字。
    # 只有抠出来确实是个词条才用它——否则退回下面按整句前缀切的旧路径，
    # 免得把一个本来能查到的标题切坏（「X是什么梗」实测会少命中 500 多条）。
    if plugin._ASK_ABOUT.search(t):
        smart = plugin._asked_term(t)
        if smart and plugin._title_exists(smart):
            return smart
    m = plugin._ASK_PATTERN.search(t)
    if m:
        head = t[: m.start()].strip(" ，,。.！!？?")
        head = head.strip("是").strip(" ，,。.！!？?")
        head = re.sub(r"(这个梗|那个梗|这梗|那梗|这个|那个)$", "", head).strip()
        head = re.sub(r"(到底|究竟)$", "", head).strip()
        if head in {"这", "那", "它", "他", "她", "这个", "那个", "你",
                    "这句话", "那句话", "上面", "刚才", "下文", "前面"}:
            return None
        if len(head) <= 2 and head[:1] in {"这", "那", "它", "他", "她"}:
            return None
        if 1 < len(head) <= 12:
            return head
        return None
    if plugin._BARE_PATTERN.match(t) and t not in plugin._STOP_WORDS:
        core = plugin._BARE_STRIP.sub("", t)
        if plugin._BARE_STRIP.search(t):
            # 带标点/空格：只收「有拉丁字母或数字、去标点后 ≤8 字」的
            # （「.jpg」「11-1」「6657，何时来的」）。中文+逗号基本都是句子，
            # 放进来只会白跑一次闸门和联网；这类标题由直通旁路兜底。
            if re.search(r"[A-Za-z0-9]", core) and 2 <= len(core) <= 8:
                return t
            return None
        if 2 <= len(core) <= 12 and core not in plugin._STOP_WORDS:
            return t
    return None


def _append_temp(plugin, req, text: str, *, logger) -> bool:
    try:
        from astrbot.core.agent.message import TextPart

        req.extra_user_content_parts.append(TextPart(text=text).mark_as_temp())
        return True
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 注入失败: {exc}")
        return False


def _inject(plugin, req, text: str, what: str, *, logger) -> bool:
    """注入并**检查结果**。

    以前调用方不看返回值，即使 `TextPart` 不可用（AstrBot < 4.13）也会照样打
    「预查命中并注入」，于是日志显示一切正常、模型却什么都没看到。现在失败会
    明说，并且能直接看出是哪一类资料没进去。
    """
    ok = plugin._append_temp(req, text)
    if not ok:
        logger.warning(
            f"[memewiki] 注入失败（{what}）：模型看不到这段资料。"
            "若 AstrBot 低于 4.13（不支持 extra_user_content_parts），请升级或关闭本插件"
        )
    return ok


def _style_of(plugin, scope: str = '') -> str:
    raw = str(plugin._setting(scope, "reply_style", "joke") or "joke").strip().lower()
    raw = {"接梗": "joke", "玩梗": "meme", "不懂": "plain"}.get(raw, raw)
    return raw if raw in plugin._STYLE_LABELS else "joke"


def _fit_hint(hint: str, limit: int) -> str:
    if limit <= 0:
        return ""
    if len(hint) <= limit:
        return hint
    cut = hint.rfind("\n", 0, max(1, limit - 1))
    if cut < limit // 2:
        cut = limit
    return hint[:cut].rstrip() + "\n…（内容过长已省略）"


def _budget_hint(plugin, hint: str, remaining: int | None) -> str:
    """按剩余预算裁剪；None = 不限。"""
    if remaining is None:
        return hint
    if remaining <= 0:
        plugin._metric("inject.skipped")
        return ""
    fitted = plugin._fit_hint(hint, remaining)
    if len(fitted) < len(hint):
        plugin._metric("inject.trimmed")
    return fitted


def _guidance_text(plugin, scope: str = '') -> str:
    """内置使用规则：不依赖用户改人设。"""
    custom = str(plugin._cfg("guidance_text") or "").strip()
    if custom:
        return custom
    style = plugin._style_of(scope)
    if style == "plain":
        return (
            "[梗百科·内置用法，长期有效]\n"
            "你不熟悉网络梗，也不要假装懂。用户没明确问梗时不要主动解释或玩梗；\n"
            "被问到时只按资料回答，资料没有就说不知道。不要编，也不要把两个不相干的梗拼一起。"
        )
    base = (
        "[梗百科·内置用法，长期有效]\n"
        "1. 看到你没有十足把握的网络新词、梗、缩写、黑话，先调 `search_meme_wiki` 查，别硬猜、别编；\n"
        "2. 查到之后**先接梗、别科普**：照着词条里的【怎么用/怎么接】用一句，像本来就会；\n"
        "3. 只有对方明确问「这是什么梗/啥意思」才解释出处，一两句就够，不要念词条；\n"
        "4. 查不到就说不知道，不要把两个不相干的梗拼一起；\n"
        "5. 说话用短句，别用「首先/其次/希望对你有帮助」这类客服腔。"
    )
    if style == "meme":
        base += "\n6. 可以主动抛一个相关梗或接龙，最多两句；拿不准的梗别硬编。"
    return base


def _miss_hint(plugin, query: str, scope: str = '') -> str:
    """词库没收录时的兜底提示：让模型用 AstrBot 自带的搜索工具去查。"""
    if plugin._style_of(scope) == "plain":
        return (
            f"[梗百科] 词库里没有收录「{query}」。\n"
            "只按资料回答；没有资料就说不知道，不要玩梗、不要编。\n"
            "如果对方明确在问这个词，可以用可用的网页搜索工具查一下；搜不到就直说。"
        )
    return (
        f"[梗百科] 词库里没有收录「{query}」。\n"
        "如果这个词看起来像网络梗/缩写/黑话，而你也不确定它的意思：\n"
        "1. 先调用你可用的网页搜索工具（例如 web_search_deepseek / web_search_baidu 等）查一下，再决定怎么回；\n"
        "2. 搜不到、或者搜索结果里没有明确说法，就老实说不知道，或者反问一句「这什么梗」；\n"
        "3. **绝对不要硬解释、也不要把两个不相干的梗拼在一起**——装懂比不知道更糟。"
    )


_RECYCLED_SEARCH = object()


async def _astrbot_search_status(
    plugin,
    event: AstrMessageEvent,
    query: str,
    *,
    asyncio,
    logger,
    search_clip,
) -> tuple[str, str]:
    """执行 AstrBot 网页搜索并区分结果状态：ok / empty / unavailable / error。"""
    try:
        from types import SimpleNamespace

        try:
            from astrbot.core.astr_agent_runtime.tools import web_search_tools as wst
        except ImportError:
            try:
                from astrbot.core.tools import web_search_tools as wst
            except ImportError as exc:
                logger.warning(f"[memewiki] AstrBot 搜索模块导入失败: {exc}")
                return "unavailable", ""

        cfg = plugin.context.get_config(umo=event.unified_msg_origin)
        ps = cfg.get("provider_settings", {}) if cfg else {}
        if not ps.get("web_search"):
            logger.warning("[memewiki] AstrBot 搜索不可用: 网页搜索总开关未开启")
            return "unavailable", ""
        provider = str(ps.get("websearch_provider") or "").strip().lower()
        tool_map = {
            "deepseek": "DeepSeekWebSearchTool",
            "baidu_ai_search": "BaiduWebSearchTool",
            "baidu": "BaiduWebSearchTool",
            "tavily": "TavilyWebSearchTool",
            "serpapi": "SerpApiWebSearchTool",
            "brave": "BraveWebSearchTool",
            "bocha": "BochaWebSearchTool",
            "exa": "ExaWebSearchTool",
            "firecrawl": "FirecrawlWebSearchTool",
            "anysearch": "AnySearchWebSearchTool",
        }
        cls_name = tool_map.get(provider)
        if not cls_name or not hasattr(wst, cls_name):
            logger.warning(
                f"[memewiki] AstrBot 搜索不可用: provider 未映射或工具缺失 ({provider or '-'})"
            )
            return "unavailable", ""
        shim = SimpleNamespace(
            context=SimpleNamespace(event=event, context=plugin.context)
        )
        tool = getattr(wst, cls_name)()
        timeout = float(plugin._cfg("search_timeout", 6) or 6)
        res = await asyncio.wait_for(
            plugin._external_for_term(
                query,
                lambda: tool.call(shim, query=query, count=5),
                _RECYCLED_SEARCH,
            ),
            timeout=timeout,
        )
        if res is _RECYCLED_SEARCH:
            return "unavailable", ""
        text = str(res or "").strip()
        if text.startswith("Error"):
            logger.warning(f"[memewiki] AstrBot 搜索返回错误({provider}): {text[:120]}")
            return "error", ""
        if not text:
            logger.info(f"[memewiki] AstrBot 搜索无结果({provider}): {query}")
            return "empty", ""
        clipped = plugin._humanize_search(text, search_clip)
        logger.info(
            f"[memewiki] AstrBot 搜索命中({provider}): {query} → 原始 {len(text)} 字，注入 {len(clipped)} 字"
        )
        # 摘要可供当前回复阅读，但归档必须保留搜索工具原始材料及 URL。
        return "ok", text[:12000]
    except asyncio.TimeoutError:
        logger.warning(f"[memewiki] AstrBot 搜索超时: {query}")
        return "error", ""
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] AstrBot 搜索失败({type(exc).__name__}): {exc}")
        return "error", ""


async def _astrbot_search(
    plugin,
    event: AstrMessageEvent,
    query: str,
    *,
    asyncio,
    logger,
    search_clip,
) -> str:
    """优先用 AstrBot 自带的搜索（用户在 AstrBot 里配好的那个 provider）。"""
    status, text = await _astrbot_search_status(
        plugin, event, query, asyncio=asyncio, logger=logger, search_clip=search_clip
    )
    return text if status == "ok" else ""


def _astrbot_search_ready(plugin) -> tuple[bool, str]:
    """检查 AstrBot 那边有没有配好搜索，返回 (是否可用, 原因)。"""
    try:
        cfg = plugin.context.get_config()
        ps = cfg.get("provider_settings", {}) if cfg else {}
        if not ps.get("web_search"):
            return False, "AstrBot 的「网页搜索」总开关是关的"
        provider = str(ps.get("websearch_provider") or "").strip()
        if not provider:
            return False, "AstrBot 没选搜索服务商"
        key_field = {
            "deepseek": "websearch_deepseek_key",
            "baidu_ai_search": "websearch_baidu_app_builder_key",
            "baidu": "websearch_baidu_app_builder_key",
            "tavily": "websearch_tavily_key",
            "serpapi": "websearch_serpapi_key",
            "brave": "websearch_brave_key",
            "bocha": "websearch_bocha_key",
            "exa": "websearch_exa_key",
            "firecrawl": "websearch_firecrawl_key",
            "anysearch": "websearch_anysearch_key",
        }.get(provider)
        if key_field:
            value = ps.get(key_field)
            has_key = bool(value) if isinstance(value, (list, tuple)) else bool(str(value or "").strip())
            if not has_key:
                return False, f"AstrBot 选的是 {provider}，但没填对应的 API Key"
        return True, provider
    except Exception as exc:  # noqa: BLE001
        return False, f"读取 AstrBot 配置失败: {exc}"


async def _search_fallback_status(plugin, event: AstrMessageEvent, query: str) -> tuple[str, str]:
    """只用 AstrBot 已配置的搜索，并返回执行状态 (status, text)。"""
    if await plugin._recycled_async(query) or not plugin._allow_plugin_search(plugin._search_mode()):
        return "unavailable", ""
    inst_dict = getattr(plugin, "__dict__", {})
    if "_astrbot_search" in inst_dict:
        text = await plugin._astrbot_search(event, query)
        return ("ok", text) if text else ("empty", "")
    if hasattr(plugin, "_astrbot_search_status"):
        return await plugin._astrbot_search_status(event, query)
    text = await plugin._astrbot_search(event, query)
    return ("ok", text) if text else ("empty", "")


async def _search_fallback(plugin, event: AstrMessageEvent, query: str) -> str:
    """只用 AstrBot 已配置的搜索；插件自己不再维护 key。"""
    status, text = await _search_fallback_status(plugin, event, query)
    return text if status == "ok" else ""


def _load_state(plugin, *, logger) -> None:
    try:
        if plugin._state_path.exists():
            # 配置文件可能是 Windows 记事本存出来的 UTF-8 BOM 版本。
            raw = json.loads(plugin._state_path.read_text(encoding="utf-8-sig"))
            # 1.7.3 直接 plugin._state = json.loads(...)：文件里是 [] / "x" / 数字时
            # 后面所有 plugin._state.get(...) 都会 AttributeError，整个插件跟着挂。
            if isinstance(raw, dict):
                plugin._state = raw
            else:
                logger.warning("[memewiki] 开关状态文件不是 JSON 对象，已忽略并重建")
                plugin._state = {}
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 读取开关状态失败: {exc}")
        plugin._state = {}


def _state_lock(plugin):
    """P3：_state 的短临界区锁（只护内存读写与序列化，不跨 I/O）。"""
    lock = getattr(plugin, "_state_lock", None)
    if lock is None:
        lock = plugin.__dict__.setdefault("_state_lock", threading.Lock())
    return lock


def _next_state_seq(plugin) -> int:
    seq = int(plugin.__dict__.get("_state_seq", 0) or 0) + 1
    plugin._state_seq = seq
    return seq


def _write_state_text(plugin, payload: str, seq: int, *, write_text, logger) -> None:
    """按序号串行写盘；较旧快照晚拿到写锁时跳过，避免覆盖更新的状态。"""
    try:
        with plugin._state_write_lock:
            if seq < int(plugin.__dict__.get("_state_seq_written", 0) or 0):
                return
            write_text(plugin._state_path, payload)
            plugin._state_seq_written = seq
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 保存开关状态失败: {exc}")


def _save_state(plugin, *, logger, write_text) -> None:
    try:
        # 1.7.3 直接 write_text：写到一半断电/被杀会留下半截 JSON，下次启动全丢。
        # P3：短锁内取快照，写盘由 _state_write_lock 串行，不在 I/O 期间占用 _state_lock。
        with _state_lock(plugin):
            seq = _next_state_seq(plugin)
            payload = json.dumps(plugin._state, ensure_ascii=False, indent=2)
        _write_state_text(plugin, payload, seq, write_text=write_text, logger=logger)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 保存开关状态失败: {exc}")


def _search_hint(plugin, query: str, ref: str, *, search_clip) -> str:
    ref = plugin._humanize_search(ref, search_clip)
    return (
        f"[梗百科·网络检索结果·仅供参考]\n"
        f"词库没收录「{query}」，下面是从网上搜到的内容：\n\n{ref}\n\n"
        "要求：\n"
        "1. 用和这个词相关的信息回答，但**不要整段照抄**，用你自己的话说；\n"
        "2. 搜索结果不一定准，如果几种说法互相矛盾、或者明显和梗无关，就说「没查到靠谱的说法」；\n"
        "3. 不要编、不要把两个不相干的梗拼在一起。"
    )


def _no_search_hint(plugin, query: str) -> str:
    """消息太长、不触发联网时的轻提示：别硬解释就行。"""
    return (
        f"[梗百科] 词库里没有「{query}」。这条消息太长，没有联网查。\n"
        "如果不确定它是什么意思：别硬解释、别编，最多反问一句「这什么梗」，或者顺着上下文别接这个点。"
    )


def _remember_hit(plugin, query: str, ref: str, now: float, scope: str = '') -> None:
    """记住这次的搜索结果：10 分钟内同一个词直接复用，不再联网。"""
    plugin._hit_cache[(scope, query)] = (now + plugin._HIT_TTL, ref)
    # 1.7.3 只在 len>400 时「清已经过期的」，可缓存里的都还没过期——
    # 结果就是永远清不掉，上限形同虚设。这里补一步按过期时间硬淘汰。
    if len(plugin._hit_cache) > 400:
        for k, (exp, _) in list(plugin._hit_cache.items()):
            if exp <= now:
                plugin._hit_cache.pop(k, None)
    if len(plugin._hit_cache) > 400:
        ordered = sorted(plugin._hit_cache.items(), key=lambda kv: kv[1][0])
        plugin._hit_cache = dict(ordered[-300:])


def _cache_sweep(plugin, now: float, *, prune_timed_cache, time) -> None:
    """内存缓存的统一清理：先删过期项，仍然超上限就按时间戳淘汰。

    1.7.3 这三张表都没有淘汰机制（`_remember_hit` 里那个 400 上限也只是
    「有过期项才清」），一个活跃群里各种稀奇古怪的词刷上几天就会一直涨。
    """
    if len(plugin._miss_cache) > 500:
        for k, exp in list(plugin._miss_cache.items()):
            if exp <= now:
                plugin._miss_cache.pop(k, None)
        if len(plugin._miss_cache) > 500:
            ordered = sorted(plugin._miss_cache.items(), key=lambda kv: kv[1])
            plugin._miss_cache = dict(ordered[-400:])
    if len(plugin._gate_cache) > 500:
        for k, val in list(plugin._gate_cache.items()):
            if val[0] <= now:
                plugin._gate_cache.pop(k, None)
        if len(plugin._gate_cache) > 500:
            ordered = sorted(plugin._gate_cache.items(), key=lambda kv: kv[1][0])
            plugin._gate_cache = dict(ordered[-400:])
    if len(plugin._hit_cache) > 400:
        for k, (exp, _) in list(plugin._hit_cache.items()):
            if exp <= now:
                plugin._hit_cache.pop(k, None)
        if len(plugin._hit_cache) > 400:
            ordered = sorted(plugin._hit_cache.items(), key=lambda kv: kv[1][0])
            plugin._hit_cache = dict(ordered[-300:])
    prune_timed_cache(plugin._cand_online, now, plugin._CAND_ONLINE_MAX)
    prune_timed_cache(plugin._feedback_pending, now - plugin._FEEDBACK_TTL, plugin._FEEDBACK_PENDING_MAX)
    prune_timed_cache(plugin._contrib_confirm, time.monotonic(), plugin._CONTRIB_CONFIRM_MAX)
    prune_timed_cache(plugin._pending_confirm, now, plugin._PENDING_CONFIRM_MAX)
    if plugin._report_cache:
        ttl = plugin._report_cache_seconds()
        with plugin._report_cache_lock:
            if ttl > 0:
                prune_timed_cache(plugin._report_cache, now - ttl, plugin._REPORT_CACHE_MAX)
            else:
                plugin._report_cache.clear()


def _normalize_query(plugin, query: str) -> str:
    """把「杂鱼杂鱼」「666666」「已取餐已取餐」这类重复折叠成基词，便于命中缓存。

    折叠前先查库：库里有原词（`BanBanBan`、`OIOIOI`、`你好你好你好`）就别折，
    否则会把一个真标题折成半个词，甚至折到别的词条上（线上踩过 `OIOIOI`→`OI`）。
    """
    q = (query or "").strip(" ，,。.！!？?、~～")
    n = len(q)
    if n >= 4:
        # 从长到短找重复块：「已取餐已取餐」取 3 字、「666666」取 3 字、「杂鱼杂鱼」取 2 字
        for size in range(min(4, n // 2), 1, -1):
            if n % size == 0 and q == q[:size] * (n // size):
                folded = q[:size]
                # 原词本身就是标题就别折（`OIOIOI`、`你好你好你好`、`BanBanBan`）；
                # 折出来的是标题才折（`666666`→`666`）。
                if plugin._title_exists(q):
                    return q
                if plugin._title_exists(folded):
                    return folded
                return folded
    return q


def _asked_term(plugin, text: str) -> str:
    """「阿一古是什么意思」→「阿一古」；抠不出具体词就说明不是在问某个梗。"""
    m = plugin._ASK_ABOUT.search(text or "")
    if not m:
        return ""
    term = m.group("term")
    term = re.sub(
        r"^(?:我想知道|想问一下|想问下|想问|问一下|问下|请问|那个|这个|这|那)", "", term
    )
    term = term.strip(" 的是「」『』“”\"'《》")
    if not (2 <= len(term) <= 10):
        return ""
    if term in plugin._TERM_MISS or term[:1] in "这那你我他她它啥":
        return ""
    return term


def _worth_search(
    plugin,
    raw: str,
    query: str,
    candidates: list[str] | None = None,
) -> bool | None:
    """本地词库没收录时，判断这条查询值不值得联网查。

    返回三态（委托给 5 层闸门 gate.py）：
    - True：明确在问某个词 / 已知梗模板 / 高分短词 → 直接查，不问 LLM
    - False：结构/语义上明显不是梗词（问候、问句、祈使、闲聊、噪音）→ 直接拦
    - None：灰区短词 → 交给 L4 LLM 守门人（先判后搜 + Fail-Closed）
    """
    try:
        max_n = int(plugin._cfg("search_max_chars", 10) or 10)
    except (TypeError, ValueError):
        max_n = 10
    max_n = max(2, min(max_n, 20))
    mode = plugin._gate_mode() if hasattr(plugin, "_gate_mode") else "llm"
    decision = gate.evaluate(
        raw,
        query,
        max_chars=max_n,
        gate_mode=mode,
        prefix_hits=candidates or (),
        asked_term_fn=getattr(plugin, "_asked_term", None),
    )
    if decision.action == "allow":
        return True
    if decision.action == "reject":
        return False
    return None


def _gate_mode(plugin) -> str:
    mode = str(plugin._cfg("gate_mode", "llm") or "llm").strip().lower()
    return mode if mode in ("llm", "rules", "off") else "llm"


def _gate_timeout(plugin) -> float:
    try:
        return max(0.3, min(float(plugin._cfg("gate_timeout", 1.2) or 1.2), 5.0))
    except (TypeError, ValueError):
        return 1.2


def _provider_identity(provider: Any) -> str:
    if provider is None:
        return ""
    meta = getattr(provider, "meta", None)
    if callable(meta):
        try:
            meta = meta()
        except Exception:  # noqa: BLE001
            meta = None
    pid = getattr(meta, "id", None) if meta is not None else None
    if not pid:
        pid = getattr(provider, "id", None) or getattr(provider, "provider_id", None)
    return str(pid or "").strip()


def _pick_gate_providers(plugin, *, logger) -> list[tuple[str, Any]]:
    """解析模型候选链：首选(gate_provider_id) → 备用(fallback_provider_id) → 默认主模型（自动去重）。"""
    if "_pick_gate_provider" in getattr(plugin, "__dict__", {}):
        picked = plugin._pick_gate_provider()
        if picked is None:
            return []
        label = _provider_identity(picked) or "custom"
        return [(label, picked)]

    gate_pid = str(plugin._cfg("gate_provider_id") or "").strip()
    fallback_pid = str(plugin._cfg("fallback_provider_id") or "").strip()
    ctx = getattr(plugin, "context", None)
    if ctx is None:
        return []

    slots: list[tuple[str, Any]] = []
    if gate_pid:
        slots.append((gate_pid, lambda pid=gate_pid: ctx.get_provider_by_id(pid)))
    else:
        slots.append(("主模型", lambda: ctx.get_using_provider()))
    if fallback_pid:
        slots.append((fallback_pid, lambda pid=fallback_pid: ctx.get_provider_by_id(pid)))
    if gate_pid:
        slots.append(("主模型", lambda: ctx.get_using_provider()))

    resolved: list[tuple[str, Any]] = []
    seen_ids: set[str] = set()
    seen_objs: set[int] = set()
    tried_pids: set[str] = set()

    for label, getter in slots:
        if label != "主模型":
            if label in tried_pids:
                continue
            tried_pids.add(label)
        try:
            prov = getter()
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 获取模型 {label} 失败: {exc}")
            continue
        if prov is None:
            if label != "主模型":
                logger.warning(f"[memewiki] 模型 {label} 不可用或未找到，尝试下一候选")
            continue
        ident = _provider_identity(prov)
        if ident and ident in seen_ids:
            continue
        if id(prov) in seen_objs:
            continue
        if label != "主模型":
            seen_ids.add(label)
        if ident:
            seen_ids.add(ident)
        seen_objs.add(id(prov))
        resolved.append((ident or label, prov))
    return resolved


def _pick_gate_provider(plugin, *, logger):
    """兼容旧接口：返回候选链中的第一个可用 provider。"""
    candidates = _pick_gate_providers(plugin, logger=logger)
    return candidates[0][1] if candidates else None


async def _call_provider_chain(
    plugin,
    query: str,
    *,
    prompt: str,
    system_prompt: str,
    timeout: float,
    what: str,
    asyncio,
    logger,
    parser: Callable[[str], Any] | None = None,
) -> tuple[str, Any]:
    """按「首选 → 备用 → 默认主模型」候选链依次调用并解析输出。"""
    if hasattr(plugin, "_pick_gate_providers") and "_pick_gate_provider" not in getattr(plugin, "__dict__", {}):
        candidates = plugin._pick_gate_providers()
    else:
        candidates = _pick_gate_providers(plugin, logger=logger)
    if not candidates:
        logger.warning(f"[memewiki] {what}无可用模型（首选/备用/主模型均未就绪）: {query}")
        return "unavailable", None
    saw_timeout = False
    saw_invalid = False
    for idx, (label, provider) in enumerate(candidates):
        try:
            resp = await asyncio.wait_for(
                plugin._external_for_term(
                    query,
                    lambda prov=provider: prov.text_chat(
                        prompt=prompt,
                        contexts=[],
                        system_prompt=system_prompt,
                        extra_user_content_parts=[],
                    ),
                ),
                timeout=timeout,
            )
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            saw_timeout = True
            logger.warning(f"[memewiki] {what}超时（模型={label}, {timeout:.1f}s）: {query}")
            continue
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] {what}调用失败（模型={label}, {type(exc).__name__}）: {exc}")
            continue
        text = (getattr(resp, "completion_text", "") or "").strip()
        if not text:
            saw_invalid = True
            logger.warning(f"[memewiki] {what}返回空文本（模型={label}）: {query}")
            continue
        parsed = parser(text) if parser is not None else text
        if parsed is None or parsed == "":
            saw_invalid = True
            logger.warning(f"[memewiki] {what}输出格式不合格（模型={label}）: {query}")
            continue
        if idx > 0:
            logger.info(f"[memewiki] {what}已回退到模型 {label}: {query}")
        return "ok", parsed
    if saw_timeout:
        return "timeout", None
    if saw_invalid:
        return "invalid", None
    return "error", None


def _parse_gate_json(text: str) -> tuple[bool, str] | None:
    stripped = (text or "").strip()
    fence = re.search(r"```(?:json)?\s*\n?(.*?)\n?```", stripped, re.I | re.S)
    if fence and "{" in fence.group(1):
        stripped = fence.group(1).strip()
    m = re.search(r"\{.*\}", stripped, re.S)
    if not m:
        return None
    try:
        data = json.loads(m.group(0))
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict) or "lookup" not in data:
        return None
    return bool(data.get("lookup")), str(data.get("term") or "").strip()


async def _gate_llm(
    plugin,
    raw: str,
    query: str,
    candidates: list[str] | None = None,
    scope: str = '',
    *,
    asyncio,
    logger,
    time,
) -> tuple[bool | None, str]:
    """LLM 守门人：先判后搜，全链路失败/超时按 Fail-Closed 拒绝。

    返回 `(allow, term)`：
    - `(True, term)`：放行联网/选候选
    - `(False, "")`：拒绝（含规则判定不查、全链路无可用模型/超时/异常 Fail-Closed）
    - `(None, "")`：仅在 `gate_mode != "llm"` 时表示未启用 LLM 判定
    """
    if await plugin._recycled_async(query):
        return False, ""
    if plugin._gate_mode() != "llm":
        return None, ""
    cands = [c for c in (candidates or []) if c][:6]
    raw_key = hashlib.sha1((raw or "").encode("utf-8", "replace")).hexdigest()[:16]
    key = f"{scope}\x00{query}\x00{raw_key}\x00{'|'.join(cands)}"
    now = time.time()
    cached = plugin._gate_cache.get(key)
    if cached and cached[0] > now:
        return cached[1], cached[2]
    prompt = f"消息：{raw.strip()[:200]}"
    if cands:
        prompt += (
            "\n词库里和它开头相同的条目：" + " / ".join(cands) + "\n"
            "如果消息指的是其中某一条，term 就填那条的原文；否则按你自己的判断。"
        )
    status, parsed = await _call_provider_chain(
        plugin,
        query,
        prompt=prompt,
        system_prompt=plugin._GATE_PROMPT,
        timeout=plugin._gate_timeout(),
        what="守门人",
        asyncio=asyncio,
        logger=logger,
        parser=_parse_gate_json,
    )
    if status != "ok" or parsed is None:
        logger.warning(f"[memewiki] 守门人 Fail-Closed 拒绝（{status}）: {query}")
        return False, ""
    allow, term = parsed
    try:
        ttl = float(plugin._cfg("gate_cache_ttl", 600) or 600)
    except (TypeError, ValueError):
        ttl = 600.0
    plugin._gate_cache[key] = (now + max(0.0, ttl), allow, term)
    extra = f" 候选={cands}" if cands else ""
    logger.info(
        f"[memewiki] 守门人判定 query={query} term={term or '-'} → "
        f"{'查' if allow else '不查'}{extra}"
    )
    return allow, term


def _local_term_block(plugin, *texts: str, scope: str = '') -> str:
    """群内黑话/群梗兜底：闸门想拦，但本地其实认识这个词，就别拦。

    检查两处：`user_terms`（/黑话 记的）和 `slang`（随插件带的群梗表）。
    线上教训：「猛攻区」是群内术语，模型判成「不查」，白丢一次真梗；
    只要有人把它记进黑话表，这里就能兜住，不用改代码。
    """
    for text in texts:
        if not text:
            continue
        hit = plugin._find_user_term(text, scope=scope)
        if hit:
            name, entry = hit
            return f"【群内黑话】{name}\n{entry.get('meaning', '')}"
        slang = plugin._lookup_slang(text, scope=scope)
        if slang:
            return f"【群内梗】{text}\n{slang}"
    return ""


def _inject_deadline(plugin) -> float:
    """预查多久之内还有意义。超时的注入没用（回复早发出去了），还会污染上下文。"""
    try:
        value = float(plugin._cfg("inject_deadline", 6.0))
    except (TypeError, ValueError):
        value = 6.0
    return max(0.0, value)


def _related_titles(plugin, tags: list, exclude: str, scope: str = '') -> list[str]:
    """meme 风格：从标签里找最多 2 个其它标题，只给标题省预算。"""
    if not tags:
        return []
    conn = plugin._db()
    if conn is None:
        return []
    out: list[str] = []
    try:
        for tag in tags[:4]:
            tag = str(tag or "").strip()
            if not tag or tag == "群内黑话" or len(tag) > 20:
                continue
            try:
                rows = conn.execute(
                    "SELECT title FROM memes WHERE tags LIKE ? AND title <> ? LIMIT 4",
                    (f"%{tag}%", exclude),
                ).fetchall()
            except Exception:  # noqa: BLE001
                break
            for row in rows:
                title = str(row[0])
                if title == exclude or title in out:
                    continue
                if plugin._is_blocked(title, scope):
                    continue
                out.append(title)
                if len(out) >= 2:
                    return out
    finally:
        conn.close()
    return out


async def _lookup_fast(plugin, query: str, scope: str = '', lite: bool = False, *, asyncio) -> str:
    """只查本地：群内梗 / 自定义黑话 / 别名 / 内置词典。毫秒级，不联网。"""
    query = (query or "").strip()
    if not query:
        return ""
    slang = plugin._lookup_slang(query, scope=scope)
    if slang:
        return f"【群内梗】{query}\n{slang}"
    hit = plugin._find_user_term(query, scope=scope)
    if hit:
        name, entry = hit
        uid = str(entry.get("author") or "")
        nick = str(entry.get("author_name") or "")
        who = f"{uid} / {nick}" if (uid and nick) else (uid or nick or "群友")
        return f"【群内黑话】{name}\n{entry.get('meaning', '')}\n（由 {who} 定义）"
    data = await plugin._local_lookup(query, strict=True, scope=scope)
    if data:
        text = plugin._entry_text(data, for_llm=True, lite=lite)
        if not lite and plugin._style_of(scope) == "meme":
            rel = await asyncio.to_thread(
                plugin._related_titles, data.get("tags") or [], query, scope
            )
            if rel:
                text += "\n相关梗（只给标题）：" + "、".join(rel)
        return text
    # 别名：群里叫「mj」，库里的标题是「MJ」。别名表坏了也不影响上面两条路。
    target = plugin._alias_target(query, scope)
    if target and target != query and not plugin._is_blocked(target, scope):
        data = await plugin._local_lookup(target, strict=True, scope=scope)
        if data:
            return f"（「{query}」是「{target}」的别名）\n" + plugin._entry_text(
                data, for_llm=True, lite=lite
            )
    # 唯一前缀候选：说「杂鱼」其实指的是「杂鱼健身」。只在只有一个候选时才猜，
    # 两个以上交给守门人挑（见 prefetch_meme），免得把不相干的条目塞进去。
    cands = await asyncio.to_thread(plugin._prefix_candidates, query, limit=2, scope=scope)
    if len(cands) == 1:
        data = await plugin._local_lookup(cands[0], strict=True, scope=scope)
        if data:
            return (
                f"（词库里没有「{query}」这个条目，最接近的是「{cands[0]}」）\n"
                + plugin._entry_text(data, for_llm=True, lite=lite)
            )
    return ""


def _dict_hint(plugin, query: str, text: str, scope: str = '') -> str:
    style = plugin._style_of(scope)
    prefix = {
        "joke": "优先接梗、不要解释典故，除非用户明确问出处。",
        "meme": "可以顺着这个梗接一句，并主动带出相关梗；别科普。",
        "plain": "只按资料回答，不要玩梗，不要编。",
    }[style]
    return (
        "[梗词库内部资料·仅用于理解，禁止原样输出]\n"
        f"这是「{query}」的资料。{prefix}\n"
        "照着资料里的说法、动作或句式，用你自己的口气回一句；"
        "不要复述标题、标签、来源，不要整段照抄，也不要说\"我查了一下\"。\n\n" + text
    )


async def _network_stage(
    plugin,
    event: AstrMessageEvent,
    query: str,
    mode: str,
    now: float,
    scope: str = '',
    *,
    asyncio,
    fast_timeout,
    logger,
    miss_sentinel,
    time,
) -> str:
    """本地没收录时走一趟联网，返回要注入的文本（"" = 不注入）。

    命中就返回词条注入块；没命中按模式返回「可以自己搜」的提示或 ""。
    这个协程可能被闸门取消，所以**不要在这里写 req**，只返回文本。
    """
    if await plugin._recycled_async(query):
        return ""
    # ③ 10 分钟内的重复查询：搜到过就复用结果，没搜到就别再联网。
    #    群里连着刷「杂鱼」「杂鱼杂鱼」「666」时，这一段能省掉大半搜索。
    if plugin._allow_plugin_search(mode):
        hit = plugin._hit_cache.get((scope, query))
        if hit and hit[0] > now:
            logger.info(
                f"[memewiki] 命中搜索缓存: {query}（还剩 {int(hit[0] - now)}s，0ms）"
            )
            return plugin._search_hint(query, hit[1])
    if plugin._miss_cache.get((scope, query), 0) > now:
        logger.info(
            f"[memewiki] 10 分钟内查过没结果，跳过重复联网: {query}（模式={mode}）"
        )
        if mode == "off":
            return plugin._no_search_hint(query)
        if plugin._allow_model_hint(mode):
            return plugin._miss_hint(query, scope=scope)
        return ""
    # ③.5 存档里记过「搜过没结果」：短期内不再重复搜，省一次网络请求。
    if plugin._archive_enabled() and plugin._archive_miss_ttl() > 0:
        neg = await asyncio.to_thread(plugin._archive_get, query, plugin._archive_miss_ttl())
        if neg and neg["status"] == "miss":
            logger.info(
                f"[memewiki] 存档记录：{neg['age'] / 3600:.0f} 小时前搜过没结果，跳过联网: {query}"
            )
            if mode == "off":
                return plugin._no_search_hint(query)
            if plugin._allow_model_hint(mode):
                return plugin._miss_hint(query, scope=scope)
            return ""
    t0 = time.time()
    try:
        text = await asyncio.wait_for(
            plugin.lookup(query, strict=True, scope=scope), timeout=fast_timeout
        )
    except asyncio.TimeoutError:
        plugin._miss_cache[(scope, query)] = now + plugin._MISS_TTL
        # 这是正常的降级分支，不应作为面向用户的错误暴露。预查失败后
        # 主对话照常继续；10 分钟内同词也不会重复联网。
        logger.info(f"[memewiki] 预查网络较慢，已静默跳过（>{fast_timeout}s）: {query}")
        return ""
    if await plugin._recycled_async(query):
        return ""
    cost_ms = (time.time() - t0) * 1000
    if not text or text.startswith(miss_sentinel):
        plugin._metric("prefetch.miss")
        if mode == "off":
            plugin._miss_cache[(scope, query)] = now + plugin._MISS_TTL
            logger.info(f"[memewiki] 预查未命中: {query}，不联网（模式={mode}）")
            return plugin._no_search_hint(query)
        if mode == "model":
            plugin._miss_cache[(scope, query)] = now + plugin._MISS_TTL
            logger.info(f"[memewiki] 预查未命中: {query}，交给模型自己搜")
            return plugin._miss_hint(query, scope=scope)
        inst_dict = getattr(plugin, "__dict__", {})
        if "_search_fallback" in inst_dict:
            ref = await plugin._search_fallback(event, query)
            search_status = "ok" if ref else "empty"
        elif hasattr(plugin, "_search_fallback_status"):
            search_status, ref = await plugin._search_fallback_status(event, query)
        else:
            search_status, ref = await _search_fallback_status(plugin, event, query)
        if await plugin._recycled_async(query):
            return ""
        if search_status == "ok" and ref:
            plugin._remember_hit(query, ref, now, scope=scope)
            if plugin._archive_hint_usable(query, ref):
                plugin._schedule_search_summary(query, ref, scope)
            else:
                logger.info(f"[memewiki] 搜索结果像另一件事，不入档: {query}")
            logger.info(f"[memewiki] 预查未命中: {query} ({cost_ms:.0f}ms)，搜索兜底命中")
            plugin._metric("prefetch.online")
            return plugin._search_hint(query, ref)
        # 存档里还有更早的「搜到过」，虽然过期了，总比什么都没有强
        stale = await asyncio.to_thread(plugin._archive_get, query) if plugin._archive_enabled() else None
        if stale and stale["status"] == "ok" and stale["hint"]:
            logger.info(
                f"[memewiki] 这次没搜到，回退 {stale['age'] / 86400:.0f} 天前的存档: {query}"
            )
            return plugin._archive_hint(
                query, stale["hint"], stale["age"], stale["source"], stale=True
            )
        # 仅在确实执行搜索且 0 命中（empty）时才落盘 status='miss'；故障/超时/未配置绝不污染档案。
        if search_status == "empty":
            plugin._miss_cache[(scope, query)] = now + plugin._MISS_TTL
            await asyncio.to_thread(plugin._archive_put, query, "", "miss", status="miss")
            if mode == "auto":
                logger.info(
                    f"[memewiki] 预查未命中: {query} ({cost_ms:.0f}ms)，搜索也没结果，提示模型自己搜"
                )
                return plugin._miss_hint(query, scope=scope)
            logger.info(
                f"[memewiki] 预查未命中: {query} ({cost_ms:.0f}ms)，搜索没结果（模式={mode}，不提示）"
            )
            return ""
        logger.warning(
            f"[memewiki] 预查搜索状态={search_status}，跳过写入 miss 档案: {query}"
        )
        if mode == "auto":
            return plugin._miss_hint(query, scope=scope)
        return ""
    logger.info(f"[memewiki] 预查命中: {query} ({len(text)} 字, {cost_ms:.0f}ms)")
    plugin._metric("prefetch.online")
    await asyncio.to_thread(plugin._archive_put, query, text, "dict")
    return plugin._dict_hint(query, text, scope=scope)
