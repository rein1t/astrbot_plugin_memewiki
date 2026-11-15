#!/usr/bin/env python3
"""把抓好的词条打包成随插件分发的 SQLite 数据库。

用法：
    python scripts/pack_data.py --source /root/cnmeme --out data/memes.db

产物 `memes.db` 含两张表：
    memes(title PRIMARY KEY, slug, tags, usage, origin, other, summary)
    extras(title PRIMARY KEY, bvid, video_title, creator, published,
           updated_at, aliases, keywords)
以及 meta(built_at, count, extras_count)。

「用法 / 出处」在这里就拆好，运行时不用再解析 HTML；`extras` 存站上给出的
视频出处与别名/关键词，运行时按标题一次查询，老库没有这张表时自动降级。
"""

from __future__ import annotations

import argparse
import html as htmllib
import json
import os
import re
import sqlite3
import sys
import time
import urllib.parse
from pathlib import Path

# 与 sync_memes.MAX_NAME_BYTES 保持一致：超过这个字节数的详情文件名，
# 同步时就被有意跳过（不缓存），打包时应视为「没有详情」而不是损坏。
MAX_NAME_BYTES = 240

# 详情缺失时的正文保护：从「可信基线」补已知正文，而不是把已有词条退化成
# 只有列表摘要。基线优先级：本次要覆盖的旧运行库 > 随包兜底库。
# 注意只在「详情确实没有」时补；详情存在（哪怕内容被上游真实清空）一律用新值。
_BODY_COLUMNS = ("slug", "tags", "usage", "origin", "other", "summary")
_EXTRAS_COLUMNS = ("bvid", "video_title", "creator", "published", "updated_at", "aliases", "keywords")

# 回收站墓碑与同步脚本共用同一份键规则；单独跑 pack 时导入失败就退化成
# 「不判回收」（基线只补当前列表内的词条，不会凭空增条）。
try:  # noqa: SIM105
    if str(Path(__file__).resolve().parent.parent) not in sys.path:
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from recycle_guard import recycle_key  # type: ignore
except Exception:  # noqa: BLE001
    def recycle_key(value):  # type: ignore[misc]
        return str(value or "").strip().casefold()


def _fs_path(path) -> str:
    r"""Windows 长路径加 `\\?\` 前缀；POSIX 原样返回。

    详情文件名是 slug 的 percent-encoding，长 slug 的绝对路径会顶破 MAX_PATH(260)，
    这时 open() 直接失败，详情就被当成「没有」丢掉。
    """
    text = str(path)
    if os.name != "nt" or len(text) < 200 or text.startswith("\\\\?\\"):
        return text
    full = os.path.abspath(text)
    if full.startswith("\\\\"):
        return "\\\\?\\UNC\\" + full[2:]
    return "\\\\?\\" + full


def _ro_uri(path) -> str:
    """只读 file URI。

    必须走 URI 形式才能带 `?mode=ro`；而 Windows 上盘符反斜杠、空格、`#`、`?`、
    中文目录都会让手拼的 `file:C:\\...` 失效。`Path.as_uri()` 会做百分号编码，
    sqlite 自己会解码，两端都稳。
    """
    p = Path(path)
    try:
        return p.resolve().as_uri() + "?mode=ro"
    except ValueError:  # 相对路径等极端情况，退回老写法
        return f"file:{p}?mode=ro"


def _replace_with_retry(src, dst, tries: int = 40, delay: float = 0.15) -> None:
    """原子替换，并容忍 Windows 的「文件被占用」。

    POSIX 上 `os.replace` 对「目标文件正被读」是安全的；Windows 上同一操作会抛
    `PermissionError: [WinError 32] 另一个程序正在使用此文件`。插件和同步脚本会同时
    碰同一份词库/缓存，所以这里统一重试，避免 Windows 上偶发「换库失败」。
    """
    src_s, dst_s = _fs_path(src), _fs_path(dst)
    src = Path(src)
    dst = Path(dst)
    last: Exception | None = None
    for attempt in range(tries):
        try:
            os.replace(src_s, dst_s)
            return
        except PermissionError as exc:  # Windows 文件占用
            last = exc
            time.sleep(delay)
    if last is None:  # -O 下 assert 会被剥掉
        raise OSError(f"替换文件失败：{dst}")
    raise last


def _join_tags(value) -> str:
    """把 tags 统一成「、」连接的字符串。

    1.7.3 直接 `"、".join(tags)`：tags 是字符串时按**字符**拆（"a、b" → "a、、、b"），
    是数字/None 时 join 抛 TypeError 直接让整次打包失败。
    """
    if isinstance(value, str):
        return value.strip()
    if not isinstance(value, (list, tuple, set)):
        return ""
    return "、".join(str(t).strip() for t in value if str(t).strip())


def _json_list(value) -> str:
    """把 aliases / keywords 统一成 JSON 数组文本，空值写 ``[]``。

    对账要按**完整字符串**比对，所以不能用「、」拼接——别名本身可能含顿号。
    站方偶尔把字段给成字符串：能按 JSON 解析成数组就解析，否则当单个值。
    """
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            try:
                parsed = json.loads(text)
            except ValueError:
                parsed = None
            value = parsed if isinstance(parsed, list) else ([text] if text else [])
        else:
            value = [text] if text else []
    if not isinstance(value, (list, tuple, set)):
        return "[]"
    items = [str(item).strip() for item in value if str(item).strip()]
    return json.dumps(items, ensure_ascii=False)


def _extras_row(item: dict, it: dict) -> tuple:
    """抽一条词条的出处与检索字段；纯函数，任何字段缺失都不能抛。

    返回顺序与建表一致：bvid, video_title, creator, published, updated_at,
    aliases(JSON), keywords(JSON)。`item` 是详情响应，`it` 是列表项兜底。
    """
    src = item if isinstance(item, dict) else {}
    fallback = it if isinstance(it, dict) else {}
    sv = src.get("source_video") or {}
    if not isinstance(sv, dict):
        sv = {}
    fb_sv = fallback.get("source_video") or {}
    if not isinstance(fb_sv, dict):
        fb_sv = {}

    def pick(key: str) -> str:
        """详情缺某个字段时用列表项补；两边都没有就空串。"""
        return str(sv.get(key) or fb_sv.get(key) or "").strip()

    aliases = src.get("aliases") or fallback.get("aliases") or []
    keywords = src.get("keywords") or fallback.get("keywords") or []
    return (
        pick("bvid"),
        pick("title"),
        pick("creator_name"),
        pick("published_at"),
        str(src.get("updated_at") or fallback.get("updated_at") or "").strip(),
        _json_list(aliases),
        _json_list(keywords),
    )


def html_to_text(raw: str) -> str:
    s = re.sub(r"<(strong|b)(?:\s[^>]*)?>(.*?)</\1>", r"**\2**", raw or "",
               flags=re.I | re.S)
    s = re.sub(r"<h2[^>]*>", "\n## ", s, flags=re.I)
    s = re.sub(r"<li[^>]*>", "\n- ", s, flags=re.I)
    s = re.sub(r"</p>|<br\s*/?>", "\n", s, flags=re.I)
    s = re.sub(r"<[^>]+>", "", s)
    s = htmllib.unescape(s)
    s = re.sub(r"[ \t]+", " ", s)
    return re.sub(r"\n{3,}", "\n\n", s).strip()


def split_sections(text: str) -> dict[str, str]:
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


def _baseline_row(title: str, slug: str, bodies: dict[str, dict], tombstones: set[str]) -> dict:
    """取某个词条可用于补正文的基线行；拿不到就返回空字典。

    三道门缺一不可：①当前列表里还有这个词条（调用方已按 titles 过滤）；
    ②基线行的 slug 与当前 slug 完全一致——站方改过 slug 就是换了一条内容，
    不能把旧正文搬过去；③该词条没有被管理员回收——列表可能还没跟上删除。
    """
    row = bodies.get(title)
    if not row:
        return {}
    base_slug = str(row.get("slug") or "").strip()
    if base_slug and base_slug != slug:
        return {}
    if tombstones and (recycle_key(title) in tombstones or recycle_key(slug) in tombstones):
        return {}
    return row


def _entry_unedited(it: dict, base_extras: dict) -> bool:
    """站方这条词条本身有没有被改过（updated_at 是否仍与基线一致）。

    用来决定「本轮没拿到的标签/摘要/出处字段」能不能沿用基线：
    - 两次 updated_at 一致 → 内容没变，基线里的值仍然有效，补上就是保住信息；
    - 明显变过 → 上游可能真的清空了，只信本轮数据，不拿旧值硬塞回去；
    - 任一侧没有 updated_at（老库/老缓存）→ 无法证明变过，按未变处理，
      否则最早的随包库永远保护不了。
    """
    current = str(it.get("updated_at") or "").strip()
    previous = str(base_extras.get("updated_at") or "").strip()
    if not current or not previous:
        return True
    return current == previous


def baseline_sections(row: dict) -> dict[str, str]:
    """基线行里已经拆好的三段正文；整条都空就返回空字典（让列表摘要兜底）。"""
    if not row:
        return {}
    sec = {
        "usage": str(row.get("usage") or "").strip(),
        "origin": str(row.get("origin") or "").strip(),
        "other": str(row.get("other") or "").strip(),
    }
    return sec if any(sec.values()) else {}


def _merge_extras(fresh: tuple, base: dict) -> tuple:
    """extras 逐字段合并：本轮详情/列表有值就优先，空字段才用基线补。

    这样「详情缺失但出处/别名/关键词已知」不会丢；上游真实清空的字段
    如果本轮确实拿到了新值（哪怕新值也是空）不会被旧值硬塞回来。
    """
    if not base:
        return fresh
    out = []
    for name, value in zip(_EXTRAS_COLUMNS, fresh):
        text = str(value or "")
        # aliases/keywords 空值在库里就是 `[]`（见 _json_list），不能当成「本轮有值」，
        # 否则冷缓存下别名和关键词会被这个空数组顶掉。
        if text.strip() and text.strip() != "[]":
            out.append(text)
            continue
        fallback = str(base.get(name) or "")
        out.append(fallback if fallback.strip() and fallback.strip() != "[]" else text)
    return tuple(out)


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    try:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    except sqlite3.Error:
        return set()
    return {str(row[1]) for row in rows}


def _read_baseline(path, titles: set[str]) -> dict:
    """只读、健康校验后读出某个基线库里这些标题的正文与 extras。

    返回 {"bodies": {title: {...}}, "extras": {title: {...}}}。
    读不出来就抛异常，由调用方决定是拒绝替换还是跳过这个候选——
    绝不能把「读失败」当成「基线里没有正文」，那正是静默降级的老毛病。
    """
    conn = sqlite3.connect(_ro_uri(path), uri=True)
    try:
        # 只读健康校验：坏库（截断/非 SQLite/页损坏）在这里就暴露，而不是读出空字典。
        check = conn.execute("PRAGMA quick_check").fetchone()
        if not check or check[0] != "ok":
            raise sqlite3.DatabaseError(f"quick_check={check!r}")
        memes_cols = _table_columns(conn, "memes")
        if "title" not in memes_cols:
            raise sqlite3.DatabaseError("基线库没有 memes 表")
        # 老库可能只有 title 一列：能读多少读多少，缺的列当空。
        body_cols = [c for c in _BODY_COLUMNS if c in memes_cols]
        bodies: dict[str, dict] = {}
        sql = "SELECT title" + "".join(", " + c for c in body_cols) + " FROM memes"
        for row in conn.execute(sql):
            title = str(row[0] or "").strip()
            if not title or title not in titles or title in bodies:
                continue
            bodies[title] = {c: (row[i + 1] if row[i + 1] is not None else "") for i, c in enumerate(body_cols)}

        extras: dict[str, dict] = {}
        extra_cols = [c for c in _EXTRAS_COLUMNS if c in _table_columns(conn, "extras")]
        if extra_cols:
            sql = "SELECT title" + "".join(", " + c for c in extra_cols) + " FROM extras"
            try:
                rows = conn.execute(sql).fetchall()
            except sqlite3.Error:
                rows = []
            for row in rows:
                title = str(row[0] or "").strip()
                if not title or title not in titles or title in extras:
                    continue
                extras[title] = {c: (row[i + 1] if row[i + 1] is not None else "") for i, c in enumerate(extra_cols)}
        return {"bodies": bodies, "extras": extras}
    finally:
        conn.close()


def _read_tombstones(archive_path: Path) -> set[str]:
    """读出本地档案库里的回收集合（只读）；没有表/没有库都当作「没有墓碑」。

    基线补正文时必须先过这一关：站方列表可能还留着刚被管理员删掉的词条，
    不能让重建过程把它们连正文一起复活。
    """
    path = Path(archive_path)
    try:
        if not path.exists():
            return set()
    except OSError:
        return set()
    keys: set[str] = set()
    try:
        conn = sqlite3.connect(_ro_uri(path), uri=True)
    except sqlite3.Error:
        return set()
    try:
        if not _table_columns(conn, "archive_recycle_keys"):
            return set()
        for row in conn.execute("SELECT key, term FROM archive_recycle_keys"):
            for value in row:
                text = str(value or "").strip()
                if text:
                    keys.add(recycle_key(text))
    except sqlite3.Error:
        return set()
    finally:
        conn.close()
    return keys


def _baseline_candidates(src: Path, out: Path, extra: list[str]) -> list[Path]:
    """基线候选，按可信度排序：显式给定的 > 本次要覆盖的旧运行库 > 随包兜底库。"""
    seen: set[str] = set()
    paths: list[Path] = []
    for raw in list(extra) + [str(out), str(Path(__file__).resolve().parent.parent / "data" / "memes.db")]:
        if not raw:
            continue
        path = Path(raw).expanduser()
        key = str(path)
        if key in seen:
            continue
        seen.add(key)
        paths.append(path)
    return paths


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True, help="抓取数据目录（含 items.json 与 details/）")
    ap.add_argument("--out", required=True, help="输出 db 路径")
    ap.add_argument(
        "--baseline",
        action="append",
        default=[],
        help="额外可信基线库（可重复）。详情缺失时从这里补已知正文；缺省的旧运行库与随包库始终参与",
    )
    args = ap.parse_args()

    src = Path(args.source).expanduser()
    out = Path(args.out).expanduser()
    out.parent.mkdir(parents=True, exist_ok=True)
    # 先写临时库，完整校验后再原子替换；同步中断或列表截断时不破坏旧库。
    tmp_out = out.with_name(out.name + ".new")
    tmp_out.unlink(missing_ok=True)

    items_path = src / "items.json"
    detail_dir = src / "details"
    if not items_path.exists() or not detail_dir.is_dir():
        print(f"缺少数据：{items_path} 或 {detail_dir}")
        return 1

    items = []
    try:
        payload = json.loads(items_path.read_text(encoding="utf-8-sig"))
        items = (payload or {}).get("items") or []
        if not isinstance(items, list):
            raise ValueError("items 不是列表")
    except (OSError, ValueError) as exc:
        # 1.7.3 直接 json.loads：items.json 半截/损坏时抛 traceback 退出，
        # 看起来像程序崩了。这里给一句话说明并保留旧库。
        print(f"读取 {items_path} 失败：{type(exc).__name__} {exc}；旧 memes.db 保持不变")
        return 1
    print(f"列表 {len(items)} 条，详情目录 {detail_dir}")

    # 详情缺失时的正文基线：只补「当前列表里仍有效、title 与 slug 都对得上」的词条，
    # 且只在详情确实没抓到/没有时补，不会覆盖上游真实的清空。
    titles = {(it.get("title") or "").strip() for it in items if isinstance(it, dict)}
    titles.discard("")
    archive_path = src / "search_archive.db"
    baseline_bodies: dict[str, dict] = {}
    baseline_extras: dict[str, dict] = {}
    baseline_names: list[str] = []
    primary_broken = False
    for cand in _baseline_candidates(src, out, args.baseline):
        try:
            exists = cand.exists()
        except OSError:
            exists = False
        if not exists:
            continue
        try:
            loaded = _read_baseline(cand, titles)
        except Exception as exc:  # noqa: BLE001
            # 基线读不出来 ≠ 基线里没有正文。正在被替换的旧库读不了时，最后一道
            # COUNT 护栏同样会失败并保留旧库；其余候选只记一笔、不当作保护来源。
            print(f"基线不可用 {cand}：{type(exc).__name__} {exc}")
            if cand == out:
                primary_broken = True
            continue
        baseline_names.append(f"{cand}（正文 {len(loaded['bodies'])} 条）")
        for title, row in loaded["bodies"].items():
            baseline_bodies.setdefault(title, row)
        for title, row in loaded["extras"].items():
            baseline_extras.setdefault(title, row)
    if baseline_names:
        print("正文基线：" + "；".join(baseline_names))
    if primary_broken:
        # 旧库读不出来就没法判断新库是否缩水/退化；此时宁可什么都不换。
        tmp_out.unlink(missing_ok=True)
        print("旧 memes.db 读不出来，无法确认基线健康；本次拒绝覆盖旧库（请先排查/恢复）")
        return 2
    tombstones = _read_tombstones(archive_path)
    if tombstones:
        print(f"回收站墓碑 {len(tombstones)} 条：这些词条不会从基线补正文")

    conn = sqlite3.connect(tmp_out)
    conn.execute(
        "CREATE TABLE memes ("
        "title TEXT PRIMARY KEY, slug TEXT, tags TEXT, usage TEXT, origin TEXT, other TEXT, summary TEXT)"
    )
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    # 出处与检索字段单独一张表：没有的字段留空串，行数始终与 memes 对齐，
    # 覆盖率直接 COUNT(*) / COUNT(bvid != '')，不用再 JOIN 判空。
    conn.execute(
        "CREATE TABLE extras ("
        "title TEXT PRIMARY KEY, bvid TEXT NOT NULL DEFAULT '',"
        " video_title TEXT NOT NULL DEFAULT '', creator TEXT NOT NULL DEFAULT '',"
        " published TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL DEFAULT '',"
        " aliases TEXT NOT NULL DEFAULT '', keywords TEXT NOT NULL DEFAULT '')"
    )
    conn.execute("CREATE INDEX idx_extras_creator ON extras(creator) WHERE creator != ''")
    conn.execute("CREATE INDEX idx_extras_pub ON extras(published)")

    written = missing = corrupt = baseline_filled = 0
    for idx, it in enumerate(items, 1):
        title = (it.get("title") or "").strip()
        slug = (it.get("slug") or "").strip()
        if not title or not slug:
            continue
        path = detail_dir / (urllib.parse.quote(slug, safe="") + ".json")
        item: dict = {}
        # sync_memes 会对编码后文件名超长的详情有意跳过（不缓存）。这是计划内的
        # 缺失，按「没有详情」走列表摘要，不能记成损坏。
        if len(path.name.encode("utf-8")) > MAX_NAME_BYTES:
            item = {}
        else:
            # 1.7.3 把「没有详情」和「详情文件坏了」混成一个 except：详情目录被写坏
            # （截断的 JSON、写到一半的 .tmp 覆盖上来）时，词条会静默退化成只有标题，
            # 而且旧库照旧被覆盖。这里分开计数，坏得多了直接拒绝替换。
            try:
                with open(_fs_path(path), encoding="utf-8") as fh:
                    loaded = json.load(fh)
                item = (loaded or {}).get("item") if isinstance(loaded, dict) else {}
                if not isinstance(item, dict):
                    item = {}
            except FileNotFoundError:
                item = {}          # 详情还没抓到：正常情况
            except (OSError, ValueError) as exc:
                corrupt += 1
                if corrupt <= 5:
                    print(f"  详情读取失败 {slug[:40]}：{type(exc).__name__} {exc}")
                item = {}
        base = _baseline_row(title, slug, baseline_bodies, tombstones)
        if item:
            # 详情在：一律用新值。上游真实清空（正文空了）也要照写，不能被旧正文顶回去。
            body = html_to_text(item.get("content_html") or "") or (item.get("summary") or "")
            sec = split_sections(body)
            tags = item.get("tags") or it.get("tags") or []
            summary = item.get("summary") or it.get("summary") or ""
            # 详情取到了就完全按新值落库，包括站方真实清空（正文变空）——
            # 这里绝不能拿旧正文顶回去，否则管理员改不动内容。
        else:
            # 详情还没抓到/坏了：有可信基线就沿用它已知的正文，
            # 没有才退回列表摘要——这样冷缓存/部分批次不会把正文整片抹掉。
            missing += 1
            sec = baseline_sections(base)
            if sec:
                baseline_filled += 1
            else:
                sec = {"usage": "", "origin": "", "other": ""}
            keep_known = bool(base) and _entry_unedited(it, baseline_extras.get(title) or {})
            if keep_known:
                # 站方这条没动过：基线里的标签/摘要仍然是最完整的已知值。
                tags = base.get("tags") or it.get("tags") or []
                summary = base.get("summary") or it.get("summary") or ""
            else:
                tags = it.get("tags") or []
                summary = it.get("summary") or ""
        conn.execute(
            "INSERT OR REPLACE INTO memes VALUES (?,?,?,?,?,?,?)",
            (
                title,
                slug,
                _join_tags(tags),
                sec["usage"],
                sec["origin"],
                sec["other"],
                summary,
            ),
        )
        # 没有详情的词条也要写一行空 extras：行数与 memes 对齐，覆盖率才算得准。
        # 只有在「本轮根本没拿到详情」时才用基线补空字段；拿到详情就以新值为准，
        # 站方真实清空某个出处字段时不会被旧值顶回来。
        conn.execute(
            "INSERT OR REPLACE INTO extras VALUES (?,?,?,?,?,?,?,?)",
            (
                title,
                *_merge_extras(
                    _extras_row(item, it),
                    # 基线 extras 必须和正文同源：只有过完「slug 一致 + 不在回收站」
                    # 两道门的 base 才能拿来补空字段。以前这里只按 title 取基线，
                    # 改过 slug 或已被回收的词条会把旧出处/别名搬过来，等于窜标题。
                    (baseline_extras.get(title) or {}) if (not item and base) else {},
                ),
            ),
        )
        written += 1
        if idx % 1000 == 0:
            print(f"  已处理 {idx}/{len(items)}")

    if corrupt:
        ratio = corrupt / max(1, len(items))
        print(f"详情损坏 {corrupt} 条（{ratio:.2%}）")
        if ratio > 0.01:
            conn.close()
            tmp_out.unlink(missing_ok=True)
            print("损坏比例超过 1%，拒绝覆盖旧库（详情目录可能写坏了，请先排查/重抓）")
            return 2

    # `written` 统计的是 INSERT 次数，遇到重复标题（INSERT OR REPLACE）会比实际词条数多，
    # 拿它写 meta 和跟旧库 COUNT(*) 比都会对不上，所以统一用新库自己的行数。
    row = conn.execute("SELECT COUNT(*) FROM memes").fetchone()
    new_count = int(row[0]) if row else 0
    conn.execute("INSERT OR REPLACE INTO meta VALUES ('built_at', ?)", (time.strftime("%Y-%m-%d %H:%M:%S"),))
    conn.execute("INSERT OR REPLACE INTO meta VALUES ('count', ?)", (str(new_count),))
    # 有 bvid 的条数（不是 extras 总行数）：面板「出处覆盖 6,102 / 6,684」的分子。
    extra_row = conn.execute("SELECT COUNT(*) FROM extras WHERE bvid != ''").fetchone()
    conn.execute(
        "INSERT OR REPLACE INTO meta VALUES ('extras_count', ?)",
        (str(int(extra_row[0]) if extra_row else 0),),
    )
    conn.commit()
    conn.execute("VACUUM")
    check = conn.execute("PRAGMA integrity_check").fetchone()
    conn.close()
    if not check or check[0] != "ok":
        tmp_out.unlink(missing_ok=True)
        print(f"新词库完整性检查失败：{check}")
        return 1

    old_count: int | None = None
    if out.exists():
        try:
            old = sqlite3.connect(_ro_uri(out), uri=True)
            try:
                row = old.execute("SELECT COUNT(*) FROM memes").fetchone()
                old_count = int(row[0]) if row else 0
            finally:
                old.close()
        except Exception as exc:  # noqa: BLE001
            # 旧库读不出来时不能关闭防缩水护栏；保留旧文件，要求先排查/恢复。
            tmp_out.unlink(missing_ok=True)
            print(f"读旧库失败（{type(exc).__name__}: {exc}），拒绝覆盖旧库")
            return 2
    # 正常的增量同步不应令词库骤减；疑似分页/API 截断时保留旧库。
    if old_count is not None and new_count < old_count:
        tmp_out.unlink(missing_ok=True)
        print(f"拒绝替换：新库仅 {new_count} 条，少于旧库 {old_count} 条")
        return 2

    _replace_with_retry(tmp_out, out)
    size_mb = out.stat().st_size / 1048576
    print(
        f"写入 {new_count} 条（其中 {missing} 条无详情，{baseline_filled} 条用可信基线保住已知正文，"
        f"其余用列表摘要兜底；详情损坏 {corrupt} 条），db {size_mb:.1f} MB → {out}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
