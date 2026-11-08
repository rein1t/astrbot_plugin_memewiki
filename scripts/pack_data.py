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


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True, help="抓取数据目录（含 items.json 与 details/）")
    ap.add_argument("--out", required=True, help="输出 db 路径")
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

    written = missing = corrupt = 0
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
        if item:
            body = html_to_text(item.get("content_html") or "") or (item.get("summary") or "")
            sec = split_sections(body)
            tags = item.get("tags") or it.get("tags") or []
            summary = item.get("summary") or it.get("summary") or ""
        else:
            # 详情还没抓到/坏了：先用列表里的标题/标签/摘要兜底，
            # 保证增量同步不必等详情全部抓完也能重建出完整词库。
            missing += 1
            sec = {"usage": "", "origin": "", "other": ""}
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
        conn.execute(
            "INSERT OR REPLACE INTO extras VALUES (?,?,?,?,?,?,?,?)",
            (title, *_extras_row(item, it)),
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
        f"写入 {new_count} 条（其中 {missing} 条无详情，已用列表摘要兜底；"
        f"详情损坏 {corrupt} 条），db {size_mb:.1f} MB → {out}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
