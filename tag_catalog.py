"""站方分类标签目录：只读、可缓存、严格精确匹配。

为什么单独一层：
- 目录来自官方公开接口 `/api/v1/wiki/tags/stats`（站方页面自己也这么取），
  单次最多返回约 1000 条、没有 offset，所以「目录里没有」不等于「站方没有这个标签」，
  不能据此判定无匹配，更不能因此把所有标签都当成新造。
- 匹配只做规范化后的**整串相等**（NFKC、折叠空白、大小写不敏感）。不做子串、
  编辑距离之类的模糊匹配——那会把「游戏梗」和「游戏」混成一条，比不匹配更糟。
- 取不到目录 ≠ 没有匹配：调用方拿不到目录时保留模型原样给出的标签并明确提示，
  绝不静默改成自造标签。
"""
from __future__ import annotations

import contextlib
import json
import os
import re
import tempfile
import time
import unicodedata
from pathlib import Path

TAGS_PATH = "/api/v1/wiki/tags/stats"
TAGS_QUERY = {"sort_by": "count", "order": "desc", "limit": 500, "examples": 0}
CACHE_FILE = "tag_catalog.json"
# 与站方响应头 Cache-Control: public, max-age=14400 对齐。
CACHE_TTL = 4 * 3600
MAX_TAGS = 1000
MAX_TAG_LEN = 40
# 样本里没出现过这些字符，但样本不是契约：写入前逐项校验，命中就丢弃该条。
_BAD_CHARS = re.compile(r"[,\uff0c;\uff1b|/\\<>\r\n\t]")


def normalize_tag(value) -> str:
    """用于比对的规范形态；只折叠空白与大小写，不改写标签本身。"""
    if not isinstance(value, str):
        return ""
    text = unicodedata.normalize("NFKC", value).strip()
    return re.sub(r"\s+", " ", text).casefold()


def clean_tags(items) -> list:
    """把接口返回的 items 收成合法标签名列表；非法项逐条丢弃。

    只认列表：站方改版或中间层返回字符串/对象时，逐字符迭代会造出一堆
    单字「标签」，那种目录比没有更危险，这里直接当空。
    """
    if not isinstance(items, (list, tuple)):
        return []
    out = []
    seen = set()
    for item in items:
        name = item.get("tag") if isinstance(item, dict) else item
        if not isinstance(name, str):
            continue
        text = unicodedata.normalize("NFKC", name).strip()
        if not text or len(text) > MAX_TAG_LEN or _BAD_CHARS.search(text):
            continue
        key = normalize_tag(text)
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(text)
        if len(out) >= MAX_TAGS:
            break
    return out


def canonical_map(names) -> dict:
    """规范形态 -> 站方原名。用于把模型给的标签对回目录里的规范写法。"""
    table = {}
    for name in names or []:
        key = normalize_tag(name)
        if key and key not in table:
            table[key] = name
    return table


def reconcile(tags, table) -> tuple:
    """把标签对到站方规范名，返回 (标签列表, 命中数)。

    目录为空时原样返回、命中数 0——调用方据此提示「未取到目录」，
    而不是假装全部匹配或全部自造。
    """
    result = []
    matched = 0
    for tag in tags or []:
        key = normalize_tag(tag)
        if key and table and key in table:
            name = table[key]
            matched += 1
        else:
            name = tag
        if name not in result:
            result.append(name)
    return result, matched


def load_cache(path: Path, now: float | None = None) -> dict | None:
    """读本地目录缓存；过期或读不出来返回 None（当作没有目录）。"""
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    names = clean_tags(raw.get("tags"))
    fetched_at = raw.get("fetched_at")
    if not names or not isinstance(fetched_at, (int, float)):
        return None
    stamp = time.time() if now is None else now
    if stamp - float(fetched_at) > CACHE_TTL:
        return None
    return {"tags": names, "fetched_at": float(fetched_at), "total": raw.get("total")}


def dump_cache(names, total=None, now: float | None = None) -> dict:
    return {
        "fetched_at": time.time() if now is None else float(now),
        "total": total,
        "tags": clean_tags(names),
    }


def write_cache(path: Path, payload: dict) -> None:
    """原子写缓存；失败只影响下次重新取，不影响本次整理。"""
    tmp = None
    try:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            dir=path.parent, prefix=".tag-catalog-", suffix=".tmp", delete=False,
            mode="w", encoding="utf-8", newline="\n",
        ) as handle:
            tmp = Path(handle.name)
            json.dump(payload, handle, ensure_ascii=False)
        for attempt in range(4):
            try:
                tmp.replace(path)
                break
            except PermissionError:
                if os.name != "nt" or attempt == 3:
                    raise
                time.sleep(0.05 * (attempt + 1))
    except OSError:
        pass
    finally:
        if tmp is not None:
            with contextlib.suppress(OSError):
                tmp.unlink(missing_ok=True)
