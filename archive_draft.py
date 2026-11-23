"""Evidence-bound summary metadata; no network or persistence here."""
from __future__ import annotations
import json
import re
from .correction_source import public_url, SourceReadError
from .tag_catalog import normalize_tag


class SummaryDraft(str):
    def __new__(cls, body, tags=None, keywords=None):
        obj = super().__new__(cls, body)
        obj.tags = tags or []
        obj.keywords = keywords or []
        return obj


def metadata_values(value, label):
    if not isinstance(value, list) or len(value) > 10:
        raise ValueError(f"{label}须为最多 10 项的列表")
    result = []
    for item in value:
        if not isinstance(item, str) or not item.strip() or len(item.strip()) > 30 or re.search(r"[\r\n,，<>]", item):
            raise ValueError(f"{label}每项须为 1–30 字，不含逗号、换行或尖括号")
        if item.strip() not in result:
            result.append(item.strip())
    return result


def evidence_links(evidence):
    result = []
    for value in re.findall(r"https?://[^\s<>\"'，。；！？、【】「」]+", evidence):
        try:
            url = public_url(value.rstrip(").,;!]}）〉》"))
        except SourceReadError:
            continue
        if url not in result:
            result.append(url)
    return result[:3]


def _extract_json_object(text: str) -> str:
    """剥离可选 Markdown 代码块并抽取最外层 JSON 对象。"""
    stripped = (text or "").strip()
    if not stripped:
        return ""
    fence = re.search(r"```(?:json)?\s*\n?(.*?)\n?```", stripped, re.I | re.S)
    if fence and "{" in fence.group(1):
        inner = fence.group(1).strip()
        if inner.startswith("{"):
            return inner
        m_inner = re.search(r"\{.*\}", inner, re.S)
        if m_inner:
            return m_inner.group(0).strip()
    if stripped.startswith("{"):
        return stripped
    m = re.search(r"\{.*\}", stripped, re.S)
    if m:
        candidate = m.group(0).strip()
        try:
            parsed = json.loads(candidate)
        except ValueError:
            return ""
        if isinstance(parsed, dict) and "content_md" in parsed:
            return candidate
    return ""


def parse_summary(text, evidence, *, strict=False, allow_legacy=False, catalog=()):
    tags, keywords, optional_evidence = [], [], {}
    json_blob = _extract_json_object(text)
    if json_blob:
        try:
            payload = json.loads(json_blob)
            text = payload["content_md"]
            tags = metadata_values(payload.get("tags", []), "标签")
            keywords = metadata_values(payload.get("keywords", []), "关键词")
            optional_evidence = payload.get("optional_evidence", {})
            if not isinstance(optional_evidence, dict):
                return ""
        except (ValueError, TypeError, KeyError, AttributeError):
            return ""
        if not isinstance(text, str):
            return ""
    # Accept the former two-label output, then apply the same section validation.
    legacy = re.fullmatch(r"来源[：:]([^\n]+)\n用法[：:]([^\n]+)", text.strip())
    if legacy and allow_legacy:
        text = "## 来源\n" + legacy[1].strip() + "\n## 用法\n" + legacy[2].strip()
    # Labels must be grounded in the supplied evidence, never invented to fill slots.
    # 目录（catalog）里已有的规范分类名是站方认可的分类：语义匹配即可，不要求逐字出现在
    # 材料里，否则「游戏梗」这类分类只要原文没写这四个字就会被误删。目录之外的标签仍必须
    # 逐字有据，避免「目录里有这个标签就随便贴」和无据自创。目录取不到时（空）退回旧行为。
    lower = evidence.casefold()
    canonical = {}
    for name in catalog or ():
        key = normalize_tag(name)
        if key and key not in canonical:
            canonical[key] = name
    tags = [t for t in tags if t.casefold() in lower or normalize_tag(t) in canonical]
    keywords = [k for k in keywords if k.casefold() in lower]
    # 命中目录的标签改用站方原名（大小写/空白按目录归一），并按规范形态去重。
    seen, merged = set(), []
    for tag in tags:
        key = normalize_tag(tag)
        tag = canonical.get(key, tag)
        if key and key not in seen:
            seen.add(key)
            merged.append(tag)
    tags = merged
    text = text.strip()
    if strict:
        heads = re.findall(r"^##\s*([^\n]+?)\s*$", text, re.M)
        if heads[:2] != ["来源", "用法"] or len(set(heads)) != len(heads) or any(h not in ("来源", "用法", "常见搭配", "演化") for h in heads):
            return ""
        sections = re.split(r"^##\s*([^\n]+?)\s*$", text, flags=re.M)
        if sections[0].strip():
            return ""
        for i in range(1, len(sections), 2):
            if not sections[i+1].strip():
                return ""
        # Optional sections without facts are omitted, not replaced with placeholders.
        text = "\n".join("## " + sections[i] + "\n" + sections[i+1].strip()
                         for i in range(1, len(sections), 2)
                         if sections[i] in ("来源", "用法") or (sections[i+1].strip() not in ("无", "暂无", "未知", "材料不足", "未找到")
                             and isinstance(optional_evidence.get(sections[i]), str)
                             and len(optional_evidence[sections[i]].strip()) >= 4
                             and optional_evidence[sections[i]].strip() in evidence))
    if len(text) > 1200 or chr(96) * 3 in text:
        return ""
    # The model cannot create URLs, even when embedded in a link label or origin.
    if re.search(r"[a-zA-Z][a-zA-Z0-9+.-]*://|www\.", text):
        return ""
    links = evidence_links(evidence)
    if links:
        footer = "\n\n## 参考链接\n" + "\n".join(f"- [参考 {i+1}](<{url}>)" for i, url in enumerate(links))
        if len(text + footer) > 2000:
            return ""
        text += footer
    return SummaryDraft(text, tags, keywords)
