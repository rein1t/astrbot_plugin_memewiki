"""梗百科卡片、年报与帮助渲染；配置由插件入口提供。"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from functools import lru_cache, partial
from pathlib import Path
from typing import TYPE_CHECKING

from PIL import Image, ImageDraw, ImageFont

if TYPE_CHECKING:
    from astrbot.api.event import AstrMessageEvent


@dataclass(frozen=True)
class RenderTheme:
    """纸面配色、字体路径和 Markdown 标记。"""

    paper_bg: tuple[int, int, int]
    paper_grid: tuple[int, int, int]
    paper_edge: tuple[int, int, int]
    ink: tuple[int, int, int]
    ink_title: tuple[int, int, int]
    ink_soft: tuple[int, int, int]
    ink_faint: tuple[int, int, int]
    accent: tuple[int, int, int]
    line: tuple[int, int, int]
    note: tuple[int, int, int]
    font_bundled_reg: Path
    font_bundled_bold: Path
    font_candidates_reg: list[str]
    font_candidates_bold: list[str]
    font_candidates_serif: list[str]
    font_candidates_serif_bold: list[str]
    md_bold_re: re.Pattern[str]


_font_source: str | None = None     # 第一次解析后记下来，供日志/排查用
_font_warned = False
_bold_face_state: bool | None = None    # 是否真的找到了独立粗体面


def _font_paths(bold: bool, theme: RenderTheme) -> list[str]:
    if bold:
        # 粗体：先内置粗体、再系统粗体，最后才退回内置常规（此时靠描边模拟）。
        out = [str(theme.font_bundled_bold)] if theme.font_bundled_bold.exists() else []
        out += theme.font_candidates_bold
        out.append(str(theme.font_bundled_reg))
        return out
    return [str(theme.font_bundled_reg)] + theme.font_candidates_reg


def bold_is_synthetic(theme: RenderTheme, logger) -> bool:
    """没有独立粗体面时为 True：粗体靠 stroke_width=1 描边模拟。"""
    global _bold_face_state
    if _bold_face_state is None:
        try:
            reg_path = str(getattr(_font(24, theme=theme, logger=logger), "path", "") or "")
            bold_path = str(getattr(_font(24, bold=True, theme=theme, logger=logger), "path", "") or "")
            _bold_face_state = bool(bold_path) and bold_path != reg_path
        except Exception:
            _bold_face_state = False
    return not _bold_face_state


def font_source(theme: RenderTheme, logger) -> str:
    """返回当前实际使用的字体（调试/排查用）。"""
    global _font_source
    if _font_source is None:
        _font(16, theme=theme, logger=logger)  # 触发一次解析
    return _font_source or "PIL 默认字体（中文可能显示为方块）"


@lru_cache(maxsize=32)
def _load_font(path: str, size: int) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(path, size)


def _font(size: int, bold: bool = False, *, theme: RenderTheme, logger) -> ImageFont.FreeTypeFont:
    global _font_source, _font_warned
    for path in _font_paths(bold, theme):
        try:
            font = _load_font(path, size)
        except Exception:
            continue
        if _font_source is None:
            _font_source = path
            logger.debug(f"[memewiki] 卡片字体: {path}")
        return font
    if not _font_warned:
        _font_warned = True
        logger.warning(
            "[memewiki] 找不到任何中文字体（随包字体也不见了），卡片中文会显示成方块；"
            "请确认 assets/fonts/NotoSansSC-Regular.otf 存在，或给系统装一个中文字体。"
        )
    _font_source = "PIL 默认字体（中文可能显示为方块）"
    return ImageFont.load_default()


def _is_bold_face(font) -> bool:
    """当前字体文件本身是不是粗体面（Noto/微软雅黑粗体等）。"""
    name = Path(str(getattr(font, "path", "") or "")).name.lower()
    return (
        "bold" in name or "heavy" in name or "black" in name
        or name.endswith(("bd.ttc", "bd.ttf", "bd.otf"))
    )


def _draw_text(draw, xy, text: str, font, fill, bold: bool = False, *, theme: RenderTheme, logger) -> None:
    """粗体优先用真粗体面；没有独立粗体面时用 1px 描边模拟（随包只有常规面）。"""
    if bold and font is not None and not _is_bold_face(font):
        if bold_is_synthetic(theme, logger):
            draw.text(xy, text, font=font, fill=fill, stroke_width=1, stroke_fill=fill)
            return
        size = int(getattr(font, "size", 24) or 24)
        font = _font(size, bold=True, theme=theme, logger=logger)
    draw.text(xy, text, font=font, fill=fill)


def _font_serif(size: int, bold: bool = False, *, theme: RenderTheme, logger):
    """标题/小标题用的衬线面（服务器上是 Noto Serif CJK）；找不到就退回正文字体。"""
    candidates = theme.font_candidates_serif_bold if bold else theme.font_candidates_serif
    for path in candidates:
        try:
            return _load_font(path, size)
        except Exception:
            continue
    return _font(size, bold, theme=theme, logger=logger)


def _paper_image(w: int, h: int, theme: RenderTheme) -> Image.Image:
    """暖纸底 + 细网格 + 双层纸边，卡片/说明图共用。"""
    img = Image.new("RGB", (w, h), theme.paper_bg)
    draw = ImageDraw.Draw(img)
    for x in range(0, w, 28):
        draw.line([(x, 0), (x, h)], fill=theme.paper_grid)
    for y in range(0, h, 28):
        draw.line([(0, y), (w, y)], fill=theme.paper_grid)
    draw.rectangle([0, 0, w - 1, h - 1], outline=theme.paper_edge, width=3)
    draw.rectangle([7, 7, w - 8, h - 8], outline=(233, 227, 211), width=1)
    return img


def _paper_decor(draw, w: int) -> None:
    """顶部胶带 + 两枚蓝磁钉。"""
    draw.rectangle([w // 2 - 48, 0, w // 2 + 48, 9], fill=(228, 216, 166))
    for x in (24, w - 24):
        draw.ellipse([x - 7, 8, x + 7, 22], fill=(32, 74, 112))
        draw.ellipse([x - 3, 11, x + 1, 15], fill=(126, 167, 205))


def _dashed_line(draw, x0: int, y0: int, x1: int, y1: int,
                 fill, width: int = 2, dash: int = 9, gap: int = 7) -> None:
    if y0 == y1:
        x = x0
        while x < x1:
            draw.line([(x, y0), (min(x + dash, x1), y0)], fill=fill, width=width)
            x += dash + gap
        return
    y = y0
    while y < y1:
        draw.line([(x0, y), (x0, min(y + dash, y1))], fill=fill, width=width)
        y += dash + gap


def _md_inline_runs(text: str, bold_re: re.Pattern[str]) -> list[tuple[str, bool]]:
    """把一行 Markdown 拆成 (片段, 是否粗体)：去掉行首 # 与 `code` 标记。"""
    s = re.sub(r"^\s*#{1,6}\s*", "", str(text or "")).strip().replace("`", "")
    if not s:
        return []
    runs: list[tuple[str, bool]] = []
    pos = 0
    for match in bold_re.finditer(s):
        if match.start() > pos:
            runs.append((s[pos:match.start()], False))
        runs.append((match.group(1), True))
        pos = match.end()
    if pos < len(s):
        runs.append((s[pos:], False))
    return [(t, b) for t, b in runs if t]


def _md_wrap(text: str, font, width: int, bold_re: re.Pattern[str]) -> list[list[tuple[str, bool]]]:
    """按字符宽度折行，保留每段的粗体标记；卡片正文用。"""
    lines: list[list[tuple[str, bool]]] = []
    cur: list[tuple[str, bool]] = []
    cur_w = 0.0
    for seg, bold in _md_inline_runs(text, bold_re):
        buf = ""
        for ch in seg:
            w = font.getlength(ch)
            if cur_w + w > width and (cur or buf):
                if buf:
                    cur.append((buf, bold))
                    buf = ""
                lines.append(cur)
                cur, cur_w = [], 0.0
            buf += ch
            cur_w += w
        if buf:
            cur.append((buf, bold))
    if cur:
        lines.append(cur)
    return lines


def _md_paragraphs(text: str) -> list[tuple[str, str]]:
    """Markdown 正文 -> [(kind, 行)]；kind 为 p（段落）/li（列表）/h（小标题）。"""
    out: list[tuple[str, str]] = []
    for raw in str(text or "").split("\n"):
        line = raw.strip()
        if not line:
            continue
        if line.startswith(("- ", "* ")):
            out.append(("li", line[2:].strip()))
        elif line.startswith("#"):
            out.append(("h", line.lstrip("#").strip()))
        else:
            out.append(("p", line))
    return [(k, v) for k, v in out if v]


def _render_card(plugin, data: dict, *, theme: RenderTheme, time, logger) -> Path:
    load_font = partial(_font, theme=theme, logger=logger)
    load_serif = partial(_font_serif, theme=theme, logger=logger)
    draw_text = partial(_draw_text, theme=theme, logger=logger)
    dashed_line = partial(_dashed_line, fill=theme.line)
    W, PAD = 900, 44
    font_title = load_serif(42, bold=True)
    font_sec = load_serif(26, bold=True)
    font_body = load_font(24)
    font_meta = load_font(20)
    font_small = load_font(18)
    inner = W - PAD * 2

    def wrap(text: str, font, width: int) -> list[str]:
        out = []
        for para in (text or "").split("\n"):
            para = para.strip()
            if not para:
                continue
            cur = ""
            for ch in para:
                if font.getlength(cur + ch) <= width:
                    cur += ch
                else:
                    if cur:
                        out.append(cur)
                    cur = ch
            if cur:
                out.append(cur)
        return out

    def line_h(font) -> int:
        # 位图字体（ImageFont.load_default()）没有 .size 属性，1.7.3 直接读会 AttributeError。
        return int(getattr(font, "size", 16) * 1.5)

    def md_body(text: str, color: tuple[int, int, int]) -> list[tuple]:
        """按 Markdown 结构拆段落/列表/小标题，卡片里不出现 ## 与 **。"""
        out: list[tuple] = []
        for kind, line in _md_paragraphs(text):
            if kind == "h" and line in ("来源", "用法", "含义", "补充"):
                continue  # 外层已经有同名小标题，正文里重复的不再画
            if kind == "li":
                line = "· " + line
            # 正文不做行内加粗：只去掉 ** 标记，按普通文字折行。
            line = "".join(seg for seg, _bold in _md_inline_runs(line, theme.md_bold_re))
            lines = wrap(line, font_body, inner)
            if not lines:
                continue
            if kind == "h":
                out.append(("sub", lines, font_body, theme.ink_title, 16))
            else:
                out.append(("body", lines, font_body, color, 8))
        return out

    blocks: list[tuple] = []   # (kind, lines, font, color, gap)
    blocks.append(("title", wrap(data["title"], font_title, inner), font_title, theme.ink_title, 0))
    if data["tags"]:
        blocks.append(("meta", wrap("、".join(data["tags"][:8]), font_meta, inner),
                       font_meta, theme.ink_soft, 12))
    also: list[str] = []
    for name in list(data.get("aliases") or []) + list(data.get("keywords") or []):
        text = str(name).strip()
        if text and text != data["title"] and text not in also:
            also.append(text)
    if also:
        blocks.append(("meta", wrap("也叫 " + "、".join(also[:3]), font_small, inner),
                       font_small, theme.ink_soft, 8))
    if data["origin"]:
        blocks.append(("sec", ["来源"], font_sec, theme.accent, 26))
        blocks.extend(md_body(plugin._clip(data["origin"], 520), theme.ink_soft))
    if data["usage"]:
        sec_title = "含义" if data.get("custom") else "用法"
        blocks.append(("sec", [sec_title], font_sec, theme.accent, 22))
        blocks.extend(md_body(plugin._clip(data["usage"], 700), theme.ink))
    if data.get("other"):
        blocks.append(("sec", ["补充"], font_sec, theme.accent, 22))
        blocks.extend(md_body(plugin._clip(data["other"], 800), theme.ink_soft))
    if data["note"]:
        blocks.append(("meta", wrap(data["note"], font_meta, inner),
                       font_meta, theme.note, 14))
    if data["extra"]:
        blocks.append(("meta", wrap("相关：" + "、".join(data["extra"]), font_meta, inner),
                       font_meta, theme.ink_soft, 14))
    if plugin._cfg("show_source", True):
        source = data.get("source") if isinstance(data.get("source"), dict) else {}
        bvid = str(source.get("bvid") or "").strip()
        if bvid:
            meta = f"出处 {bvid}"
            if source.get("creator"):
                meta += f" · UP主 {plugin._clip(str(source['creator']), 24)}"
            if source.get("published"):
                meta += f" · {str(source['published'])[:7]}"
            blocks.append(("meta", wrap(meta, font_small, inner),
                           font_small, theme.ink_faint, 14))
        elif source.get("updated_at"):
            blocks.append(("meta", [f"收录 {str(source['updated_at'])[:7]}"],
                           font_small, theme.ink_faint, 14))

    footer = data.get("custom") or f"cnmeme.wiki/词条/{data.get('slug', '')}"
    heights = []
    total = PAD
    for kind, lines, font, color, gap in blocks:
        h = gap + line_h(font) * len(lines)
        if kind == "title":
            # 标题下面那条分割线占 12px，1.7.3 没算进总高，长标题会把页脚挤掉。
            h += 12
        heights.append(h)
        total += h
    total += 22 + line_h(font_small) + PAD

    img = _paper_image(W, total, theme)
    draw = ImageDraw.Draw(img)
    _paper_decor(draw, W)

    y = PAD
    for (kind, lines, font, color, gap), h in zip(blocks, heights):
        y += gap
        lh = line_h(font)
        for line in lines:
            if isinstance(line, str):
                draw_text(draw, (PAD, y), line, font, color,
                           bold=(kind in ("title", "sec", "sub")))
            else:
                x = PAD
                for seg, bold in line:
                    draw_text(draw, (x, y), seg, font, color, bold=bold)
                    x += font.getlength(seg)
            y += lh
        if kind == "title":
            dashed_line(draw, PAD, y + 10, W - PAD, y + 10)
            y += 12

    dashed_line(draw, PAD, total - PAD - 26, W - PAD, total - PAD - 26)
    draw_text(draw, (PAD, total - PAD - 20), footer, font=font_small, fill=theme.ink_faint)

    # 1.7.3 把卡片写进系统临时目录（Linux 是 /tmp，Windows 是用户 Temp）：
    # 一来 Temp 可能被系统清掉导致发图失败，二来容器里 /tmp 常常不可写。
    # 统一放到插件自己的 data 目录下，随数据一起管理。
    out_dir = plugin._cards_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"meme_{time.time_ns()}.png"
    img.save(path)

    # 只保留最近 30 张（跳过刚生成的这张，1.7.3 按毫秒命名还会撞名）
    try:
        olds = [p for p in out_dir.glob("meme_*.png") if p != path]
        olds.sort(key=lambda p: p.name)
        for p in olds[:-29]:
            p.unlink(missing_ok=True)
    except Exception:
        pass
    return path


def _render_annual_report(
    plugin, scope: str, year: int, *, theme: RenderTheme, time, logger, prune_timed_cache
) -> Path:
    ttl = plugin._report_cache_seconds()
    with plugin._report_cache_lock:
        cached = plugin._report_cache.get((scope, year)) if ttl > 0 else None
    if (
        cached
        and cached[1].exists()
        and time.time() - cached[0] < ttl
    ):
        return cached[1]

    load_font = partial(_font, theme=theme, logger=logger)
    load_serif = partial(_font_serif, theme=theme, logger=logger)
    draw_text = partial(_draw_text, theme=theme, logger=logger)
    dashed_line = partial(_dashed_line, fill=theme.line)
    data = plugin._annual_data(scope, year)
    W, PAD = 900, 44
    font_title = load_serif(42, bold=True)
    font_sec = load_serif(26, bold=True)
    font_body = load_font(22)
    font_meta = load_font(20)
    font_small = load_font(18)
    inner = W - PAD * 2

    def line_h(font) -> int:
        return int(getattr(font, "size", 16) * 1.5)

    items: list[tuple] = []
    items.append(("title", f"{year} 年度梗报告"))
    items.append(("sub", f"{data['label']} · 数据只含词库已知梗"))
    items.append(("hr", ""))
    items.append(("section", "全年概览"))
    items.append(
        (
            "text",
            f"提到梗 {data['mentions']} 次 · 涉及 {data['terms']} 个梗"
            f" · 群消息约 {data['msg_count']} 条",
        )
    )
    if data["ranking"]:
        items.append(("section", "本群 Top 10"))
        max_hits = max(x["hits"] for x in data["ranking"]) or 1
        for i, row in enumerate(data["ranking"], 1):
            items.append(("rank", (i, row["term"], row["hits"], row["hits"] / max_hits)))
    if data["new_terms"]:
        items.append(("section", "年度新梗 Top 5"))
        for i, row in enumerate(data["new_terms"], 1):
            items.append(("text", f"{i}. {row['term']} · {row['hits']} 次"))
    if any(data["months"]):
        items.append(("section", "12 个月趋势"))
        items.append(("trend", data["months"]))
    if data["misses"]:
        items.append(("section", "最想问没查到"))
        for row in data["misses"]:
            items.append(("text", f"{row['term']} · 被问 {row['searches']} 次"))
    items.append(("note", "只统计词库已知梗，不记录聊天原文。"))

    def item_h(item: tuple) -> int:
        kind = item[0]
        if kind == "title":
            return line_h(font_title) + 26
        if kind == "sub":
            return line_h(font_meta) + 8
        if kind == "hr":
            return 18
        if kind == "section":
            return line_h(font_sec) + 18
        if kind == "text":
            return line_h(font_body) + 8
        if kind == "rank":
            return 54
        if kind == "trend":
            return 120
        return line_h(font_small) + 12

    total = PAD + sum(item_h(it) for it in items) + 34 + PAD
    total = max(1100, total)
    img = _paper_image(W, total, theme)
    draw = ImageDraw.Draw(img)
    _paper_decor(draw, W)

    y = PAD
    for item in items:
        kind = item[0]
        if kind == "title":
            draw_text(draw, (PAD, y), item[1], font_title, theme.ink_title, bold=True)
            y += line_h(font_title)
            dashed_line(draw, PAD, y + 8, W - PAD, y + 8)
            y += 26
        elif kind == "sub":
            draw_text(draw, (PAD, y), item[1], font_meta, theme.ink_soft)
            y += line_h(font_meta) + 8
        elif kind == "hr":
            y += 18
        elif kind == "section":
            draw_text(draw, (PAD, y), item[1], font_sec, theme.accent, bold=True)
            y += line_h(font_sec) + 18
        elif kind == "text":
            draw_text(draw, (PAD, y), plugin._clip(item[1], 64), font_body, theme.ink)
            y += line_h(font_body) + 8
        elif kind == "rank":
            idx, term, hits, ratio = item[1]
            label = f"{idx}. {plugin._clip(term, 24)}"
            draw_text(draw, (PAD, y), label, font_body, theme.ink)
            value = f"{hits} 次"
            tw = draw.textlength(value, font=font_meta)
            draw_text(draw, (W - PAD - tw, y + 2), value, font_meta, theme.ink_soft)
            bar_w = max(8, int(620 * max(0.0, min(1.0, ratio))))
            draw.rectangle(
                [PAD, y + 32, PAD + bar_w, y + 36], fill=theme.accent
            )
            y += 54
        elif kind == "trend":
            months = item[1]
            peak = max(months) or 1
            base = y + 90
            for i, val in enumerate(months):
                x = PAD + i * 66
                h = int(70 * val / peak) if val else 0
                draw.rectangle(
                    [x, base - h, x + 44, base], fill=theme.accent if val else theme.line
                )
                draw_text(draw, (x + 14, base + 6), f"{i + 1}月", font_small, (107, 114, 128))
            y += 120
        elif kind == "note":
            draw_text(draw, (PAD, y), item[1], font_small, theme.ink_faint)
            y += line_h(font_small) + 12

    dashed_line(draw, PAD, total - PAD - 26, W - PAD, total - PAD - 26)
    footer = "梗百科 v2.1.0 · 年度报告"
    draw_text(draw, (PAD, total - PAD - 20), footer, font_small, theme.ink_faint)

    plugin._cards_dir.mkdir(parents=True, exist_ok=True)
    tag = hashlib.sha1((scope or "global").encode("utf-8")).hexdigest()[:8]
    path = plugin._cards_dir / f"annual_{tag}_{year}.png"
    img.save(path)
    try:
        olds = [p for p in plugin._cards_dir.glob("annual_*.png") if p != path]
        olds.sort(key=lambda p: p.name)
        for p in olds[:-9]:
            p.unlink(missing_ok=True)
    except Exception:  # noqa: BLE001
        pass
    if ttl > 0:
        now = time.time()
        with plugin._report_cache_lock:
            plugin._report_cache[(scope, year)] = (now, path)
            prune_timed_cache(plugin._report_cache, now - ttl, plugin._REPORT_CACHE_MAX)
    return path


def _spec_to_text(spec: dict) -> str:
    """把卡片 spec 转成纯文字：图片模式失败时兜底，text 模式也用它。"""
    lines: list[str] = []
    if spec.get("title"):
        lines.append(str(spec["title"]))
    if spec.get("subtitle"):
        lines.append(str(spec["subtitle"]))
    for sec in spec.get("sections") or []:
        typ = str(sec.get("type") or "")
        if typ == "section":
            if sec.get("title"):
                lines.append("")
                lines.append(str(sec["title"]))
        elif typ == "list":
            rows = sec.get("rows") or sec.get("items") or []
            for i, row in enumerate(rows, 1):
                label = str(row.get("label") or "")
                badge = str(row.get("badge") or "")
                if badge:
                    label += f"（{badge}）"
                value = str(row.get("value") or "")
                lines.append(f"{i}. {label}" + (f" · {value}" if value else ""))
        elif typ == "kv":
            rows = sec.get("rows") or sec.get("items") or []
            for row in rows:
                lines.append(f"{row.get('key', '')}：{row.get('value', '')}")
        elif typ in ("text", "note"):
            text = sec.get("text") or sec.get("value") or ""
            if text:
                lines.append(str(text))
    return "\n".join(lines).strip()


def _render_doc(plugin, kind: str, spec: dict, *, theme: RenderTheme, time, logger) -> Path:
    """通用列表/说明卡片。命令输出尽量只维护一份 spec。"""
    if int(spec.get("columns") or 1) >= 2:
        return plugin._render_doc_columns(kind, spec)
    load_font = partial(_font, theme=theme, logger=logger)
    load_serif = partial(_font_serif, theme=theme, logger=logger)
    draw_text = partial(_draw_text, theme=theme, logger=logger)
    dashed_line = partial(_dashed_line, fill=theme.line)
    W, PAD = 900, 44
    font_title = load_serif(42, bold=True)
    font_sub = load_font(20)
    font_sec = load_serif(26, bold=True)
    font_label = load_font(22)
    font_body = load_font(21)
    font_meta = load_font(19)
    font_small = load_font(17)
    accent = theme.accent
    dark = theme.ink
    gray = theme.ink_soft
    line_color = theme.line
    inner = W - PAD * 2

    def line_h(font) -> int:
        return int(getattr(font, "size", 16) * 1.5)

    def wrap(text: str, font, width: int) -> list[str]:
        out: list[str] = []
        for para in str(text or "").split("\n"):
            para = para.strip()
            if not para:
                continue
            cur = ""
            for ch in para:
                if font.getlength(cur + ch) <= width:
                    cur += ch
                else:
                    if cur:
                        out.append(cur)
                    cur = ch
            if cur:
                out.append(cur)
        return out

    def clip_px(text: str, font, width: int) -> str:
        text = str(text or "")
        if font.getlength(text) <= width:
            return text
        cur = ""
        for ch in text:
            if font.getlength(cur + ch + "…") > width:
                break
            cur += ch
        return (cur or text[:1]) + "…"

    max_rows = int(spec.get("max_rows", 20) or 20)
    sections = spec.get("sections") or []
    total_rows = sum(
        len(sec.get("rows") or sec.get("items") or [])
        for sec in sections
        if str(sec.get("type") or "") == "list"
    )
    shown_rows = 0

    ops: list[tuple] = []
    if spec.get("title"):
        ops.append(("title", str(spec["title"])))
    if spec.get("subtitle"):
        ops.append(("sub", str(spec["subtitle"])))
    ops.append(("hr", ""))
    for sec in sections:
        typ = str(sec.get("type") or "")
        if typ == "section":
            if sec.get("title"):
                ops.append(("section", str(sec["title"])))
            continue
        if typ == "list":
            rows = sec.get("rows") or sec.get("items") or []
            for row in rows:
                if shown_rows >= max_rows:
                    continue
                shown_rows += 1
                ops.append(("list", row))
            continue
        if typ == "kv":
            for row in sec.get("rows") or sec.get("items") or []:
                ops.append(("kv", row))
        elif typ in ("text", "note"):
            ops.append((typ, sec.get("text") or sec.get("value") or ""))
    if total_rows > shown_rows:
        ops.append(("note", f"还有 {total_rows - shown_rows} 条，发原指令查看全部。"))

    def measure(op: tuple) -> int:
        k = op[0]
        if k == "title":
            return line_h(font_title) + 26
        if k == "sub":
            return line_h(font_sub) + 10
        if k == "hr":
            return 16
        if k == "section":
            return line_h(font_sec) + 18
        if k == "list":
            row = op[1]
            h = line_h(font_label)
            if row.get("value"):
                h += line_h(font_meta)
            if row.get("bar") is not None:
                h += 12
            return h + 12
        if k == "kv":
            return line_h(font_body) + 8
        if k == "note":
            return line_h(font_small) * max(1, len(wrap(op[1], font_small, inner))) + 10
        return line_h(font_body) * max(1, len(wrap(op[1], font_body, inner))) + 8

    footer = str(spec.get("footer") or "梗百科 v2.1.0")
    total_h = PAD + sum(measure(op) for op in ops) + 34 + PAD
    img = _paper_image(W, total_h, theme)
    draw = ImageDraw.Draw(img)
    _paper_decor(draw, W)

    y = PAD
    for op in ops:
        k = op[0]
        if k == "title":
            draw_text(draw, (PAD, y), clip_px(op[1], font_title, inner), font_title, theme.ink_title, bold=True)
            y += line_h(font_title)
            dashed_line(draw, PAD, y + 8, W - PAD, y + 8)
            y += 26
        elif k == "sub":
            draw_text(draw, (PAD, y), clip_px(op[1], font_sub, inner), font_sub, gray)
            y += line_h(font_sub) + 10
        elif k == "hr":
            y += 16
        elif k == "section":
            draw_text(draw, (PAD, y), clip_px(op[1], font_sec, inner), font_sec, accent, bold=True)
            y += line_h(font_sec) + 18
        elif k == "list":
            row = op[1]
            label = str(row.get("label") or "")
            badge = str(row.get("badge") or "")
            badge_w = int(draw.textlength(f"（{badge}）", font=font_meta)) if badge else 0
            label = clip_px(label, font_label, inner - badge_w - 12)
            draw_text(draw, (PAD, y), label, font_label, dark)
            if badge:
                draw_text(
                    draw,
                    (PAD + int(draw.textlength(label, font=font_label)) + 8, y + 3),
                    f"（{badge}）",
                    font_meta,
                    accent if badge == "管理员" else gray,
                )
            y += line_h(font_label)
            if row.get("value"):
                draw_text(
                    draw,
                    (PAD, y),
                    clip_px(str(row["value"]), font_meta, inner),
                    font_meta,
                    gray,
                )
                y += line_h(font_meta)
            if row.get("bar") is not None:
                try:
                    ratio = max(0.0, min(1.0, float(row["bar"])))
                except (TypeError, ValueError):
                    ratio = 0.0
                bar_w = max(8, int(620 * ratio))
                draw.rectangle([PAD, y + 3, PAD + bar_w, y + 7], fill=accent)
                y += 12
            y += 12
        elif k == "kv":
            row = op[1]
            text = f"{row.get('key', '')}：{row.get('value', '')}"
            draw_text(draw, (PAD, y), clip_px(text, font_body, inner), font_body, dark)
            y += line_h(font_body) + 8
        elif k == "note":
            for line in wrap(op[1], font_small, inner):
                draw_text(draw, (PAD, y), line, font_small, theme.ink_faint)
                y += line_h(font_small)
            y += 10
        else:
            for line in wrap(op[1], font_body, inner):
                draw_text(draw, (PAD, y), line, font_body, dark)
                y += line_h(font_body)
            y += 8

    dashed_line(draw, PAD, total_h - PAD - 26, W - PAD, total_h - PAD - 26)
    draw_text(draw, (PAD, total_h - PAD - 20), footer, font_small, theme.ink_faint)

    plugin._cards_dir.mkdir(parents=True, exist_ok=True)
    safe_kind = re.sub(r"[^A-Za-z0-9_-]+", "_", kind or "doc")[:24]
    path = plugin._cards_dir / f"doc_{safe_kind}_{time.time_ns()}.png"
    img.save(path)
    try:
        olds = [p for p in plugin._cards_dir.glob("doc_*.png") if p != path]
        olds.sort(key=lambda p: p.name)
        for p in olds[:-39]:
            p.unlink(missing_ok=True)
    except Exception:  # noqa: BLE001
        pass
    return path


def _render_doc_columns(plugin, kind: str, spec: dict, *, theme: RenderTheme, time, logger) -> Path:
    """两列说明卡片：按 section 分组，顺序切成左右两栏，两栏尽量等高。"""
    load_font = partial(_font, theme=theme, logger=logger)
    load_serif = partial(_font_serif, theme=theme, logger=logger)
    draw_text = partial(_draw_text, theme=theme, logger=logger)
    dashed_line = partial(_dashed_line, fill=theme.line)
    W, PAD, GAP = 1240, 48, 44
    col_w = (W - PAD * 2 - GAP) // 2
    font_title = load_serif(40, bold=True)
    font_sub = load_font(19)
    font_sec = load_serif(23, bold=True)
    font_label = load_font(19)
    font_meta = load_font(16)
    font_badge = load_font(14)
    font_small = load_font(15)
    accent = theme.accent
    dark = theme.ink
    gray = theme.ink_soft
    faint = theme.ink_faint
    line_color = theme.line

    def line_h(font) -> int:
        return int(getattr(font, "size", 16) * 1.45)

    def wrap(text: str, font, width: int) -> list[str]:
        out: list[str] = []
        for para in str(text or "").split("\n"):
            para = para.strip()
            if not para:
                continue
            cur = ""
            for ch in para:
                if font.getlength(cur + ch) <= width:
                    cur += ch
                else:
                    if cur:
                        out.append(cur)
                    cur = ch
            if cur:
                out.append(cur)
        return out

    def fit(text: str, font, width: int) -> str:
        text = str(text or "")
        if font.getlength(text) <= width:
            return text
        cur = ""
        for ch in text:
            if font.getlength(cur + ch + "…") > width:
                break
            cur += ch
        return (cur or text[:1]) + "…"

    groups: list[dict] = []
    current: dict | None = None
    for sec in spec.get("sections") or []:
        typ = str(sec.get("type") or "")
        if typ == "section":
            current = {"title": str(sec.get("title") or ""), "rows": []}
            groups.append(current)
        elif typ in ("list", "kv") and current is not None:
            current["rows"].extend(sec.get("rows") or sec.get("items") or [])
        elif typ in ("text", "note"):
            text = str(sec.get("text") or sec.get("value") or "")
            if not text:
                continue
            if current is None:
                current = {"title": "", "rows": []}
                groups.append(current)
            current["rows"].append({"label": text, "value": ""})
    if not groups:
        groups = [{"title": "", "rows": []}]

    def layout(row: dict) -> tuple[tuple, int]:
        label = str(row.get("label") or row.get("key") or "")
        badge = str(row.get("badge") or "")
        badge_txt = f"（{badge}）" if badge else ""
        badge_w = int(font_badge.getlength(badge_txt)) + 10 if badge_txt else 0
        label = fit(label, font_label, col_w - badge_w - 12)
        label_w = int(font_label.getlength(label))
        desc = str(row.get("value") or "")
        avail = max(60, col_w - badge_w - label_w - 16)
        if desc and font_meta.getlength(desc) <= avail:
            return ("line", label, desc, badge_txt, badge_w), line_h(font_label) + 9
        lines = wrap(desc, font_meta, col_w) if desc else []
        return ("stack", label, lines, badge_txt, badge_w), line_h(font_label) + len(lines) * line_h(font_meta) + 7

    def group_height(group: dict) -> int:
        height = line_h(font_sec) + 14 if group["title"] else 0
        for row in group["rows"]:
            height += layout(row)[1]
        return height + 12

    heights = [group_height(g) for g in groups]
    split = max(1, len(groups) // 2)
    best: tuple[int, int] | None = None
    for index in range(1, len(groups)):
        left, right = sum(heights[:index]), sum(heights[index:])
        score = max(left, right)
        if best is None or score < best[0]:
            best = (score, index)
    if best is not None:
        split = best[1]
    columns = [groups[:split], groups[split:]]
    col_heights = [sum(group_height(g) for g in col) for col in columns]
    body_h = max(col_heights) if col_heights else 0

    title = str(spec.get("title") or "")
    subtitle = str(spec.get("subtitle") or "")
    footer = str(spec.get("footer") or "梗百科 v2.1.0")
    head_h = PAD
    if title:
        head_h += line_h(font_title) + 12
    if subtitle:
        head_h += line_h(font_sub) + 8
    head_h += 18
    total_h = head_h + body_h + 18 + 26 + PAD
    img = _paper_image(W, total_h, theme)
    draw = ImageDraw.Draw(img)
    _paper_decor(draw, W)

    y = PAD
    if title:
        draw_text(draw, (PAD, y), fit(title, font_title, W - PAD * 2), font_title, theme.ink_title, bold=True)
        y += line_h(font_title) + 12
    if subtitle:
        draw_text(draw, (PAD, y), fit(subtitle, font_sub, W - PAD * 2), font_sub, gray)
        y += line_h(font_sub) + 8
    dashed_line(draw, PAD, y + 4, W - PAD, y + 4)
    y += 18

    for index, column in enumerate(columns):
        x = PAD + index * (col_w + GAP)
        cy = y
        for group in column:
            if group["title"]:
                draw_text(draw, (x, cy), fit(group["title"], font_sec, col_w), font_sec, accent, bold=True)
                cy += line_h(font_sec) + 14
            for row in group["rows"]:
                row_layout, _row_h = layout(row)
                kind_row, label, desc, badge_txt, badge_w = row_layout
                draw_text(draw, (x, cy), label, font_label, dark)
                if badge_txt:
                    draw_text(
                        draw,
                        (x + col_w - badge_w + 6, cy + 3),
                        badge_txt,
                        font_badge,
                        accent if "管理员" in badge_txt else faint,
                    )
                if kind_row == "line":
                    draw_text(
                        draw,
                        (x + int(font_label.getlength(label)) + 12, cy + 2),
                        desc,
                        font_meta,
                        gray,
                    )
                    cy += line_h(font_label) + 9
                else:
                    cy += line_h(font_label)
                    for line in desc:
                        draw_text(draw, (x, cy), line, font_meta, gray)
                        cy += line_h(font_meta)
                    cy += 7
            cy += 12

    dashed_line(draw, PAD, total_h - PAD - 26, W - PAD, total_h - PAD - 26)
    draw_text(draw, (PAD, total_h - PAD - 20), footer, font_small, faint)

    plugin._cards_dir.mkdir(parents=True, exist_ok=True)
    safe_kind = re.sub(r"[^A-Za-z0-9_-]+", "_", kind or "doc")[:24]
    path = plugin._cards_dir / f"doc_{safe_kind}_{time.time_ns()}.png"
    img.save(path)
    try:
        olds = [p for p in plugin._cards_dir.glob("doc_*.png") if p != path]
        olds.sort(key=lambda p: p.name)
        for p in olds[:-39]:
            p.unlink(missing_ok=True)
    except Exception:  # noqa: BLE001
        pass
    return path


async def _rich(plugin, event: AstrMessageEvent, spec: dict, text: str, kind: str, *, asyncio, logger):
    """只读列表/统计的统一出口：image 模式发图，其余发文字；渲染失败回退文字。"""
    fallback = text or plugin._spec_to_text(spec)
    if not plugin._want_image():
        yield event.plain_result(fallback)
        return
    try:
        path = await asyncio.to_thread(plugin._render_doc, kind, spec)
        yield event.image_result(path.resolve().as_posix())
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 卡片渲染失败，回退文字: {exc}")
        yield event.plain_result(fallback)


def _help_spec(help_sections) -> dict:
    sections: list[dict] = []
    for group, rows in help_sections:
        sections.append({"type": "section", "title": group})
        sections.append(
            {
                "type": "list",
                "rows": [
                    {
                        "label": cmd,
                        "value": desc,
                        "badge": "管理员" if admin else "所有人",
                    }
                    for cmd, desc, admin in rows
                ],
            }
        )
    return {
        "title": "梗百科指令帮助",
        "subtitle": "v2.1.0 · 带「管理员」的指令受 /梗权限 控制",
        "sections": sections,
        "footer": "梗百科 v2.1.0",
        "columns": 2,
    }
