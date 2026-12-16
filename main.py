"""梗百科：遇到不懂的网络梗时，先查本地全量字典，再查 cnmeme.wiki 公开 API。

设计要点：
- 本地字典：`index.json` 由抓取数据生成（标题→slug），命中后直接读 `details/<slug>.json`，
  约 2ms 返回；未命中才走在线 API，并把详情落盘，下次本地命中。
- 只读公开接口，无需 Key；带 6 小时内存缓存。
- 返回内容把「怎么用/怎么接」放最前，控制在 1200 字内。
"""

import asyncio
import base64
import contextlib
import hashlib
import html as htmllib
import json
import os
import platform
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
import threading
import urllib.parse
import unicodedata
from collections import deque
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import aiohttp
from PIL import Image, ImageFont
from quart import jsonify, request

from .recycle_guard import read_tombstones, recycle_key, recycle_lock
from .correction_source import SourceReadError, correction_urls, fetch_correction_sources
from .archive_draft import parse_summary, metadata_values
from . import tag_catalog
from . import gate
from .services import archive_svc, community_svc, contrib_svc, lookup_svc, quiz_svc, render_svc, sync_svc, webui_svc

from astrbot.api import llm_tool, logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, register

API_BASE = "https://cnmeme.wiki/api/v1/public/memes"
WIKI_ORIGIN = "https://cnmeme.wiki"
INTEGRATION_ENTRY_PATH = "/api/v1/integrations/entry-requests"
INTEGRATION_VIDEO_PATH = "/api/v1/integrations/video-requests"
INTEGRATION_REQUEST_PATH = "/api/v1/integrations/requests/"
PUBLIC_MEMES_PATH = "/api/v1/public/memes"
PLUGIN_DIR = Path(__file__).parent
BUNDLED_DB_PATH = PLUGIN_DIR / "data" / "memes.db"   # 随插件分发的只读快照
DEFAULT_DATA_DIR = PLUGIN_DIR / "data"               # 兜底（拿不到 plugin_data 时）
SYNC_SCRIPT = PLUGIN_DIR / "scripts" / "sync_memes.py"
# 同步脚本的总硬上限（两条入口共用）。全量更新需要预留 1 小时；
# 外层只负责最后收割，真正的节奏由脚本内部的
# 协作截止（--budget + pack 预留）控制，到点会自己停下并保留旧库。
SYNC_HARD_TIMEOUT = 3600.0
SYNC_TIMEOUT_MSG = "同步超过 3600 秒，已强制结束"
# 协作抓取预算（秒）：脚本会在这个时间内尽量抓，剩下的时间留给重建词库与收尾。
# 3600（外层硬上限）- 540（pack 上限）- 20（收尾）再留 40 秒余量 = 3000。
# 没有「0 = 不限」：只接受有限区间，越界按边界值执行。
SYNC_BUDGET_DEFAULT = 3000.0
SYNC_BUDGET_MIN = 60.0
SYNC_BUDGET_MAX = 3000.0
SYNC_SUMMARY_PREFIX = "SYNC_SUMMARY "
# 一键整理没填方向时的默认要求：只核对已有材料，不引入新渠道。
ARCHIVE_REFRESH_DIRECTION = (
    "按现有材料重新核对「来源」和「用法」，删掉混入的同名无关内容（例如同名景点、商品、新闻），"
    "保留已有参考链接与真实清空，不要新增材料里没有的事实。"
)
# 一键整理：一次点击就把「启动那一刻的档案快照」整轮跑完，中途按固定队列自己往下走，
# 不需要再点第二次，也没有条数上限。ARCHIVE_BATCH_CHUNK 是每处理多少条让出一次
# 事件循环（面板刷新进度、响应取消要机会），ARCHIVE_BATCH_BUDGET 只是防止任务
# 无限挂着的兜底时限——不是每轮配额，也不套用同步脚本那 1 小时的限制。
ARCHIVE_BATCH_CHUNK = 10
ARCHIVE_BATCH_BUDGET = 7200.0
ARCHIVE_BATCH_MIN_ROOM = 15.0
CACHE_TTL = 6 * 3600
CACHE_MAX = 300
MAX_CHARS = 1200
SEARCH_CLIP = 900           # 联网搜索结果注入上限（字符）
TIMEOUT = 12
FAST_TIMEOUT = 3.0          # 预查 cnmeme API 的总超时；当前服务常见 0.9–1.3s，留足抖动余量
UA = "AstrBot-memewiki/1.0"

# `lookup()` 查不到时返回的固定开头。1.7.3 在三处直接写这个中文前缀做「命中了空结果」
# 的判断（改文案就静默失效），统一提取成常量并由 lookup() 复用。
MISS_SENTINEL = "词库里没有收录"

# 2.0 帮助表：命令、说明、是否管理指令。测试会拿它和 main.py 里的
# @filter.command 名字对账，新增指令忘了写帮助会直接挂测试。
_HELP_SECTIONS = (
    ("查梗", (
        ("/梗 <词>", "查词条，默认出卡片", False),
        ("/梗百科帮助", "这张表（别名 /梗帮助）", False),
    )),
    ("群黑话", (
        ("/黑话 <名称> <含义>", "记一条本群黑话", True),
        ("/黑话 列表", "看本群 + 全局", False),
        ("/黑话 删除 <名称>", "删一条", True),
        ("/黑话 全局 <名称> <含义>", "写全局黑话", True),
    )),
    ("别名", (
        ("/梗别名 <叫法> <词条>", "给词条起个别名（本群）", False),
        ("/梗别名 列表", "看本群 + 全局", False),
        ("/梗别名 删除 <叫法>", "管理员或添加者删", True),
        ("/梗别名 全局 <叫法> <词条>", "写全局别名（管理员）", True),
    )),
    ("投稿", (
        ("/梗上传 <标题>=<正文>", "投稿新词条（站方审核）", True),
        ("/梗视频 <BV号> <理由>", "提交视频给梗Wiki解析（站方审核）", True),
        ("/梗关键词 <词条>=<词1,词2>", "补充关键词，一次最多 5 个", True),
        ("/梗反馈 <词条> <问题>", "反馈词条有误，改来源或用法送审", False),
        ("/梗别名 上传 [叫法…]", "把全局别名提交到站上", True),
        ("/梗投稿", "最近 10 条投稿", False),
        ("/梗投稿 状态 <编号>", "查单条审核进度", False),
    )),
    ("榜单", (
        ("/梗榜", "近 7 天", False),
        ("/梗榜 月", "近 30 天", False),
        ("/梗榜 总", "全部", False),
    )),
    ("玩法", (
        ("/猜梗", "开一局：默认 60 秒内 @我 接梗", False),
        ("/猜梗 开|关", "管理员开关本群猜梗", True),
        ("/梗昵称 <名字>", "改猜梗榜显示名", False),
        ("/梗积分", "看本群猜梗榜", False),
        ("/梗积分 清除", "删自己的猜梗记录", False),
    )),
    ("风格", (
        ("/梗风格", "查看本群接梗风格", False),
        ("/梗风格 接梗|玩梗|不懂", "切换本群风格", True),
    )),
    ("年报", (
        ("/梗年报 [年份]", "年度梗报告，默认今年", False),
    )),
    ("档案", (
        ("/梗档案", "梗档案第一页，每页10条", False),
        ("/梗档案 <编号或词>", "看单条；数字词名用 按名 666", False),
        ("/梗档案 翻页 <页码>", "翻页不改变词条编号", False),
        ("/梗档案 重整 <编号或词> | 方向", "单条纠错并保存；数字词名加 按名", True),
        ("/梗档案 删除 <编号或词>", "移入回收站；数字词名加 按名", True),
        ("/梗档案 清空", "确认后全部移入回收站", True),
        ("/梗档案 上传 <编号或词>", "把这条档案全文投稿到站方审核；数字词名加 按名", True),
    )),
    ("联网", (
        ("/网搜", "查看联网搜索状态", False),
        ("/网搜 auto|plugin|model|off", "切换联网搜索模式", True),
    )),
    ("设置", (
        ("/梗权限", "查看管理指令权限", True),
        ("/梗权限 管理 管理员|所有人", "改本群管理权限", True),
        ("/梗群名 [名称|清除]", "设置本群在面板里的显示名", True),
    )),
)

# ---------------- 2.0：群隔离（scope）与 v2 存储 ----------------
# scope 直接取 AstrBot 的 unified_msg_origin（如 aiocqhttp:GroupMessage:123456），
# 私聊/无法识别时统一为空串 ""（代表全局）。外部传入的 scope 只接受这套字符，
# 避免把它拼进 SQL/文件名时出现意外字符。
# 1.7.5 的扁平配置键。2.0 的分组 schema 会让 AstrBot 在加载时按新 schema 重建配置，
# 这些不可见的顶层键先保住旧值，initialize() 再把非默认值搬进对应分组并清空。
_LEGACY_CONFIG = {
    "reply_mode": ("basic", "image"),
    "inject_guidance": ("basic", True),
    "guidance_text": ("basic", ""),
    "inject_budget_chars": ("basic", 1200),
    "inject_deadline": ("basic", 6.0),
    "reply_style": ("basic", "joke"),
    "auto_sync_enable": ("sync", False),
    "auto_sync_hour": ("sync", 4),
    "sync_detail_limit": ("sync", 1000),
    "search_mode": ("search", "auto"),
    "search_max_chars": ("search", 10),
    "search_timeout": ("search", 6.0),
    "gate_mode": ("search", "llm"),
    "gate_provider_id": ("search", ""),
    "gate_timeout": ("search", 1.2),
    "gate_cache_ttl": ("search", 600),
    "archive_enable": ("archive", True),
    "archive_ttl_days": ("archive", 90),
    "archive_miss_ttl_days": ("archive", 3),
}
_LEGACY_MISSING = object()

_SCOPE_RE = re.compile(r"^[A-Za-z0-9_:.\-]{0,128}$")


async def _json_body(request) -> dict:
    data = await request.get_json(silent=True)
    return data if isinstance(data, dict) else {}


def _valid_scope(scope: Any) -> str:
    text = str(scope or "").strip()
    if not text:
        return ""
    return text if _SCOPE_RE.match(text) else ""


def _scoped_load(raw: Any) -> tuple[dict, dict]:
    """把 v1 扁平表或 v2 分组表统一读成 (global, groups)。

    v1 没有 version 字段，整份就是全局表；v2 的 groups 里只保留合法 scope。
    读不懂的一律按空表处理，绝不让旧文件把插件启动搞挂。
    """
    if isinstance(raw, dict) and raw.get("version") == 2:
        glob = raw.get("global")
        groups = raw.get("groups")
        if isinstance(glob, dict) and isinstance(groups, dict):
            clean: dict[str, dict] = {}
            for scope, table in groups.items():
                key = _valid_scope(scope)
                if key and isinstance(table, dict):
                    clean[key] = table
            return glob, clean
    return (raw if isinstance(raw, dict) else {}), {}


def _scoped_payload(glob: dict, groups: dict[str, dict]) -> dict:
    return {
        "version": 2,
        "global": glob,
        "groups": {scope: table for scope, table in groups.items() if table},
    }


# ---------------- 2.0：群梗榜（Trie + 内存缓冲） ----------------
# 4.29.x 有 EventMessageType.ALL；老版本没有时条件注册会失败，这里降级为
# 只从 prefetch/指令计数（见 _watch_group_message 的注释）。
_EVENT_ALL = getattr(getattr(filter, "EventMessageType", None), "ALL", None)

_QUIZ_PROMPT = """你是群聊「猜梗」游戏的裁判。玩家在本局作答时间内 @ 机器人，说出一个梗的来历或用法。
按 0–3 分四档打分：
3 接住了：给出这个梗的标准接法/原句，或造出语感一致的句子；
2 说对了：说清出处（视频/作品/人物/UP 主）或用法；
1 沾边：提到相关实体，但没说到点上；
0 没接住：无关、复述题面、纯问句、闲聊。
只输出 JSON，不要解释：{"scores":[{"id":"A1","score":3,"why":"接住了原句"}]}
why 不超过 20 字。"""


class _TermTrie:
    """纯标准库 Trie：最长优先、互不重叠地扫出一条消息里的已知词。"""

    __slots__ = ("root",)

    def __init__(self):
        self.root: dict = {}

    def add(self, term: str) -> None:
        text = str(term or "").strip()
        if not text:
            return
        node = self.root
        for ch in text:
            node = node.setdefault(ch, {})
        node["\0"] = text

    def match(self, text: str, limit: int = 3) -> list[str]:
        out: list[str] = []
        i, n = 0, len(text or "")
        while i < n and len(out) < limit:
            node, j, best = self.root, i, None
            while j < n and text[j] in node:
                node = node[text[j]]
                j += 1
                if "\0" in node:
                    best = (node["\0"], j)
            if best:
                out.append(best[0])
                i = best[1]
            else:
                i += 1
        return out


def _day_str(ts: float | None = None) -> str:
    return time.strftime("%Y-%m-%d", time.localtime(ts if ts is not None else time.time()))


# 渲染用字体：按顺序找第一个能用的（Linux Noto → Windows/macOS 常见字体）
_FONT_CANDIDATES_REG = [
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJKsc-Regular.otf",
    "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "C:/Windows/Fonts/msyh.ttc",
    "C:/Windows/Fonts/simhei.ttf",
    "/System/Library/Fonts/PingFang.ttc",
]
_FONT_CANDIDATES_BOLD = [
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJKsc-Bold.otf",
    "C:/Windows/Fonts/msyhbd.ttc",
    "/System/Library/Fonts/PingFang.ttc",
]


# 随包字体：先内置、再系统，最后才 PIL 默认字体。
# 内置的是**完整**中文字体（不是子集）——用户会自建梗、词库也会每天新增，
# 子集一旦漏字就成方块。选 Noto Sans SC Regular（8.3MB，含扩展 A/B），
# 而不是 16.4MB 的完整 Noto Sans CJK（那样 zip 会超过市场的 16MB 上限）。
_FONT_DIR = PLUGIN_DIR / "assets" / "fonts"
_FONT_BUNDLED_REG = _FONT_DIR / "NotoSansSC-Regular.otf"
_FONT_BUNDLED_BOLD = _FONT_DIR / "NotoSansSC-Bold.otf"   # 目前没有（单字重省体积），留位

_MD_BOLD_RE = re.compile(r"\*\*([^*]+)\*\*")


# ── 出图视觉：briefing-board 白板 / 纸条 / 蓝铅笔 ──────────────────
_PAPER_BG = (245, 242, 231)
_PAPER_GRID = (238, 233, 220)
_PAPER_EDGE = (217, 211, 197)
_INK = (43, 43, 43)
_INK_TITLE = (35, 35, 35)
_INK_SOFT = (95, 90, 80)
_INK_FAINT = (139, 133, 119)
_ACCENT = (47, 93, 140)
_LINE = (207, 200, 182)
_NOTE = (165, 55, 43)

_FONT_CANDIDATES_SERIF = [
    "/usr/share/fonts/opentype/noto/NotoSerifCJK-Regular.ttc",
    "C:/Windows/Fonts/simsun.ttc",
]
_FONT_CANDIDATES_SERIF_BOLD = [
    "/usr/share/fonts/opentype/noto/NotoSerifCJK-Bold.ttc",
    "C:/Windows/Fonts/simsun.ttc",
]

_RENDER_THEME = render_svc.RenderTheme(
    paper_bg=_PAPER_BG,
    paper_grid=_PAPER_GRID,
    paper_edge=_PAPER_EDGE,
    ink=_INK,
    ink_title=_INK_TITLE,
    ink_soft=_INK_SOFT,
    ink_faint=_INK_FAINT,
    accent=_ACCENT,
    line=_LINE,
    note=_NOTE,
    font_bundled_reg=_FONT_BUNDLED_REG,
    font_bundled_bold=_FONT_BUNDLED_BOLD,
    font_candidates_reg=_FONT_CANDIDATES_REG,
    font_candidates_bold=_FONT_CANDIDATES_BOLD,
    font_candidates_serif=_FONT_CANDIDATES_SERIF,
    font_candidates_serif_bold=_FONT_CANDIDATES_SERIF_BOLD,
    md_bold_re=_MD_BOLD_RE,
)

# Keep one font cache for card rendering and diagnostics.
_load_font = render_svc._load_font


def _font_paths(bold: bool) -> list[str]:
    return render_svc._font_paths(bold, _RENDER_THEME)


def bold_is_synthetic() -> bool:
    """没有独立粗体面时为 True：粗体靠 stroke_width=1 描边模拟。"""
    return render_svc.bold_is_synthetic(_RENDER_THEME, logger)


def font_source() -> str:
    """返回当前实际使用的字体（调试/排查用）。"""
    return render_svc.font_source(_RENDER_THEME, logger)


def _font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    return render_svc._font(size, bold, theme=_RENDER_THEME, logger=logger)


def _is_bold_face(font) -> bool:
    """当前字体文件本身是不是粗体面（Noto/微软雅黑粗体等）。"""
    return render_svc._is_bold_face(font)


def _draw_text(draw, xy, text: str, font, fill, bold: bool = False) -> None:
    """粗体优先用真粗体面；没有独立粗体面时用 1px 描边模拟（随包只有常规面）。"""
    render_svc._draw_text(draw, xy, text, font, fill, bold, theme=_RENDER_THEME, logger=logger)


def _font_serif(size: int, bold: bool = False):
    """标题/小标题用的衬线面（服务器上是 Noto Serif CJK）；找不到就退回正文字体。"""
    return render_svc._font_serif(size, bold, theme=_RENDER_THEME, logger=logger)


def _paper_image(w: int, h: int) -> Image.Image:
    """暖纸底 + 细网格 + 双层纸边，卡片/说明图共用。"""
    return render_svc._paper_image(w, h, _RENDER_THEME)


def _paper_decor(draw, w: int) -> None:
    """顶部胶带 + 两枚蓝磁钉。"""
    render_svc._paper_decor(draw, w)


def _dashed_line(draw, x0: int, y0: int, x1: int, y1: int,
                 fill=_LINE, width: int = 2, dash: int = 9, gap: int = 7) -> None:
    render_svc._dashed_line(draw, x0, y0, x1, y1, fill, width, dash, gap)


def _md_inline_runs(text: str) -> list[tuple[str, bool]]:
    """把一行 Markdown 拆成 (片段, 是否粗体)：去掉行首 # 与 `code` 标记。"""
    return render_svc._md_inline_runs(text, _MD_BOLD_RE)


def _md_wrap(text: str, font, width: int) -> list[list[tuple[str, bool]]]:
    """按字符宽度折行，保留每段的粗体标记；卡片正文用。"""
    return render_svc._md_wrap(text, font, width, _MD_BOLD_RE)


def _md_paragraphs(text: str) -> list[tuple[str, str]]:
    """Markdown 正文 -> [(kind, 行)]；kind 为 p（段落）/li（列表）/h（小标题）。"""
    return render_svc._md_paragraphs(text)


def _source_video_line(source: dict) -> str:
    """把 source.bvid 拼成可点的 B 站原文链接；没有 bvid 时返回空串。"""
    if not isinstance(source, dict):
        return ""
    bvid = str(source.get("bvid") or "").strip()
    if not bvid:
        return ""
    video = f"https://www.bilibili.com/video/{bvid}"
    bits = []
    if source.get("creator"):
        bits.append(f"UP主 {source['creator']}")
    if source.get("published"):
        bits.append(str(source["published"])[:7])
    if bits:
        video += "（" + "，".join(bits) + "）"
    return video


def _is_single_digit(text: str) -> bool:
    """单个数字（含全角）不算梗：不查词库。"""
    s = str(text or "").strip()
    return len(s) == 1 and s.isdigit()


def _is_single_alnum(text: str) -> bool:
    """单个数字或字母：只有整条消息就是它时才进梗榜。

    「6」「A」在群里单独发是梗，夹在句子里（我6点下班）不是；
    汉字单字不在此列（照常按标题计数）。
    """
    s = str(text or "").strip()
    if len(s) != 1:
        return False
    return s.isdigit() or (s.isascii() and s.isalpha())


# 单个汉字「梗」几乎每句话都会带，进榜只会刷屏；查词不受影响。
_RANKING_SKIP_TERMS = frozenset({"梗"})


def _fs_path(path) -> str:
    r"""给 Windows 长路径加 `\\?\` 前缀，POSIX 上原样返回。

    详情缓存的文件名是 slug 的 percent-encoding（中文一字 9 个字符），长 slug 拼出来的
    绝对路径很容易顶破 MAX_PATH(260)。1.7.3 没有这层处理，这类词条会一直读写失败
    （Windows 报 WinError 206「文件名或扩展名太长」），而且失败被吞掉，只表现为「查不到」。
    """
    text = str(path)
    if os.name != "nt" or len(text) < 200 or text.startswith("\\\\?\\"):
        return text
    full = os.path.abspath(text)
    if full.startswith("\\\\"):
        return "\\\\?\\UNC\\" + full[2:]
    return "\\\\?\\" + full


def _replace_with_retry(src, dst, tries: int = 16, delay: float = 0.05) -> None:
    """原子替换，并容忍 Windows 的「文件被占用」。

    POSIX 上 `os.replace` 对「目标文件正被读」是安全的；Windows 上同一操作会抛
    `PermissionError: [WinError 32] 另一个程序正在使用此文件`。插件和同步脚本会同时
    碰同一份词库/缓存，所以这里统一重试，避免 Windows 上偶发「换库失败」。

    1.7.3 这里默认 40 次 × 0.15s（最坏 6 秒）且被 8 处 async 方法同步调用，会卡住
    整个事件循环；1.7.4 把总预算压到 1 秒内（退避 0.05→0.20），调用方一律走线程。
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
                logger.warning(f"文件被占用，正在重试替换：{dst}（最多 {tries} 次）")
            time.sleep(delay * (1 + attempt // 5))
    if last is None:  # 理论上到不了，但 -O 下 assert 会被剥掉，不能靠它
        raise OSError(f"替换文件失败：{dst}")
    raise last


def _write_text(path, text: str) -> None:
    """UTF-8（无 BOM）、同目录独占临时文件、fsync 后原子替换。"""
    path = Path(path)
    parent = _fs_path(path.parent)
    os.makedirs(parent, exist_ok=True)
    # mkstemp 创建即限制为 POSIX 0600，凭证写入不会经历宽权限窗口。
    # 不使用原文件名作前缀：详情缓存的文件名可能已接近文件系统上限。
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=".memewiki-", suffix=".tmp")
    try:
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n", closefd=False) as fh:
                fh.write(text)
                fh.flush()
                os.fsync(fh.fileno())
        finally:
            os.close(fd)
        _replace_with_retry(tmp, path)
    finally:
        with contextlib.suppress(OSError):
            Path(tmp).unlink(missing_ok=True)


async def _aliases_io(func, *args):
    """在持有别名锁的协程内 offload；取消后也不能让未结束的线程和写入交叠。"""
    worker = asyncio.create_task(asyncio.to_thread(func, *args))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        while not worker.done():
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.shield(worker)
        if not worker.cancelled():
            worker.exception()  # 取出异常，但不覆盖发起方的取消。
        raise


def _prune_timed_cache(cache: dict, cutoff: float, limit: int) -> None:
    """第一列是可比较时间戳；先删过期项，再淘汰最早的时间戳。"""
    for key, value in list(cache.items()):
        if value[0] <= cutoff:
            cache.pop(key, None)
    if len(cache) > limit:
        for key in sorted(cache, key=lambda key: cache[key][0])[:len(cache) - limit]:
            cache.pop(key, None)


def _retry_after(value: str | None, default: float = 3.0) -> float:
    """解析 Retry-After：秒数或 HTTP-date。

    1.7.3 直接 `float(header)`，服务端回 `Retry-After: Wed, 21 Oct 2015 07:28:00 GMT`
    这种 HTTP-date 时会抛 ValueError，整个请求被判失败。
    """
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


@register(
    "astrbot_plugin_memewiki",
    "in1t",
    "遇到不懂的网络梗时查本地梗字典与 cnmeme.wiki",
    "2.1.1",
)
class MemeWiki(Star):
    def __init__(self, context: Context, config: dict | None = None):
        super().__init__(context)
        self._raw_config = config
        self.config = config if isinstance(config, dict) else dict(config or {})
        # 用户数据与运行时缓存统一放 data/plugin_data/<插件名>/（AstrBot 规范位置），
        # 不写在插件目录里，避免升级/重装丢数据。
        self._data_dir = self._resolve_data_dir()
        self._index_path = self._data_dir / "index.json"
        self._detail_dir = self._data_dir / "details"
        self._db_path = self._data_dir / "memes.db"
        self._bundled_db_path = BUNDLED_DB_PATH
        self._terms_path = self._data_dir / "user_terms.json"
        # 别名表：{"群里的叫法": "词库里的正式标题"}，见 README「别名」一节。
        # 和黑话表分开——黑话是「这个词什么意思」，别名是「这个词其实是哪个词条」。
        self._aliases_path = self._data_dir / "aliases.json"
        self._state_path = self._data_dir / "settings.json"
        # 联网结果留档：单独一个库，不跟 memes.db 混——那个每次同步会被整体重建。
        self._archive_path = self._data_dir / "search_archive.db"
        # 2.0 群维度统计（榜单/指标/同步日志）：只增不改，删了只丢这些数据。
        self._community_path = self._data_dir / "community.db"
        self._db_schemas: dict[Path, tuple[tuple, int]] = {}
        self._db_schema_lock = threading.Lock()
        self._recycle_snapshot_lock = threading.Lock()
        self._recycle_index_lock = threading.RLock()
        # 4.x 投稿回流：凭证与本地投稿记录。凭证 600 权限，token 不进日志/DOM/模型。
        self._credentials_path = self._data_dir / "credentials.json"
        self._credentials_lock = threading.RLock()
        self._submissions_path = self._data_dir / "submissions.db"
        # /梗别名 上传 的两段确认（120 秒内有效），key = scope|uid。
        self._contrib_confirm: dict[str, tuple[float, dict]] = {}
        self._pending_confirm: dict[str, tuple[float, str]] = {}
        # P2 一体化检索：站上别名/关键词倒排（别名 → 标题），以及 /梗 序号待选。
        self._alias_index: dict[str, str] = {}
        self._kw_index: dict[str, str] = {}
        self._pending_pick: dict[tuple[str, str], tuple[float, list[dict]]] = {}
        # /梗反馈 的两段确认（5 分钟内有效），key = scope|uid。
        self._feedback_pending: dict[str, tuple[float, dict]] = {}
        self._cand_online: dict[str, tuple[float, list[dict]]] = {}
        # P3 猜梗：局状态只在内存，重启即丢；分数落 community.db。
        self._guess: dict[str, dict] = {}
        self._guess_recent: dict[str, deque] = {}
        self._guess_last_end: dict[str, float] = {}
        self._guess_rounds: dict[str, deque] = {}
        self._guess_judging: set[str] = set()
        # 判分时对局会从 _guess 移出，任务仍要留给热重载收割。
        self._guess_tasks: set[asyncio.Task] = set()
        self._guess_stopping = False
        self._cleanup_task: asyncio.Task | None = None
        self._report_cache: dict[tuple[str, int], tuple[float, Path]] = {}
        self._report_cache_lock = threading.Lock()
        # 2.0 榜单/指标/群活跃度：先写内存，5 秒批量落 community.db。
        # 群消息旁路绝不能碰数据库，否则一条消息卡住整个事件循环。
        self._rank_mem_lock = threading.Lock()
        self._rank_write_lock = threading.RLock()
        self._rank_buffer: dict[tuple[str, str, str], int] = {}
        self._group_seen_buffer: dict[str, dict] = {}
        self._metrics: dict[tuple[str, str], int] = {}
        self._trie: _TermTrie | None = None
        self._trie_ready = False
        self._scope_tries: dict[str, _TermTrie] = {}
        self._trie_building: set[str] = set()
        self._stats_task: asyncio.Task | None = None
        self._stats_flushing = False
        # 榜单缓冲满额时由 _buffer_ranking 起的后台刷盘任务：保留强引用，terminate 时收割。
        self._bg_tasks: set[asyncio.Task] = set()
        self._summary_tasks: dict[tuple[str, str], asyncio.Task] = {}
        self._state: dict = {}
        self._state_write_lock = threading.Lock()
        # P3：_state 的短临界区锁（只保护读写/序列化，不跨 I/O）；写盘另由 _state_write_lock 串行。
        self._state_lock = threading.Lock()
        self._state_seq = 0
        self._state_seq_written = 0
        self._load_state()
        self._migrate_legacy_data()
        self._session: aiohttp.ClientSession | None = None
        self._cache: dict[str, tuple[float, str]] = {}
        # 判定/命中/未命中缓存必须是实例属性：1.7.3 放在类上，所有实例共享且永不清理。
        # 注意要在 _load_local_index() 之前建好——选库会读 _db_pick_cache。
        self._miss_cache: dict[str, float] = {}
        self._gate_cache: dict[str, tuple[float, bool, str]] = {}
        self._hit_cache: dict[str, tuple[float, str]] = {}
        # 选库结果缓存：1.7.3 每条消息都重跑两次 COUNT(*)（M3）。
        self._db_pick_cache: tuple[tuple, str | None] | None = None
        # 梗卡输出目录：1.7.3 写在系统临时目录，多实例/清理策略都会打架。
        self._cards_dir = self._data_dir / "cards"
        self._slang = self._load_slang()
        self._titles: dict[str, str] = {}
        self._titles_cache: list[str] | None = None
        self._titles_lower_cache: set[str] | None = None
        # 2.0：全局表 + 每群覆盖表（v2 格式）；查询时本群优先、同名覆盖全局。
        self._aliases_groups: dict[str, dict[str, dict]] = {}
        self._aliases: dict[str, dict] = {}
        # 「前缀 → 标题列表」索引，懒构建（6684 条实测 ~45ms），换库时置空重建。
        self._prefix_cache: dict[str, list[str]] | None = None
        # extras 表探测结果：None=未探测，False=老库没有出处表（相关功能降级）。
        self._extras_ok: bool | None = None
        self._load_local_index()
        self._user_terms_groups: dict[str, dict[str, dict]] = {}
        self._user_terms: dict[str, dict] = self._load_user_terms()
        self._terms_lock = asyncio.Lock()
        self._aliases_lock = asyncio.Lock()
        self._register_web_apis()
        self._sync_task: asyncio.Task | None = None
        self._sync_proc: asyncio.subprocess.Process | None = None
        self._last_sync_day: str = ""
        self._sync_lock = asyncio.Lock()
        self._sync_manual_task: asyncio.Task | None = None
        # 一键整理是面板触发的长任务：同时只允许一轮，任务句柄供热重载收割，
        # job 字典保存启动那一刻的固定队列与实时进度（面板轮询它，取消也落在它上面）。
        self._archive_batch_job: dict | None = None
        self._archive_batch_task: asyncio.Task | None = None
        self._archive_batch_lock = asyncio.Lock()
        # 同步子进程有两型句柄：asyncio Process（异步子进程）和 subprocess.Popen
        # （Windows SelectorEventLoop 下的线程退路）。两型都登记在这里，
        # terminate()/超时/取消才能按进程树收割，而不是只看 _sync_proc。
        self._sync_procs: list = []
        # 取消代际：每次要求收树就 +1。线程退路里「外层协程已被取消、但线程
        # 还没走到 Popen」的竞态靠比对代际发现，子进程一出生就自己收树。
        self._sync_gen: int = 0
        self._sync_state: dict[str, Any] = {
            "running": False,
            "started_at": 0.0,
            "trigger": "",
            "log": deque(maxlen=60),
            "rc": None,
            "finished_at": 0.0,
            "error": "",
        }

    # ---------------- WebUI 扩展页面接口 ----------------

    def _register_web_apis(self) -> None:
        return webui_svc._register_web_apis(self, logger=logger)

    @staticmethod
    def _term_row(name: str, entry: dict) -> dict:
        return webui_svc._term_row(name, entry)

    def _scope_overview(self) -> dict[str, dict]:
        """合并群元数据/词条/别名/屏蔽，给面板选择器用；不碰消息原文。"""
        return webui_svc._scope_overview(self, logger=logger)

    async def _api_scopes(self):
        """给面板的 scope 选择器：全局 + 所有出现过消息/词条/别名/屏蔽的群。"""
        return await webui_svc._api_scopes(self, asyncio=asyncio, jsonify=jsonify)

    async def _api_terms_list(self):
        return await webui_svc._api_terms_list(
            self, request=request, jsonify=jsonify, valid_scope=_valid_scope
        )

    async def _api_terms_save(self):
        return await webui_svc._api_terms_save(
            self, asyncio=asyncio, time=time, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body, valid_scope=_valid_scope
        )

    async def _api_terms_delete(self):
        return await webui_svc._api_terms_delete(
            self, asyncio=asyncio, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body, valid_scope=_valid_scope
        )

    # ---------------- WebUI：别名接口 ----------------

    async def _api_aliases_list(self):
        return await webui_svc._api_aliases_list(
            self, request=request, jsonify=jsonify, valid_scope=_valid_scope
        )

    async def _api_aliases_save(self):
        return await webui_svc._api_aliases_save(
            self, asyncio=asyncio, time=time, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body, valid_scope=_valid_scope
        )

    async def _persist_aliases(self) -> None:
        """调用方持有 _aliases_lock，直到线程写完才允许下一次变更或重载。"""
        return await contrib_svc._persist_aliases(self, aliases_io=_aliases_io)

    async def _delete_saved_alias(self, scope: str, alias: str) -> tuple[str, int] | None:
        return await contrib_svc._delete_saved_alias(self, scope, alias)

    async def _api_aliases_delete(self):
        return await webui_svc._api_aliases_delete(
            self, logger=logger, request=request, jsonify=jsonify, json_body=_json_body,
            valid_scope=_valid_scope
        )

    async def _api_titles_search(self):
        """给前端挑「指向的标题」用：按包含关系捞库里的标题，最多 12 条。"""
        return await webui_svc._api_titles_search(
            self, asyncio=asyncio, request=request, jsonify=jsonify
        )

    # ---------------- WebUI：一键更新 ----------------

    async def _api_sync(self):
        return await webui_svc._api_sync(
            self, asyncio=asyncio, request=request, jsonify=jsonify, json_body=_json_body
        )

    async def _api_sync_status(self):
        return await webui_svc._api_sync_status(
            self, asyncio=asyncio, logger=logger, jsonify=jsonify
        )

    # ---------------- WebUI：仪表盘 / 榜单 / 年报 / 设置 ----------------

    def _metrics_snapshot(self, day: str) -> dict[str, int]:
        return community_svc._metrics_snapshot(self, day, logger=logger)

    def _metrics_trend(self, days: int) -> list[dict]:
        return community_svc._metrics_trend(self, days, time=time, logger=logger, day_str=_day_str)

    @staticmethod
    def _sync_ts(value: Any) -> float:
        """兼容时间戳和旧版「YYYY-mm-dd HH:MM:SS」字符串。"""
        return sync_svc._sync_ts(value)

    @classmethod
    def _sync_today_count(cls, last_sync_at: Any, last_sync_count: int) -> int:
        """只有今天成功同步过，才把上次的词条数算进「今日同步」。"""
        return sync_svc._sync_today_count(last_sync_at, last_sync_count, day_str=_day_str)

    async def _api_stats(self):
        return await webui_svc._api_stats(
            self, asyncio=asyncio, logger=logger, request=request, jsonify=jsonify,
            day_str=_day_str, valid_scope=_valid_scope
        )

    async def _api_ranking(self):
        return await webui_svc._api_ranking(
            self, asyncio=asyncio, request=request, jsonify=jsonify, valid_scope=_valid_scope
        )

    async def _api_group_name(self):
        return await webui_svc._api_group_name(
            self, asyncio=asyncio, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body, valid_scope=_valid_scope
        )

    async def _api_report(self):
        return await webui_svc._api_report(
            self, asyncio=asyncio, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body, valid_scope=_valid_scope
        )

    async def _api_style(self):
        return await webui_svc._api_style(
            self, asyncio=asyncio, request=request, jsonify=jsonify, json_body=_json_body,
            valid_scope=_valid_scope
        )

    async def _api_group_settings(self):
        return await webui_svc._api_group_settings(
            self, asyncio=asyncio, request=request, jsonify=jsonify, json_body=_json_body,
            valid_scope=_valid_scope
        )

    # ---------------- WebUI：检索档案（列表/编辑/删除） ----------------

    def _archive_page(self, q: str, page: int, size: int, order: str = 'desc') -> dict:
        return archive_svc._archive_page(self, q, page, size, order)

    def _archive_resolve(self, selector: str, by_name: bool = False, conn = None) -> dict:
        return archive_svc._archive_resolve(self, selector, by_name, conn)

    async def _api_archive(self):
        return await webui_svc._api_archive(self, asyncio=asyncio, request=request, jsonify=jsonify)

    async def _api_archive_detail(self):
        return await webui_svc._api_archive_detail(
            self, asyncio=asyncio, request=request, jsonify=jsonify
        )

    async def _api_archive_save(self):
        return await webui_svc._api_archive_save(
            self, asyncio=asyncio, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body
        )

    async def _api_archive_delete(self):
        return await webui_svc._api_archive_delete(
            self, asyncio=asyncio, request=request, jsonify=jsonify, json_body=_json_body
        )





    async def _api_archive_summarize(self):
        return await webui_svc._api_archive_summarize(
            self, request=request, jsonify=jsonify, json_body=_json_body
        )

    async def _api_archive_summarize_batch(self):
        """一键整理：不填方向就走内置核对要求；勾选只整理所选，不勾选整理全部待整理档案。

        点击只做「取队列快照 + 起后台任务」就返回；整轮由固定队列自己往下走，中途可轮询
        archive/batch/state 看进度，也可用 archive/batch/cancel 停。显式选择最多 1000 条。
        """
        return await webui_svc._api_archive_summarize_batch(
            self, asyncio=asyncio, time=time, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body, archive_refresh_direction=ARCHIVE_REFRESH_DIRECTION
        )

    def _archive_batch_state(self) -> dict:
        """面板轮询用：报固定队列的真实进度，收工后把最后一轮的结论留在原地。"""
        return archive_svc._archive_batch_state(self)

    async def _api_archive_batch_state(self):
        return await webui_svc._api_archive_batch_state(self, jsonify=jsonify)

    async def _api_archive_batch_cancel(self):
        """停掉本实例正在跑的一键整理：队列就地作废，正在跑的那条不落库。"""
        return await webui_svc._api_archive_batch_cancel(
            self, asyncio=asyncio, time=time, logger=logger, jsonify=jsonify
        )

    async def _archive_batch_run(self, job: dict) -> None:
        """按启动那一刻的固定队列逐条走「预览 + CAS 落库」。

        队列不按 updated_at 重排：整理成功会刷新 updated_at，若每轮重读就会把刚做完的
        条目重新排到队尾、重复计费，面板上的「还剩多少」也永远不降。这里一次拿快照，
        做完即止。单条失败保留旧档案；取消后迟到的那次落库由 commit 的闸门挡掉。
        """
        return await archive_svc._archive_batch_run(
            self, job, asyncio=asyncio, time=time, logger=logger,
            archive_batch_budget=ARCHIVE_BATCH_BUDGET, archive_batch_chunk=ARCHIVE_BATCH_CHUNK,
            archive_batch_min_room=ARCHIVE_BATCH_MIN_ROOM
        )

    @staticmethod
    def _archive_batch_message(job: dict) -> str:
        """一句话说清「这轮做了什么 / 还剩多少 / 有没有上传」。"""
        return archive_svc._archive_batch_message(job)

    def _archive_pending_count(self) -> int:
        """还有多少条有正文的档案，供面板回报总数。"""
        return archive_svc._archive_pending_count(self, logger=logger)

    def _archive_pending_terms(self, limit: int = 0) -> list[str]:
        """按 updated_at 升序取待整理词条，作为一次点击的固定队列快照。

        limit<=0 表示不限条数；快照取完就不再按 updated_at 重排。
        """
        return archive_svc._archive_pending_terms(self, limit, logger=logger)

    def _archive_batch_targets(self, selectors: list[str]) -> tuple[list[str], list[dict]]:
        """勾选项按词名匹配并保留选择顺序；无需为每项计算展示编号。"""
        return archive_svc._archive_batch_targets(self, selectors)



    # ---------------- WebUI：投稿 / 出处覆盖 / 查不到的词 / 待传别名 ----------------

    def _contrib_counts(self) -> dict[str, int]:
        return contrib_svc._contrib_counts(self, logger=logger)

    async def _api_contrib_status(self):
        return await webui_svc._api_contrib_status(
            self, asyncio=asyncio, request=request, jsonify=jsonify, valid_scope=_valid_scope
        )

    async def _api_contrib_submissions(self):
        return await webui_svc._api_contrib_submissions(
            self, asyncio=asyncio, request=request, jsonify=jsonify
        )

    async def _api_contrib_request(self):
        return await webui_svc._api_contrib_request(
            self, asyncio=asyncio, time=time, request=request, jsonify=jsonify,
            integration_request_path=INTEGRATION_REQUEST_PATH
        )

    async def _api_contrib_rotate(self):
        return await webui_svc._api_contrib_rotate(self, asyncio=asyncio, jsonify=jsonify)

    async def _api_contrib_connect(self):
        return await webui_svc._api_contrib_connect(
            self, asyncio=asyncio, time=time, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body
        )

    async def _api_contrib_video(self):
        return await webui_svc._api_contrib_video(
            self, request=request, jsonify=jsonify, json_body=_json_body,
            valid_scope=_valid_scope
        )

    async def _api_contrib_create(self):
        return await webui_svc._api_contrib_create(
            self, request=request, jsonify=jsonify, json_body=_json_body,
            valid_scope=_valid_scope
        )

    async def _api_guess_top(self):
        return await webui_svc._api_guess_top(
            self, asyncio=asyncio, request=request, jsonify=jsonify, valid_scope=_valid_scope
        )

    async def _api_alias_delete(self):
        return await webui_svc._api_alias_delete(
            self, logger=logger, request=request, jsonify=jsonify, json_body=_json_body,
            valid_scope=_valid_scope
        )

    async def _api_source_coverage(self):
        return await webui_svc._api_source_coverage(self, asyncio=asyncio, jsonify=jsonify)

    def _source_coverage(self) -> tuple[dict, int]:
        return webui_svc._source_coverage(self, logger=logger)

    async def _api_miss(self):
        return await webui_svc._api_miss(
            self, asyncio=asyncio, logger=logger, request=request, jsonify=jsonify
        )

    def _archive_miss_items(self, days: int, min_hits: int, limit: int) -> list[dict]:
        return archive_svc._archive_miss_items(self, days, min_hits, limit, time=time)

    async def _api_miss_ignore(self):
        return await webui_svc._api_miss_ignore(
            self, asyncio=asyncio, time=time, logger=logger, request=request, jsonify=jsonify,
            json_body=_json_body
        )

    def _archive_miss_ignore(self, key: str, until: float) -> bool:
        return archive_svc._archive_miss_ignore(self, key, until)

    async def _api_alias_pending(self):
        return await webui_svc._api_alias_pending(self, asyncio=asyncio, jsonify=jsonify)

    def _alias_pending_items(self) -> list[dict]:
        return contrib_svc._alias_pending_items(self)

    async def _api_alias_upload(self):
        return await webui_svc._api_alias_upload(
            self, asyncio=asyncio, request=request, jsonify=jsonify, json_body=_json_body,
            valid_scope=_valid_scope
        )

    async def _api_alias_reconcile(self):
        return await webui_svc._api_alias_reconcile(self, asyncio=asyncio, jsonify=jsonify)

    def _summary_hint_usable(self, hint: str) -> bool:
        return archive_svc._summary_hint_usable(self, hint)

    # ---------------- 每天自动同步 / 手动更新 ----------------

    def _sync_budget(self) -> float:
        """协作抓取预算，夹在有限上下界内；配错/负数一律回落到默认值。"""
        return sync_svc._sync_budget(
            self, sync_budget_default=SYNC_BUDGET_DEFAULT, sync_budget_max=SYNC_BUDGET_MAX,
            sync_budget_min=SYNC_BUDGET_MIN
        )

    def _sync_cmd(self, full: bool = False) -> list[str]:
        return sync_svc._sync_cmd(self, full, sync_script=SYNC_SCRIPT)

    def _sync_log_add(
        self,
        started: float,
        finished: float,
        trigger: str,
        rc: int,
        summary: str,
    ) -> None:
        return sync_svc._sync_log_add(self, started, finished, trigger, rc, summary, logger=logger)

    @staticmethod
    def _sync_summary_from(raw: str) -> dict:
        """从脚本输出里取最后一条结构化摘要（本轮增量/尚余详情/是否完整）。

        脚本把摘要写成单独一行带前缀的 JSON；解析失败就当没有，
        面板会退回「只显示日志」，绝不让摘要问题影响同步本身。
        """
        return sync_svc._sync_summary_from(raw, sync_summary_prefix=SYNC_SUMMARY_PREFIX)

    @staticmethod
    def _sync_progress_text(summary: dict) -> str:
        """把脚本摘要翻成一句能直接看懂的进度：本轮增量、尚余详情、完成边界。"""
        return sync_svc._sync_progress_text(summary)

    async def _run_sync(self, trigger: str = 'manual', full: bool = False) -> dict:
        """串行执行一次 sync_memes.py；手动与自动共用这把锁。"""
        return await sync_svc._run_sync(
            self, trigger, full, asyncio=asyncio, time=time, logger=logger,
            sync_script=SYNC_SCRIPT, sync_summary_prefix=SYNC_SUMMARY_PREFIX
        )

    async def initialize(self):
        try:
            await self._migrate_flat_config()
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 迁移旧配置失败，按默认处理: {exc}")
        # 榜单队列每 5 秒刷一次；启动时按配置清旧日表。
        if self._stats_task is None or self._stats_task.done():
            self._stats_task = asyncio.create_task(self._stats_loop())
        if self._cleanup_task is None or self._cleanup_task.done():
            self._cleanup_task = asyncio.create_task(asyncio.to_thread(self._cleanup_all))
        # 与 _maybe_sync() 及 schema 默认值保持一致：默认关闭
        if not self._cfg("auto_sync_enable", False):
            logger.info("[memewiki] 自动同步已关闭（auto_sync_enable=false）")
            return
        if self._sync_task is not None and not self._sync_task.done():
            # 1.7.3 没有这个保护：插件被重复 initialize 时会并行跑两个同步循环。
            logger.info("[memewiki] 自动同步任务已在运行，跳过重复启动")
            return
        hour = int(self._cfg("auto_sync_hour", 4)) % 24
        logger.info(f"[memewiki] 自动同步已启用：每天 {hour:02d}:00")
        self._sync_task = asyncio.create_task(self._auto_sync_loop())

    async def _auto_sync_loop(self):
        return await sync_svc._auto_sync_loop(self, asyncio=asyncio, logger=logger)

    def _synced_today(self, hour: int, today: str) -> bool:
        """词库文件的修改时间能证明今天已经同步过（重启后 _last_sync_day 会丢）。"""
        return sync_svc._synced_today(self, hour, today, time=time)

    async def _maybe_sync(self):
        return await sync_svc._maybe_sync(self, time=time, logger=logger, sync_script=SYNC_SCRIPT)

    @staticmethod
    def _kill_sync_tree(proc) -> None:
        """按进程树收割同步子进程：asyncio 的 Process 和 subprocess.Popen 都吃。

        同步脚本自己会再起 pack_data.py，只杀外层会让内部进程继续跑并把库换掉，
        所以 Windows 走 taskkill /T、POSIX 走 killpg（子进程用 start_new_session
        单独成组）。即使外层句柄已退出，POSIX 的进程组仍可能有存活的子孙。

        Windows 的 taskkill /T 是「先枚举再逐个杀」：枚举之后、外进程真正死掉之前
        才出生的孩子不在枚举结果里，父母一死它就脱树继续跑（它的 PPID 仍记着父母，
        只是 taskkill 不再回看）。2026-11-16 实测：spawn 后立刻收树 6/10 逃逸，等
        孙进程落盘再收 0/5。所以这里不是一杀了事：
        1) 杀之前先用 Toolhelp 快照把此刻整棵子树的 pid 记进 known；
        2) taskkill /T 之后反复补扫「父母在 known 里」的活口，杀掉并记进 known，
           顺带对还能看见的 known 成员再补一刀（taskkill 偶发摸不到的）；
        3) 直到连续 3 轮既扫不出新活口、known 里也没有还活着的成员才停（有 5 秒上限，
           不会无界等）。活着的成员必须杀掉：它随时还能再生孩子。
        句柄自己已经退出也照样补扫：句柄退出不等于子树死干净，迟到取消的残留就在这。
        剩余窗口：taskkill /F 之后内核仍允许它创建进程的极小瞬间（其后补扫的 150ms
        空扫窗口内出生仍会被捞到）；不按进程名杀、不碰别的会话。
        """
        import os as _os
        import signal as _signal
        import time as _time

        if proc is None:
            return
        try:
            pid = int(getattr(proc, "pid", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            return
        if pid <= 0:
            return

        if _os.name != "nt":
            try:
                try:
                    pgid = _os.getpgid(pid)
                except ProcessLookupError:
                    pgid = pid  # start_new_session=True：组长已回收，但原组可能仍存在。
                if pgid > 1 and pgid != _os.getpgrp():
                    _os.killpg(pgid, _signal.SIGKILL)
                    return
            except Exception:  # noqa: BLE001
                pass
            try:
                proc.kill()
            except Exception:  # noqa: BLE001
                pass
            return
        me = _os.getpid()

        def _table() -> dict:
            """当前 Windows 进程表（pid -> ppid）；拿不到就返回空表。"""
            import ctypes

            class _Entry(ctypes.Structure):
                _fields_ = [
                    ("dwSize", ctypes.c_uint32),
                    ("cntUsage", ctypes.c_uint32),
                    ("th32ProcessID", ctypes.c_uint32),
                    ("th32DefaultHeapID", ctypes.c_void_p),
                    ("th32ModuleID", ctypes.c_uint32),
                    ("cntThreads", ctypes.c_uint32),
                    ("th32ParentProcessID", ctypes.c_uint32),
                    ("pcPriClassBase", ctypes.c_long),
                    ("dwFlags", ctypes.c_uint32),
                    ("szExeFile", ctypes.c_wchar * 260),
                ]

            try:
                kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
                kernel32.CreateToolhelp32Snapshot.restype = ctypes.c_void_p
                snap = kernel32.CreateToolhelp32Snapshot(0x00000002, 0)
                if not snap or snap == ctypes.c_void_p(-1).value:
                    return {}
                found = {}
                try:
                    entry = _Entry()
                    entry.dwSize = ctypes.sizeof(_Entry)
                    ok = kernel32.Process32FirstW(ctypes.c_void_p(snap), ctypes.byref(entry))
                    while ok:
                        found[int(entry.th32ProcessID)] = int(entry.th32ParentProcessID)
                        ok = kernel32.Process32NextW(ctypes.c_void_p(snap), ctypes.byref(entry))
                finally:
                    kernel32.CloseHandle(ctypes.c_void_p(snap))
                return found
            except Exception:  # noqa: BLE001
                return {}

        def _taskkill(target: int) -> None:
            if not target or target == me:
                return
            try:
                subprocess.run(
                    ["taskkill", "/F", "/T", "/PID", str(target)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=10,
                )
            except Exception:  # noqa: BLE001
                pass

        known = {pid}
        table = _table()
        if table:
            grew = True
            while grew:
                grew = False
                for child, parent in table.items():
                    if parent in known and child not in known:
                        known.add(child)
                        grew = True
        _taskkill(pid)
        try:
            proc.kill()
        except Exception:  # noqa: BLE001
            pass
        # 补扫：父母已经被杀的孩子 PPID 仍记着父母，凭 known 就能认回来。
        deadline = _time.monotonic() + 5.0
        quiet = 0
        while quiet < 3 and _time.monotonic() <= deadline:
            table = _table()
            if not table:
                break
            fresh = [c for c, p in table.items() if p in known and c not in known and c != me]
            for child in fresh:
                known.add(child)
            alive = [p for p in known if p in table and p != me]
            for target in fresh + [p for p in alive if p not in fresh]:
                _taskkill(target)
            quiet = 0 if (fresh or alive) else quiet + 1
            _time.sleep(0.05)

    def _track_sync_handle(self, handle, gen: int = 0) -> bool:
        """登记同步子进程句柄；返回 False 表示登记时收树已经发出过。

        线程退路里 Popen 是「外层协程已被取消之后」才出生的：to_thread 收不到取消，
        靠代际（_sync_gen）比对发现，调用方拿到 False 后要立刻收掉这棵刚出生的树。
        """
        procs = getattr(self, "_sync_procs", None)
        if procs is None:
            procs = []
            self._sync_procs = procs
        procs.append(handle)
        stale = int(gen or 0) != int(getattr(self, "_sync_gen", 0) or 0)
        if not stale:
            self._sync_proc = handle
        return not stale

    def _untrack_sync_handle(self, handle) -> None:
        """句柄退出后摘牌；只清自己的，不误伤另一次同步的新句柄。"""
        procs = getattr(self, "_sync_procs", None)
        if procs:
            try:
                procs.remove(handle)
            except ValueError:
                pass
        if getattr(self, "_sync_proc", None) is handle:
            self._sync_proc = None

    async def _run_sync_process(self, cmd: list[str], env: dict) -> tuple[int, str]:
        """跑同步脚本，返回 (返回码, 合并后的输出文本)。

        优先用异步子进程。但 Windows 上 curl_cffi / hypercorn 之类会在被 import 时把
        事件循环策略切成 SelectorEventLoop，而 Selector 循环实现不了异步子进程
        （create_subprocess_exec 直接抛 NotImplementedError）；1.7.3 遇到这种情况整次
        同步都会失败，所以这里退回「线程 + Popen」。

        两种句柄都登记到 _sync_procs（连同 _sync_proc），超时/取消/热重载时按进程树
        一起收割：sync_memes.py 自己会再起 pack_data.py 子进程，只杀外层会让内部进程
        继续跑并替换词库。线程退路拿不到取消，靠 _sync_gen 代际让「取消之后才出生」的
        子进程自己收树。这里用局部 import 拿 os（本方法会被测试单独 exec，不能依赖
        模块级新名字）；超时值写成字面量同理。
        """
        import os as _os

        gen = int(getattr(self, "_sync_gen", 0) or 0)
        kwargs = {}
        if _os.name != "nt":
            # 单独进程组，超时才能 killpg 连 pack_data 子进程一起收掉。
            kwargs["start_new_session"] = True
        # fork 之后、返回并登记句柄之前也可能收到取消。保住创建任务才能按组收割。
        spawn = asyncio.create_task(asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            env=env,
            **kwargs,
        ))
        try:
            proc = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            self._sync_gen = int(getattr(self, "_sync_gen", 0) or 0) + 1

            async def reap_when_spawned():
                try:
                    late_proc = await spawn
                    await asyncio.to_thread(self._kill_sync_tree, late_proc)
                    await asyncio.wait_for(late_proc.wait(), timeout=15)
                except Exception:  # noqa: BLE001
                    pass

            # 热重载的等待上限可能再取消一次；迟到的收割仍应继续。
            await asyncio.shield(reap_when_spawned())
            raise
        except (NotImplementedError, RuntimeError) as exc:
            logger.info(f"[memewiki] 当前事件循环不支持异步子进程（{exc.__class__.__name__}），改用线程执行")
            try:
                return await asyncio.to_thread(self._run_sync_process_blocking, cmd, env, gen)
            except asyncio.CancelledError:
                # 线程收不到取消：先作废代际（让线程里刚出生/将要出生的 Popen 自杀），
                # 再把线程已经登记进来的句柄收掉。
                self._sync_gen = int(getattr(self, "_sync_gen", 0) or 0) + 1
                for handle in list(getattr(self, "_sync_procs", None) or []):
                    try:
                        await asyncio.to_thread(self._kill_sync_tree, handle)
                    except Exception:  # noqa: BLE001
                        pass
                raise

        if not self._track_sync_handle(proc, gen):
            # 取消/终止已经发出过，这个迟到的子进程也要收树。
            await asyncio.to_thread(self._kill_sync_tree, proc)
            self._untrack_sync_handle(proc)
            raise asyncio.CancelledError()
        try:
            # 3600 秒只是最后兜底：脚本内部有协作截止（--budget + pack 预留），
            # 正常会在到点后自己停下、保留旧库并打印本轮增量。这里接住的是
            # 「脚本自己也没停下来」的情况。
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=SYNC_HARD_TIMEOUT)
        except asyncio.TimeoutError:
            await asyncio.to_thread(self._kill_sync_tree, proc)
            try:
                await asyncio.wait_for(proc.wait(), timeout=15)
            except Exception:  # noqa: BLE001
                pass
            raise TimeoutError(SYNC_TIMEOUT_MSG)
        except asyncio.CancelledError:
            # 热重载 / 面板取消：取消等待任务前先把整棵树收掉，否则 pack 子进程
            # 会在旧实例被回收后继续跑完并把库换掉。同时作废代际，招呼线程退路。
            self._sync_gen = int(getattr(self, "_sync_gen", 0) or 0) + 1
            await asyncio.to_thread(self._kill_sync_tree, proc)
            try:
                await asyncio.wait_for(proc.wait(), timeout=15)
            except Exception:  # noqa: BLE001
                pass
            raise
        finally:
            self._untrack_sync_handle(proc)
        return int(proc.returncode or 0), (out or b"").decode("utf-8", "ignore")

    def _run_sync_process_blocking(self, cmd: list[str], env: dict, gen: int = 0) -> tuple[int, str]:
        """异步子进程不可用时的退路：线程里跑同步 Popen，输出按 UTF-8 解。

        Popen 句柄登记到 _sync_procs，terminate()/热重载才能真正按进程树收割
        （早前这里只是个局部变量，线程退路下 terminate 什么也看不到，pack 子进程
        会在旧实例被回收后继续跑完换库）。超时参数与 SYNC_HARD_TIMEOUT（3600 秒）
        保持一致，写成字面量是因为本方法会被测试单独 exec，不能引用模块级新名字。
        """
        import os as _os

        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
            start_new_session=(_os.name != "nt"),
        )
        if not self._track_sync_handle(proc, gen):
            # 外层协程在 Popen 出生前就被取消了（to_thread 收不到取消）：立刻自收树。
            self._kill_sync_tree(proc)
            try:
                # communicate 而不是 wait：顺手把管道读空并关闭，别留 unclosed file。
                proc.communicate(timeout=10)
            except Exception:  # noqa: BLE001
                pass
            self._untrack_sync_handle(proc)
            return -1, ""
        try:
            out, _ = proc.communicate(timeout=SYNC_HARD_TIMEOUT)
        except subprocess.TimeoutExpired as exc:
            # 同样要连 pack 子进程一起收：只 kill 外层会让内部进程继续替换词库。
            self._kill_sync_tree(proc)
            try:
                proc.communicate(timeout=10)
            except Exception:  # noqa: BLE001
                pass
            raise TimeoutError(SYNC_TIMEOUT_MSG) from exc
        finally:
            self._untrack_sync_handle(proc)
        return int(proc.returncode or 0), (out or "")

    # ---------------- 基础设施 ----------------

    def _load_slang(self) -> dict[str, str]:
        """可选的群内词表：放在插件数据目录里（不放插件包），没有就是空字典。"""
        return contrib_svc._load_slang(self, logger=logger)

    # ---------------- 自定义黑话字典（与 wiki 字典分开） ----------------

    def _resolve_data_dir(self) -> Path:
        """用户数据目录：data/plugin_data/astrbot_plugin_memewiki/（AstrBot 规范位置）。"""
        try:
            from astrbot.core.star.star_tools import StarTools

            return Path(StarTools.get_data_dir("astrbot_plugin_memewiki"))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 取 plugin_data 目录失败（{exc}），回退到插件目录 data/")
            return DEFAULT_DATA_DIR

    def _migrate_legacy_data(self) -> None:
        """把旧版本写在插件目录里的数据搬到 plugin_data，避免用户升级后丢黑话。"""
        try:
            self._data_dir.mkdir(parents=True, exist_ok=True)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 创建数据目录失败: {exc}")
            return

        # 1) 黑话
        legacy_terms = PLUGIN_DIR / "user_terms.json"
        if legacy_terms.exists() and not self._terms_path.exists():
            try:
                _write_text(self._terms_path, legacy_terms.read_text(encoding="utf-8-sig"))
                # rename 在目标已存在时（重复迁移、Windows）会抛异常；replace 覆盖。
                legacy_terms.replace(legacy_terms.with_name("user_terms.json.migrated"))
                logger.info(f"[memewiki] 已把黑话迁移到 {self._terms_path}")
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[memewiki] 迁移黑话失败: {exc}")

        # 2) 旧的抓取缓存（index.json / details/）同样搬过去
        for name in ("index.json", "details"):
            legacy = PLUGIN_DIR / "data" / name
            target = self._data_dir / name
            if legacy.exists() and not target.exists():
                try:
                    if legacy.is_dir():
                        import shutil

                        shutil.copytree(legacy, target)
                    else:
                        target.write_bytes(legacy.read_bytes())
                    logger.info(f"[memewiki] 已迁移旧缓存 {name} → {target}")
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[memewiki] 迁移 {name} 失败: {exc}")

    # ---------------- 2.0：scope 与 v2 存储 ----------------

    @staticmethod
    def _scope_of(event) -> str:
        """群消息取 unified_msg_origin 做 scope；私聊/识别失败返回 ""（全局）。

        AstrBot 的群消息 origin 形如 ``aiocqhttp:GroupMessage:123456``。
        先看 get_group_id()，再看 origin 里的 GroupMessage，避免某些适配器
        只提供其中一个。scope 只用于本插件的数据隔离，不写进任何对外文案。
        """
        try:
            gid = event.get_group_id()
        except Exception:  # noqa: BLE001
            gid = None
        umo = str(getattr(event, "unified_msg_origin", "") or "")
        if gid:
            if ":GroupMessage:" in umo:
                return _valid_scope(umo)
            return _valid_scope(f"group:{gid}")
        if ":GroupMessage:" in umo:
            return _valid_scope(umo)
        return ""

    @staticmethod
    def _scope_label(scope: str) -> str:
        if not scope:
            return "全局"
        tail = scope.rsplit(":", 1)[-1] if ":" in scope else scope
        return f"群 {tail}" if tail else "本群"

    def _group_label(self, scope: str) -> str:
        # 管理员自定义群名优先，其次群消息里抓到的群名，最后才是群号。
        if not scope:
            return "全局"
        conn = None
        try:
            conn = self._community()
            row = conn.execute(
                "SELECT label FROM group_labels WHERE scope = ?", (scope,)
            ).fetchone()
            label = str(row["label"]).strip() if row and row["label"] else ""
            if label:
                return label[:32]
            row = conn.execute(
                "SELECT label FROM group_meta WHERE scope = ?", (scope,)
            ).fetchone()
            label = str(row["label"]).strip() if row and row["label"] else ""
            if label:
                return label[:32]
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[memewiki] 读取群名失败: {exc}")
        finally:
            if conn is not None:
                conn.close()
        return self._scope_label(scope)

    def _custom_group_label(self, scope: str) -> str:
        if not scope:
            return ""
        conn = None
        try:
            conn = self._community()
            row = conn.execute(
                "SELECT label FROM group_labels WHERE scope = ?", (scope,)
            ).fetchone()
            return str(row["label"]).strip()[:32] if row and row["label"] else ""
        except Exception:  # noqa: BLE001
            return ""
        finally:
            if conn is not None:
                conn.close()

    def _set_group_label(self, scope: str, label: str) -> str:
        # 设置/清除本群在面板和年报里显示的名字；只写本地库，不改 QQ 群名。
        if not scope:
            raise ValueError("群名只能设置到具体群")
        text = re.sub(r"[\x00-\x1f\x7f]", "", str(label or "")).strip()[:32]
        conn = self._community()
        try:
            now = time.time()
            conn.execute(
                "INSERT INTO group_meta(scope, label, first_seen, last_seen, msg_count)"
                " VALUES(?, '', ?, ?, 0) ON CONFLICT(scope) DO NOTHING",
                (scope, now, now),
            )
            if text:
                conn.execute(
                    "INSERT INTO group_labels(scope, label, updated_at) VALUES(?, ?, ?)"
                    " ON CONFLICT(scope) DO UPDATE SET label = excluded.label,"
                    " updated_at = excluded.updated_at",
                    (scope, text, now),
                )
            else:
                conn.execute("DELETE FROM group_labels WHERE scope = ?", (scope,))
            conn.commit()
        finally:
            conn.close()
        return text

    @staticmethod
    def _backup_previous(path: Path) -> None:
        """留一份上一版 .bak；写失败不影响主流程。"""
        try:
            if path.exists():
                backup = path.with_name(path.name + ".bak")
                backup.write_text(path.read_text(encoding="utf-8-sig"), encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 备份 {path.name} 失败: {exc}")

    def _ensure_v1_backup(self, path: Path) -> None:
        """首次从 v1 升 v2 前留一份 .v1.bak，之后永不覆盖。

        注意：不能只在“文件存在”时备份——如果 .bak 已经被后续写入覆盖，
        回滚 v1 就找不到原始扁平表了，所以单独留一个 .v1.bak。
        """
        try:
            if not path.exists():
                return
            backup = path.with_name(path.name + ".v1.bak")
            if backup.exists():
                return
            text = path.read_text(encoding="utf-8-sig")
            try:
                data = json.loads(text)
            except Exception:  # noqa: BLE001
                data = None
            if isinstance(data, dict) and data.get("version") == 2:
                return
            _write_text(backup, text)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 备份 v1 文件 {path.name} 失败: {exc}")

    def _terms_bucket(self, scope: str) -> dict[str, dict]:
        """写黑话时落到哪个表：有 scope 写本群，否则写全局。"""
        return contrib_svc._terms_bucket(self, scope)

    def _aliases_bucket(self, scope: str) -> dict[str, dict]:
        return contrib_svc._aliases_bucket(self, scope)

    @staticmethod
    def _alias_entry(value: Any) -> dict:
        """把 v1 的字符串和 v2 的对象统一成别名条目；坏值一律当空。

        1.7.5 的 aliases.json 值就是字符串，2.0 起升级成
        {target, author, author_name, ts, upload, stale}；读老文件不能报错。
        """
        return contrib_svc._alias_entry(value)

    def _effective_terms(self, scope: str) -> dict[str, dict]:
        return contrib_svc._effective_terms(self, scope)

    def _effective_aliases(self, scope: str) -> dict[str, str]:
        """取「叫法 → 标题」的扁平视图，给只关心指向的调用方用。"""
        return contrib_svc._effective_aliases(self, scope)

    def _alias_target(self, alias: str, scope: str = '', bucket: dict | None = None) -> str:
        return contrib_svc._alias_target(self, alias, scope, bucket)

    # ---------------- 2.0：群设置 / 管理权限 ----------------

    @staticmethod
    def _truthy(value: Any, default: bool = True) -> bool:
        if value is None:
            return default
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in ("1", "true", "yes", "on", "开", "是"):
            return True
        if text in ("0", "false", "no", "off", "关", "否", ""):
            return False
        return default

    def _group_settings(self, scope: str) -> dict:
        groups = self._state.get("groups")
        if not isinstance(groups, dict):
            return {}
        entry = groups.get(scope)
        return entry if isinstance(entry, dict) else {}

    def _group_setting(self, scope: str, key: str, default: Any = None) -> Any:
        if not scope:
            return default
        entry = self._group_settings(scope)
        return entry.get(key, default)

    @staticmethod
    def _flat_config(cfg: Any) -> dict:
        """把 AstrBot 的分组配置（object/items）拍平；旧扁平配置原样可用。"""
        out: dict[str, Any] = {}

        def walk(node: Any) -> None:
            if not isinstance(node, dict):
                return
            # 先铺开所有分组，再收当前层的标量键；这样分组值永远压过顶层旧键。
            for value in node.values():
                if isinstance(value, dict):
                    walk(value)
            for key, value in node.items():
                if not isinstance(value, dict):
                    out.setdefault(key, value)

        walk(cfg)
        return out

    def _cfg(self, key: str, default: Any = None) -> Any:
        """读配置：分组内新键优先，顶层旧键兜底（旧配置在迁移前也能用）。"""
        cfg = self.config if isinstance(getattr(self, "config", None), dict) else {}
        return self._flat_config(cfg).get(key, default)

    async def _migrate_flat_config(self) -> None:
        """把 1.7.5 的扁平配置搬进 2.0 分组；只在值非默认且目标仍是默认时搬。"""
        cfg = self.config
        if not isinstance(cfg, dict):
            return
        changed: dict = {}
        cleared: list[str] = []
        for key, (group, default) in _LEGACY_CONFIG.items():
            old = cfg.get(key, _LEGACY_MISSING)
            if old is _LEGACY_MISSING or old == default:
                continue
            bucket = cfg.get(group)
            if not isinstance(bucket, dict):
                continue
            if bucket.get(key, default) == default:
                bucket[key] = old
                changed[group] = bucket
            # 分组里已有用户值时也要保存旧键的重置，避免下次重载再次搬运。
            cfg[key] = changed[key] = default
            cleared.append(key)
        if not changed:
            return
        raw = getattr(self, "_raw_config", None)
        if raw is None:
            raw = cfg
        try:
            if raw is not cfg:
                from collections.abc import MutableMapping

                if not isinstance(raw, MutableMapping):
                    logger.warning("[memewiki] 宿主配置不可写，旧配置迁移仅应用到内存")
                    return
                raw.update(changed)
            saver = getattr(raw, "save_config_async", None)
            if callable(saver):
                saved = await saver()
            else:
                saver = getattr(raw, "save_config", None)
                if not callable(saver):
                    logger.warning("[memewiki] 宿主配置不可保存，旧配置迁移仅应用到内存")
                    return
                saved = await asyncio.to_thread(saver)
            if saved is False:
                logger.warning("[memewiki] 宿主未提交迁移后的配置")
                return
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 保存迁移后的配置失败: {exc}")
            return
        logger.info(f"[memewiki] 已处理旧扁平配置 {len(cleared)} 项: {', '.join(cleared)}")

    def _setting(self, scope: str, key: str, default: Any = None) -> Any:
        """群覆盖 → 全局状态文件根键 → 插件配置，三级取值。"""
        if scope:
            value = self._group_setting(scope, key, None)
            if value is not None:
                return value
        value = self._state.get(key)
        if value is not None:
            return value
        return self._cfg(key, default)

    def _set_group_setting(self, scope: str, key: str, value: Any) -> None:
        with lookup_svc._state_lock(self):
            groups = self._state.get("groups")
            if not isinstance(groups, dict):
                groups = {}
                self._state["groups"] = groups
            entry = groups.get(scope)
            if not isinstance(entry, dict):
                entry = {}
                groups[scope] = entry
            if value is None:
                entry.pop(key, None)
                if not entry:
                    groups.pop(scope, None)
            else:
                entry[key] = value

    def _set_setting(self, scope: str, key: str, value: Any) -> None:
        """空 scope 写全局键；有 scope 写群覆盖。用于面板设置。"""
        if scope:
            self._set_group_setting(scope, key, value)
            return
        with lookup_svc._state_lock(self):
            if value is None:
                self._state.pop(key, None)
            else:
                self._state[key] = value

    def _manage_only(self, scope: str = "") -> bool:
        return self._truthy(self._setting(scope, "manage_admin_only", True), True)

    def _may_manage(self, event, scope: str = "") -> bool:
        if not self._manage_only(scope):
            return True
        try:
            return bool(event.is_admin())
        except Exception:  # noqa: BLE001
            return False

    @staticmethod
    def _refuse_manage() -> str:
        return (
            "这条指令只有管理员能用。管理员可在插件配置里关闭「管理类指令仅管理员」，"
            "或在群里发 `/梗权限 管理 所有人`。"
        )

    @staticmethod
    def _actor_label(event) -> str:
        try:
            name = str(event.get_sender_name() or "").strip()
        except Exception:  # noqa: BLE001
            name = ""
        if name:
            return name
        try:
            uid = str(event.get_sender_id() or "")
        except Exception:  # noqa: BLE001
            uid = ""
        return f"ID …{uid[-4:]}" if uid else "某位群友"

    def _actor_suffix(self, event, scope: str = "") -> str:
        if self._manage_only(scope):
            return ""
        return f"\n（操作者：{self._actor_label(event)}）"

    def _load_user_terms(self) -> dict[str, dict]:
        try:
            data = json.loads(self._terms_path.read_text(encoding="utf-8-sig"))
            glob, groups = _scoped_load(data)
            self._user_terms_groups = {
                scope: {str(k): v for k, v in table.items() if isinstance(v, dict)}
                for scope, table in groups.items()
            }
            out = {str(k): v for k, v in glob.items() if isinstance(v, dict)}
            group_count = sum(len(table) for table in self._user_terms_groups.values())
            if out or group_count:
                logger.info(
                    f"[memewiki] 载入自定义黑话 {len(out)} 条全局 / {group_count} 条群"
                    f"（{self._terms_path}）"
                )
            return out
        except FileNotFoundError:
            pass
        except Exception as exc:
            logger.warning(f"[memewiki] 读取自定义黑话失败: {exc}")
        return {}

    def _save_user_terms(self) -> None:
        # 留一份上一版备份，误删/覆盖时能捞回来；再单独留一份升级前的 v1。
        self._backup_previous(self._terms_path)
        self._ensure_v1_backup(self._terms_path)
        payload = _scoped_payload(self._user_terms, self._user_terms_groups)
        _write_text(
            self._terms_path,
            json.dumps(payload, ensure_ascii=False, indent=2),
        )

    def _invalidate_term_cache(self, name: str = "") -> None:
        """黑话/别名增删改后清掉相关缓存。

        2.0 起缓存键是 (scope, query)，这里直接整表清空——写操作很少，
        比起按 scope 精确删，整表清更不容易漏（漏一个就会串群）。
        """
        try:
            self._cache.clear()
            self._miss_cache.clear()
            # 词条/别名变了，梗榜的匹配树必须重建，否则新词永远上不了榜。
            self._trie = None
            self._trie_ready = False
            self._scope_tries.clear()
            self._trie_building.clear()
        except Exception:  # noqa: BLE001
            pass

    def _find_user_term(self, query: str, scope: str = "") -> tuple[str, dict] | None:
        """自定义黑话只认精确词，或"完整词出现在句子里"；本群优先于全局。"""
        q = (query or "").strip()
        if not q:
            return None
        if self._is_blocked(q, scope):
            return None
        tables = []
        if scope:
            group = self._user_terms_groups.get(scope) or {}
            if group:
                tables.append(group)
        if self._user_terms:
            tables.append(self._user_terms)
        for table in tables:
            if q in table and not self._is_blocked(q, scope):
                return q, table[q]
            best = None
            for name in table:
                if self._is_blocked(name, scope):
                    continue
                if len(name) >= 2 and name in q:
                    if best is None or len(name) > len(best):
                        best = name
            if best:
                return best, table[best]
        return None

    @staticmethod
    def _sender_identity(event) -> tuple[str, str]:
        """返回 (QQ 号, QQ 昵称)。群名片不算——event.get_sender_name() 优先给群名片。"""
        uid = str(event.get_sender_id() or "")
        nick = ""
        raw = getattr(getattr(event, "message_obj", None), "raw_message", None)
        sender = None
        if isinstance(raw, dict):
            sender = raw.get("sender")
        elif raw is not None:
            sender = getattr(raw, "sender", None)
        if isinstance(sender, dict):
            nick = str(sender.get("nickname") or "")
        elif sender is not None:
            nick = str(getattr(sender, "nickname", "") or "")
        if not nick:
            nick = str(event.get_sender_name() or "")
        return uid, nick

    @staticmethod
    def _user_term_data(name: str, entry: dict) -> dict[str, Any]:
        uid = str(entry.get("author") or "")
        nick = str(entry.get("author_name") or "")
        if uid and nick:
            who = f"{uid} / {nick}"
        else:
            who = uid or nick or "群友"
        return {
            "title": name,
            "tags": ["群内黑话"],
            "usage": str(entry.get("meaning") or ""),
            "origin": "",
            "other": "",
            "note": "",
            "extra": [],
            "slug": "",
            "custom": f"群内黑话 · 由 {who} 添加",
        }

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=TIMEOUT),
                headers={"User-Agent": UA, "Accept": "application/json"},
            )
        return self._session

    async def _reap_sync_procs(self, wait: float = 5.0) -> None:
        """把登记过的同步子进程全部按进程树收掉（asyncio Process 与 Popen 两型）。

        两型的 wait() 语义不同：asyncio 的要 await，Popen 的是阻塞调用，
        所以 Popen 走 to_thread。收完就摘牌，异常一律吞掉——热重载时宁可少报也
        不能卡住。
        """
        for handle in list(getattr(self, "_sync_procs", None) or []):
            try:
                await asyncio.to_thread(self._kill_sync_tree, handle)
            except Exception:  # noqa: BLE001
                pass
            try:
                if isinstance(handle, subprocess.Popen):
                    await asyncio.to_thread(handle.wait, wait)
                else:
                    await asyncio.wait_for(handle.wait(), timeout=wait)
            except Exception:  # noqa: BLE001
                pass
            self._untrack_sync_handle(handle)

    async def terminate(self):
        self._guess_stopping = True
        guesses = getattr(self, "_guess", {})
        guess_tasks = getattr(self, "_guess_tasks", set())
        tasks = set(guess_tasks)
        tasks.update(st.get("task") for st in guesses.values() if isinstance(st, dict))
        tasks.add(getattr(self, "_cleanup_task", None))
        pending = [task for task in tasks if task is not None and not task.done()]
        for task in pending:
            task.cancel()

        # 先作废代际再收子进程，最后才取消等待任务；否则取消 communicate() 会先进入
        # _run_sync_process 的 finally 清空句柄，使热重载漏掉仍在运行的孩子。
        # 同步脚本内部还会再起 pack_data.py，只杀外层会留下它继续把库换掉，
        # 所以要按进程树收割；线程退路（Windows SelectorEventLoop）的 Popen 同样登记在
        # _sync_procs，一次收干净。取消任务之后再收一遍，防止「取消期间才出生」的迟到进程。
        self._sync_gen = int(getattr(self, "_sync_gen", 0) or 0) + 1
        await self._reap_sync_procs()
        task = self._sync_task
        if task is not None and not task.done():
            task.cancel()
            try:
                # 取消后等待任务收尾，避免旧实例继续持有同步任务。
                await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), timeout=5)
            except Exception:  # noqa: BLE001
                pass
        manual = getattr(self, "_sync_manual_task", None)
        if manual is not None and not manual.done():
            manual.cancel()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(manual, return_exceptions=True), timeout=5
                )
        # 线程退路收不到取消：取消任务期间刚出生的 Popen 在这里补收一次。
        await self._reap_sync_procs()

        if pending:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    asyncio.shield(asyncio.gather(*pending, return_exceptions=True)), timeout=5.0
                )
        self._cleanup_task = None
        guess_tasks.clear()
        guesses.clear()
        getattr(self, "_guess_judging", set()).clear()

        job = getattr(self, "_archive_batch_job", None)
        if isinstance(job, dict) and job.get("status") == "running":
            job["cancel"] = True
            job["stopped"] = "已停止"
        batch = getattr(self, "_archive_batch_task", None)
        if batch is not None and not batch.done():
            batch.cancel()
            try:
                await asyncio.wait_for(asyncio.gather(batch, return_exceptions=True), timeout=5)
            except Exception:  # noqa: BLE001
                pass
        if isinstance(job, dict) and job.get("status") == "running":
            job["status"] = "cancelled"
            job["message"] = self._archive_batch_message(job)
        self._archive_batch_task = None
        state = getattr(self, "_sync_state", None)
        if isinstance(state, dict):
            state["running"] = False
        summary_tasks = list(getattr(self, "_summary_tasks", {}).values())
        for t in summary_tasks:
            if not t.done():
                t.cancel()
        if summary_tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(*summary_tasks, return_exceptions=True), timeout=5
                )
        self._summary_tasks = {}
        stats_task = getattr(self, "_stats_task", None)
        if stats_task is not None and not stats_task.done():
            stats_task.cancel()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(stats_task, return_exceptions=True), timeout=5
                )
        # P5：_buffer_ranking 满额触发的后台刷盘任务持有强引用，热重载前一并收割。
        bg_tasks = [t for t in getattr(self, "_bg_tasks", set()) if not t.done()]
        for bg_task in bg_tasks:
            bg_task.cancel()
        if bg_tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(*bg_tasks, return_exceptions=True), timeout=5
                )
        bg_pool = getattr(self, "_bg_tasks", None)
        if isinstance(bg_pool, set):
            bg_pool.clear()
        # 热重载前把最后一个 5 秒窗口里的榜单/指标落盘。
        if hasattr(self, "_rank_buffer"):
            with contextlib.suppress(Exception):
                await asyncio.to_thread(self._flush_stats_blocking)
        # 词库连接不缓存（见 _db），这里没有需要收尾的句柄
        if self._session and not self._session.closed:
            await self._session.close()

    def _cache_get(self, key: tuple[str, str] | str) -> str | None:
        hit = self._cache.get(key)
        if hit and hit[0] > time.time():
            return hit[1]
        return None

    def _cache_put(self, key: tuple[str, str] | str, value: str):
        if len(self._cache) >= CACHE_MAX:
            oldest = min(self._cache.items(), key=lambda kv: kv[1][0])[0]
            self._cache.pop(oldest, None)
        self._cache[key] = (time.time() + CACHE_TTL, value)

    @staticmethod
    def _html_to_text(raw: str) -> str:
        return lookup_svc._html_to_text(raw)

    @staticmethod
    def _html_to_md(raw: str) -> str:
        """把站上 content_html 还原成 Markdown（反馈提交整篇 content_md 用）。"""
        return lookup_svc._html_to_md(raw)

    # ---------------- 本地群梗 ----------------

    def _lookup_slang(self, query: str, scope: str = '') -> str | None:
        return contrib_svc._lookup_slang(self, query, scope)

    # ---------------- 在线词库 ----------------

    async def _api_get(self, url: str, params: dict[str, Any] | None = None) -> dict | None:
        return await lookup_svc._api_get(
            self, url, params, asyncio=asyncio, logger=logger, retry_after=_retry_after
        )

    # ---------------- 本地全量词库（SQLite，随插件分发） ----------------

    # 词库不可用时的告警节流：同一个问题 10 分钟只提醒一次，避免每条消息刷屏。
    _db_warn_at: float = 0.0

    @classmethod
    def _db_warn_once(cls, msg: str) -> None:
        return sync_svc._db_warn_once(cls, msg, time=time, logger=logger)

    @staticmethod
    def _ro_uri(path: Path) -> str:
        """只读 file URI。

        必须走 URI 形式才能带 `?mode=ro`；而 Windows 上盘符反斜杠、空格、
        `#`、`?`、中文目录都会让手拼的 `file:C:\\...` 失效。`Path.as_uri()`
        会做百分号编码，sqlite 自己会解码，两边都稳。
        """
        return sync_svc._ro_uri(path)

    @staticmethod
    def _db_count(path: Path) -> int:
        """读取词库条数；损坏或结构不完整时按 -1 处理。"""
        return sync_svc._db_count(path)

    @staticmethod
    def _db_body_rows(path: Path) -> int:
        """数一下「有正文」的行数：usage/origin/other/summary 任一非空。

        只用来在同条数的两个库之间做取舍——条数一样时，正文更全的那个才是真词库，
        否则一次「详情还没抓到」的增量重建就会让查询退化成只剩列表摘要。
        读不出来返回 -1，调用方退回旧规则。
        """
        return sync_svc._db_body_rows(path)

    def _db_full_list_verified(self, path: Path) -> bool:
        """只认打包阶段记录的完整全量标记，老库或缺损库仍走默认护栏。"""
        return sync_svc._db_full_list_verified(self, path)

    def _db_signature(self) -> tuple:
        """两个候选库的 (路径, mtime_ns, size)，用来判断选库缓存是否还有效。"""
        return sync_svc._db_signature(self)

    def _readable_db_path(self):
        """默认选条目更多的词库；确认完整的全量同步允许小幅下架。

        结果按「文件签名」缓存：1.7.3 每条消息都要对两个库各跑一次 COUNT(*)
        （单条消息里 _title_exists/_local_match/_prefix_index 会调十几次）。
        """
        return sync_svc._readable_db_path(self)

    def _pick_readable_db_path(self):
        return sync_svc._pick_readable_db_path(self, logger=logger)

    def _db(self):
        """开一个只读连接，**调用方用完必须 close()**。

        故意不缓存连接：Windows 上常驻句柄会锁住 memes.db，而 AstrBot 更新插件是
        「先删旧目录、再解压覆盖」，此时插件还活着——句柄没放就会 WinError 32。
        """
        return sync_svc._db(self)

    def _extras_enabled(self) -> bool:
        """当前词库有没有 extras 表；没有时所有出处功能静默降级。

        只探测一次：`_load_local_index()` 换库时会把 `_extras_ok` 置 None 重探。
        """
        return lookup_svc._extras_enabled(self)

    def _source_of(self, title: str) -> dict:
        """按标题取出处；没有该条、没有字段或老库没表时返回 `{}`。"""
        return lookup_svc._source_of(self, title)

    @staticmethod
    def _source_from_item(item: dict) -> dict:
        """把线上详情的 source_video 归一成 extras 的字段名；没有就返回 {}。"""
        return lookup_svc._source_from_item(item)

    @staticmethod
    def _age_label(published: str) -> str:
        """把首播日期变成一句「这是哪年的梗」；解析不了就闭嘴。"""
        return lookup_svc._age_label(published)

    async def _reload_db(self) -> None:
        """同步完换库；重读两张别名表时与别名修改使用同一把锁。"""
        return await sync_svc._reload_db(self, aliases_io=_aliases_io)

    def _build_term_indexes(self, conn) -> None:
        """P2：把 extras 的别名/关键词摊成「叫法 → 标题」，离线也能精确命中。"""
        return lookup_svc._build_term_indexes(self, conn, logger=logger)

    def _load_local_index(self):
        return lookup_svc._load_local_index(self, logger=logger, font_source=font_source)

    # ---------------- 取词：直通 / 别名 / 前缀 ----------------

    def _load_aliases(self) -> dict[str, dict]:
        """读别名表 aliases.json：叫法 → {target, author, upload…}。

        和黑话表（user_terms.json）分开：黑话回答「这个词什么意思」，别名回答
        「这个词其实是哪个词条」。文件不存在就当没有，别名是可选功能。
        2.0 兼容 v1 扁平表（视为全局）、v2 分组表，以及值为字符串的老格式。
        """
        return lookup_svc._load_aliases(self, logger=logger, scoped_load=_scoped_load)

    def _save_aliases(self) -> None:
        """写回别名表：先留 .bak / 升级前 .v1.bak，再原子替换（同黑话表）。"""
        return lookup_svc._save_aliases(
            self, scoped_payload=_scoped_payload, write_text=_write_text
        )

    def _reconcile_aliases(self) -> dict:
        """同步后对账：站上已有的别名、本身是标题的别名删掉；指向已下架词条的标 stale。

        只在 extras 存在时跑——老库没有 extras，删了就再也找不回来。
        """
        return lookup_svc._reconcile_aliases(self, time=time, logger=logger)

    async def _reconcile_aliases_locked(self) -> dict:
        return await lookup_svc._reconcile_aliases_locked(self, aliases_io=_aliases_io)

    def _all_titles(self) -> list[str]:
        """内置词条标题全量（内存缓存）。SQLite 优先，index.json 兜底。"""
        return lookup_svc._all_titles(self, logger=logger)

    def _title_lower_set(self) -> set[str]:
        return lookup_svc._title_lower_set(self)

    def _title_exists(self, query: str) -> bool:
        """这个词是不是库里的标题 —— 一次主键查询，微秒级。"""
        return lookup_svc._title_exists(self, query, logger=logger)

    def _search_titles(self, query: str, limit: int = 12) -> list[str]:
        """按「包含」关系找库里的标题（面板联想和 /别名 提示都用它）。

        `instr(title, ?) > 0` 用不上主键，但只在人手动加别名时调用，
        6684 条实测 30–40ms，交互上无感。
        """
        return lookup_svc._search_titles(self, query, limit, logger=logger)

    def _prefix_index(self) -> dict[str, list[str]]:
        """「前 2–8 字 → 标题列表」索引，懒构建一次，换库时重建（~45ms）。

        为什么不用 `WHERE ? LIKE title || '%'`：那样用不上主键，6684 条每次全表扫；
        内存索引单次查询实测 0.0001ms。
        """
        return lookup_svc._prefix_index(self, logger=logger)

    _PREFIX_SKIP = {"你好", "您好", "拜拜", "再见", "谢谢", "哈哈", "嘿嘿", "在吗", "晚安"}

    def _prefix_candidates(self, query: str, limit: int = 6, scope: str = '') -> list[str]:
        """消息是条目的前半截：`妈妈` → [妈妈契约, 妈妈生的, …]。

        寒暄与闲聊词直接排除——否则「你好」「哈哈」天天出现，会把不相干的条目
        塞进上下文。被屏蔽的词等同未收录，不进入候选。
        """
        return lookup_svc._prefix_candidates(self, query, limit, scope)

    def _local_exact(self, query: str, scope: str = '') -> dict | None:
        """P2 精确档：标题 → 本地别名（冲突时用户赢）→ 站上别名 → 关键词 → 黑话。

        标题包含不算精确；它交给 `_pick_candidates` 出候选列表。
        """
        return lookup_svc._local_exact(self, query, scope)

    def _pick_candidates(self, query: str, scope: str = '', limit: int = 5) -> list[dict]:
        """P2 候选打分：前缀 100 / 标题包含 80 / 站上别名 70 / 本地别名·黑话 65 /
        关键词 60 / 标签 40；同分短标题优先。只做本地，在线补位在 `_cand_online_fill`。"""
        return lookup_svc._pick_candidates(self, query, scope, limit)

    async def _cand_online_fill(
        self,
        query: str,
        scope: str,
        items: list[dict],
        limit: int = 5,
    ) -> list[dict]:
        """本地不足 3 条时补一次在线搜索，权重最低；60 秒缓存。"""
        return await lookup_svc._cand_online_fill(
            self, query, scope, items, limit, time=time, api_base=API_BASE,
            prune_timed_cache=_prune_timed_cache
        )

    def _pending_pick_put(self, scope: str, uid: str, items: list[dict]) -> None:
        return lookup_svc._pending_pick_put(self, scope, uid, items, time=time)

    def _pending_pick_get(self, scope: str, uid: str) -> list[dict] | None:
        return lookup_svc._pending_pick_get(self, scope, uid, time=time)

    def _pick_data(self, item: dict, scope: str = '') -> dict | None:
        return lookup_svc._pick_data(self, item, scope)

    def _keyword_pick_list(self, term: str, scope: str, data: dict) -> list[dict] | None:
        """关键词精确命中但还有多条标题包含时，改出候选列表。

        关键词往往很宽（`直播`、`英雄联盟`），单卡会让人以为搜错了；
        标题/别名精确仍直接出卡，只有关键词这一档放宽。
        """
        return lookup_svc._keyword_pick_list(self, term, scope, data)

    async def _pick_list_reply(
        self,
        event: AstrMessageEvent,
        term: str,
        scope: str,
        uid: str,
        items: list[dict],
        title: str = '',
    ):
        async with contextlib.aclosing(lookup_svc._pick_list_reply(
            self, event, term, scope, uid, items, title
        )) as results:
            async for item in results:
                yield item

    async def _entry_reply(self, event: AstrMessageEvent, data: dict):
        async with contextlib.aclosing(lookup_svc._entry_reply(
            self, event, data, asyncio=asyncio, logger=logger,
            source_video_line=_source_video_line
        )) as results:
            async for item in results:
                yield item

    @staticmethod
    def _extract_reason(text: str) -> str:
        """取词失败的原因，只用于日志（排查「为什么没触发」）。"""
        return lookup_svc._extract_reason(text)

    def _local_match(self, query: str, scope: str = '') -> str | None:
        """只认完整梗名：消息里必须出现完整标题，反过来（消息是标题前缀）不算。

        例：「你是什么」不能命中「你是什么冠军」；「你说你是什么冠军」可以。
        被屏蔽的标题跳过，继续找次长的——等同词库里没有这一条。
        """
        return lookup_svc._local_match(self, query, scope, logger=logger)

    def _db_row_data(self, row) -> dict[str, Any]:
        return lookup_svc._db_row_data(self, row)

    def _detail_file(self, slug: str) -> Path:
        return lookup_svc._detail_file(self, slug)

    def _local_detail(self, slug: str) -> dict | None:
        return lookup_svc._local_detail(self, slug, fs_path=_fs_path)

    def _write_detail_cache(self, slug: str, detail: dict) -> bool:
        return lookup_svc._write_detail_cache(self, slug, detail, write_text=_write_text)

    async def _detail_cached(self, slug: str) -> dict | None:
        """先读磁盘；没有再走 API 并落盘。"""
        return await lookup_svc._detail_cached(
            self, slug, asyncio=asyncio, logger=logger, api_base=API_BASE
        )

    @staticmethod
    def _clip(s: str, n: int) -> str:
        return lookup_svc._clip(s, n)

    @staticmethod
    def _one_line(s: str, n: int = 90) -> str:
        """把搜索结果里的一段文本压成一行：去 HTML、去 markdown 记号、压空白。"""
        return lookup_svc._one_line(s, n)

    @staticmethod
    def _json_pairs(raw: str) -> list[tuple[str, str]]:
        """从搜索 JSON（可能已被截断）里抠出 (title, snippet) 对。

        1.7.3 用两个独立正则分别抓 title / snippet 再 zip：只要有一条结果缺字段
        （或 snippet 先于 title 出现），后面所有配对都会错位，变成「标题 A —— 摘要 B」。
        这里按出现顺序配对，snippet 只跟紧邻的上一个 title 走。
        """
        return lookup_svc._json_pairs(raw)

    @staticmethod
    def _humanize_search(text: str, limit: int = SEARCH_CLIP) -> str:
        """把搜索工具返回的 JSON 结果转成几行可读文本（结果里有 title/snippet 时）。

        搜索 provider（DeepSeek / Tavily / Bocha …）多数返回 `{"results":[{title,url,snippet}]}`，
        直接截断注入等于把半截 JSON 塞给模型——读得懂但很费，也常被截在字符串中间。
        这里把它摊成「1. 标题 —— 摘要」；解析不了就原样截断。
        """
        return lookup_svc._humanize_search(text, limit)

    def _entry_data(
        self,
        item: dict,
        q: str,
        note: str = '',
        extra_titles: list[str] | None = None,
        scope: str = '',
    ) -> dict[str, Any]:
        return lookup_svc._entry_data(self, item, q, note, extra_titles, scope)

    def _entry_text(
        self,
        data: dict,
        for_llm: bool = True,
        lite: bool = False,
        full: bool = False,
    ) -> str:
        """full=True 时不截断来源/用法/补充（猜梗公布答案用）。"""
        return lookup_svc._entry_text(
            self, data, for_llm, lite, full, source_video_line=_source_video_line
        )

    @staticmethod
    def _hit_exact(item: dict, q: str) -> bool:
        """标题精确，或 q 正好等于站上某个别名/关键词。

        只做列表成员判断，不做子串：`kskbl` 是别名，`ksk` 不是。
        标签太宽（`游戏梗` 能匹配几千条），不算精确命中。
        """
        return lookup_svc._hit_exact(item, q)

    async def _search_online(
        self,
        query: str,
        strict: bool = False,
        scope: str = '',
    ) -> dict | None:
        return await lookup_svc._search_online(
            self, query, strict, scope, asyncio=asyncio, api_base=API_BASE
        )

    async def _local_lookup(self, query: str, strict: bool = False, scope: str = '') -> dict | None:
        """本地词库命中则秒回；命中但库里没正文时才补一次 API。"""
        return await lookup_svc._local_lookup(
            self, query, strict, scope, asyncio=asyncio, logger=logger
        )

    async def _find(self, query: str, strict: bool = False, scope: str = '') -> dict | None:
        return await lookup_svc._find(self, query, strict, scope)

    @staticmethod
    def _split_sections(text: str) -> dict[str, str]:
        """把词条正文按小标题拆开，分出「用法」「出处」「其它」。"""
        return lookup_svc._split_sections(text)

    # ---------------- 对外接口 ----------------

    async def lookup(self, query: str, strict: bool = False, scope: str = '') -> str:
        return await lookup_svc.lookup(self, query, strict, scope, miss_sentinel=MISS_SENTINEL)

    @llm_tool(name="search_meme_wiki")
    async def search_meme_wiki(self, event: AstrMessageEvent, query: str) -> str:
        """查询网络梗、流行语、缩写、黑话或群内自造词的含义与出处。

        **只要消息里出现你没有十足把握的网络新词、梗、缩写或黑话**（比如「大水理论」「寿来」
        「飞八分钱」这种），就必须先调用本工具查一下，再决定怎么回。不确定就直接查，
        不要先猜、不要反问用户"这是啥"，也不要说"我漏掉了哪个梗"。
        对方问"这是什么梗""这词啥意思""XX是谁说的"时同样调用。
        查到结果后**优先用它接梗**（照着"怎么用"里的说法/动作回一句），不要当词典条目念；
        只有对方明确问含义或实在接不上时才解释出处。
        只传那个词或短语（建议不超过 8 个字），不要传整句话。
        你百分之百确定的常见词（如"典""草""6"）不用查。
        查不到结果就如实说不知道，不要编造。

        Args:
            query(string): 要查的梗或词语，尽量简短，例如"大水理论""寿来""狗东"。
        """
        try:
            return await self.lookup(query, scope=self._scope_of(event))
        except Exception as exc:
            logger.error(f"[memewiki] 查询异常: {exc}")
            return "梗词库暂时查不了，先按字面理解或说不知道。"

    @filter.command("梗")
    async def meme_cmd(self, event: AstrMessageEvent, term: str = ""):
        """查梗：/梗 飞八分钱（配置项 reply_mode 决定文字还是图片）"""
        # 框架只绑定首个 token；优先保留原消息里的完整词条名。
        raw = (event.message_str or "").strip()
        term = re.sub(r"^/?(?:梗|查梗|meme)\s*", "", raw, flags=re.I).strip() or (term or "").strip()
        if not term:
            yield event.plain_result("用法：/梗 <词>")
            return

        scope = self._scope_of(event)
        uid = str(self._sender_identity(event)[0] or "")

        # 猜梗局内不查词条，避免 answer 被 /梗 提前泄底。
        if self._guess.get(scope) or scope in getattr(self, "_guess_judging", set()):
            yield event.plain_result("这题正在猜，等公布再查。")
            return

        # P2 三段式：精确命中 → 候选列表 → 未命中。标题包含不算精确。
        exact = await asyncio.to_thread(self._local_exact, term, scope)
        if exact:
            data = await asyncio.to_thread(self._pick_data, exact, scope)
            if data:
                if exact.get("reason") == "关键词":
                    listed = await asyncio.to_thread(self._keyword_pick_list, term, scope, data)
                    if listed:
                        async for item in self._pick_list_reply(
                                event, term, scope, uid, listed,
                                title=f"「{term}」可能是这些"):
                            yield item
                        return
                async for item in self._entry_reply(event, data):
                    yield item
                return

        # 数字先按标题精确查过（上面）；候选列表在等序号时才当序号。
        if term.isdigit():
            items = self._pending_pick_get(scope, uid)
            index = int(term)
            if items and 1 <= index <= len(items):
                data = await asyncio.to_thread(self._pick_data, items[index - 1], scope)
                if not data:
                    yield event.plain_result("这条已经没了，重新发 /梗 词")
                    return
                async for item in self._entry_reply(event, data):
                    yield item
                return

        # 本地没有精确命中时，再给在线严格模式一次机会（本地缺 extras 也能命中站上别名）。
        data = await self._search_online(term, strict=True, scope=scope)
        if data:
            if data.get("hit_kind") == "keyword":
                listed = await asyncio.to_thread(self._keyword_pick_list, term, scope, data)
                if listed:
                    async for item in self._pick_list_reply(
                            event, term, scope, uid, listed,
                            title=f"「{term}」可能是这些"):
                        yield item
                    return
            async for item in self._entry_reply(event, data):
                yield item
            return

        candidates = await asyncio.to_thread(self._pick_candidates, term, scope)
        if len(candidates) < 3:
            candidates = await self._cand_online_fill(term, scope, candidates)
        if not candidates:
            await asyncio.to_thread(self._archive_put, term, "", "cmd", "miss")
            yield event.plain_result(f"词库里没有收录「{term}」。")
            return
        if len(candidates) == 1:
            data = await asyncio.to_thread(self._pick_data, candidates[0], scope)
            if data:
                async for item in self._entry_reply(event, data):
                    yield item
                return

        async for item in self._pick_list_reply(event, term, scope, uid, candidates):
            yield item

    # ---------------- 自定义黑话（独立于 wiki 字典） ----------------

    @filter.command("黑话")
    async def slang_cmd(self, event: AstrMessageEvent):
        """新增/查看自定义黑话：/黑话 名称 含义 | /黑话 列表 | /黑话 删除 名称

        2.0 起默认写当前群；加 `全局` 前缀才写全局（需管理员）。
        """
        async with contextlib.aclosing(contrib_svc.slang_cmd(
            self, event, asyncio=asyncio, time=time, logger=logger
        )) as results:
            async for item in results:
                yield item

    # ---------------- 别名（另一个叫法 → 词库里的标题） ----------------

    @filter.command("梗别名")
    async def alias_cmd(self, event: AstrMessageEvent):
        """别名管理：/梗别名 叫法 标题 | /梗别名 列表 | /梗别名 删除 叫法"""
        async with contextlib.aclosing(contrib_svc.alias_cmd(
            self, event, asyncio=asyncio, time=time, logger=logger
        )) as results:
            async for item in results:
                yield item

    # ---------------- 投稿回流（P4）：/梗上传 /梗关键词 /梗投稿 ----------------

    async def _alias_upload_flow(self, event: AstrMessageEvent, scope: str, rest: str):
        """把本地全局别名提交成站上 edit 请求：先清单，再「确认」。"""
        async with contextlib.aclosing(contrib_svc._alias_upload_flow(
            self, event, scope, rest, asyncio=asyncio, time=time,
            prune_timed_cache=_prune_timed_cache
        )) as results:
            async for item in results:
                yield item

    async def _alias_upload_core(self, scope: str, uid: str, pending: dict, token: str) -> dict:
        return await contrib_svc._alias_upload_core(
            self, scope, uid, pending, token, asyncio=asyncio, time=time,
            integration_entry_path=INTEGRATION_ENTRY_PATH, public_memes_path=PUBLIC_MEMES_PATH
        )

    async def _alias_upload_execute(
        self,
        event: AstrMessageEvent,
        scope: str,
        uid: str,
        pending: dict,
        token: str,
    ):
        async with contextlib.aclosing(contrib_svc._alias_upload_execute(
            self, event, scope, uid, pending, token
        )) as results:
            async for item in results:
                yield item

    @filter.command("梗视频")
    async def contribute_video_cmd(self, event: AstrMessageEvent):
        """只转交BV给站方异步解析，不下载视频或调用本地模型。"""
        async with contextlib.aclosing(contrib_svc.contribute_video_cmd(
            self, event
        )) as results:
            async for item in results:
                yield item

    @filter.command("梗上传")
    async def contribute_upload_cmd(self, event: AstrMessageEvent):
        """投稿新词条：/梗上传 <标题>=<正文>（进人工审核，不等于已收录）"""
        async with contextlib.aclosing(contrib_svc.contribute_upload_cmd(
            self, event, logger=logger
        )) as results:
            async for item in results:
                yield item

    @filter.command("梗关键词")
    async def contribute_keyword_cmd(self, event: AstrMessageEvent):
        """补充关键词：/梗关键词 <词条>=<词1,词2>（read-merge-write，最多 30 个）"""
        async with contextlib.aclosing(contrib_svc.contribute_keyword_cmd(
            self, event, asyncio=asyncio, logger=logger,
            integration_entry_path=INTEGRATION_ENTRY_PATH
        )) as results:
            async for item in results:
                yield item

    # ---- /梗反馈：群友说这条词条哪里不对，改好原文送审 ----

    _FEEDBACK_TTL = 300.0

    def _feedback_take(self, scope: str, uid: str) -> dict | None:
        return contrib_svc._feedback_take(self, scope, uid, time=time)

    def _feedback_keep(self, scope: str, uid: str, record: dict) -> None:
        return contrib_svc._feedback_keep(
            self, scope, uid, record, time=time, prune_timed_cache=_prune_timed_cache
        )

    def _feedback_drop(self, scope: str, uid: str) -> None:
        return contrib_svc._feedback_drop(self, scope, uid)

    def _entry_row(self, title: str):
        """按标题取本地词库行（title/slug/tags/usage/origin/other/summary）。"""
        return contrib_svc._entry_row(self, title)

    def _feedback_split(self, raw: str) -> tuple[str, str, bool]:
        """拆出 (标题, 反馈文本, 是否直接给了新正文)。

        优先 `<标题>=<新正文>`；否则在文本开头匹配已知标题（标题含空格也行），
        剩下的当问题说明；都不匹配就按第一个空白切。
        """
        return contrib_svc._feedback_split(self, raw)

    async def _feedback_propose(self, data: dict, note: str) -> dict:
        """让模型判断问题在「来源」还是「用法」，返回只含改动字段的 dict。

        没模型、超时、解析失败或模型认为不用改时返回空 dict。
        """
        return await contrib_svc._feedback_propose(self, data, note, asyncio=asyncio, logger=logger)

    @staticmethod
    def _md_replace(md: str, old: str, new: str) -> str | None:
        """在还原出来的 Markdown 里替换一段正文；空白、列表编号差异也能对上。"""
        return contrib_svc._md_replace(md, old, new)

    async def _feedback_content_md(self, slug: str, record: dict) -> tuple[str, str]:
        """取站上正文还原成 Markdown，替换这条反馈要改的那段；返回 (正文, 错误)。"""
        return await contrib_svc._feedback_content_md(self, slug, record, api_base=API_BASE)

    async def _feedback_send_core(self, record: dict, uid: str) -> tuple[int, str, str]:
        """提交一条反馈修改，返回 (HTTP 状态, 给用户的话, request_id)。"""
        return await contrib_svc._feedback_send_core(
            self, record, uid, asyncio=asyncio, logger=logger,
            integration_entry_path=INTEGRATION_ENTRY_PATH
        )

    async def _feedback_submit(self, event: AstrMessageEvent, scope: str, uid: str, record: dict):
        async with contextlib.aclosing(contrib_svc._feedback_submit(
            self, event, scope, uid, record, asyncio=asyncio
        )) as results:
            async for item in results:
                yield item

    @filter.command("梗反馈")
    async def feedback_cmd(self, event: AstrMessageEvent):
        """反馈词条问题：/梗反馈 <词条> <问题>（或 <词条>=<新正文>）"""
        async with contextlib.aclosing(contrib_svc.feedback_cmd(
            self, event, asyncio=asyncio
        )) as results:
            async for item in results:
                yield item

    async def _feedback_on_message(self, event: AstrMessageEvent) -> None:
        """群友在群里直接回「确认」「取消」时走这里（不用带 /梗反馈）。"""
        async with contextlib.aclosing(contrib_svc._feedback_on_message(
            self, event
        )) as results:
            async for item in results:
                yield item

    if _EVENT_ALL is not None:

        @filter.event_message_type(_EVENT_ALL)
        async def feedback_watch(self, event: AstrMessageEvent):
            async for item in self._feedback_on_message(event):
                yield item

    else:

        async def feedback_watch(self, event: AstrMessageEvent):
            async for item in self._feedback_on_message(event):
                yield item

    @filter.command("梗投稿")
    async def contribute_status_cmd(self, event: AstrMessageEvent):
        """看自己的投稿：/梗投稿 | /梗投稿 状态 <编号>"""
        async with contextlib.aclosing(contrib_svc.contribute_status_cmd(
            self, event, asyncio=asyncio, time=time,
            integration_request_path=INTEGRATION_REQUEST_PATH
        )) as results:
            async for item in results:
                yield item

    # ---------------- P3 猜梗 ----------------

    def _guess_on(self, scope: str) -> bool:
        return quiz_svc._guess_on(self, scope)

    def _guess_seconds(self) -> int:
        return quiz_svc._guess_seconds(self)

    def _pick_judge_provider(self):
        return quiz_svc._pick_judge_provider(self)

    @staticmethod
    def _guess_hash(scope: str, uid: str) -> str:
        return quiz_svc._guess_hash(scope, uid)

    def _guess_entry(self, scope: str) -> dict | None:
        return quiz_svc._guess_entry(self, scope)

    def _guess_hint(self, data: dict) -> str:
        return quiz_svc._guess_hint(self, data)

    def _guess_quiz_spec(self, data: dict, seconds: int) -> tuple[dict, str]:
        return quiz_svc._guess_quiz_spec(self, data, seconds)

    async def _guess_send(self, state: dict, chain) -> None:
        await quiz_svc._guess_send(self, state, chain, logger=logger)

    async def _guess_on_message(self, event: AstrMessageEvent) -> None:
        """局内只认 @bot 的作答；普通群聊、已匹配命令继续原路由。"""
        await quiz_svc._guess_on_message(self, event, time=time)

    @staticmethod
    def _parse_scores(text: str, ids: list[str]) -> dict[str, tuple[int, str]]:
        return quiz_svc._parse_scores(text, ids)

    def _quiz_prompt(self, data: dict, answers: list[dict]) -> str:
        return quiz_svc._quiz_prompt(self, data, answers)

    def _judge_by_keywords(self, data: dict, answers: list[dict]) -> list[dict]:
        return quiz_svc._judge_by_keywords(self, data, answers)

    async def _judge_round(self, data: dict, answers: list[dict]) -> list[dict]:
        return await quiz_svc._judge_round(
            self, data, answers, asyncio=asyncio, logger=logger, system_prompt=_QUIZ_PROMPT,
        )

    def _guess_ranking(self, scored: list[dict]) -> list[dict]:
        """一人多个作答取最高分；手速只给最早拿到 ≥2 分的人，且至少两人得分。"""
        return quiz_svc._guess_ranking(self, scored)

    def _guess_names(self, scope: str, uids: list[str]) -> dict[str, str]:
        return quiz_svc._guess_names(self, scope, uids)

    def _guess_top(
        self, scope: str, limit: int = 10, days: int = 0
    ) -> list[dict]:
        return quiz_svc._guess_top(self, scope, limit, days, time=time)

    def _guess_score_save(self, scope: str, ranked: list[dict]) -> None:
        quiz_svc._guess_score_save(self, scope, ranked, time=time)

    def _guess_result_spec(self, data: dict, scored: list[dict], ranked: list[dict]) -> tuple[dict, str]:
        """排名在上、标准答案在下；答案一个字都不截。"""
        return quiz_svc._guess_result_spec(self, data, scored, ranked)

    async def _guess_finish(self, scope: str) -> None:
        await quiz_svc._guess_finish(self, scope, asyncio=asyncio, time=time, logger=logger)

    @filter.command("猜梗")
    async def guess_cmd(self, event: AstrMessageEvent, arg: str = ""):
        """开一局猜梗；群里开局，管理员可开关。"""
        async with contextlib.aclosing(quiz_svc.guess_cmd(
            self, event, arg, asyncio=asyncio, time=time, logger=logger,
        )) as results:
            async for item in results:
                yield item

    @filter.command("梗昵称")
    async def guess_nick_cmd(self, event: AstrMessageEvent, arg: str = ""):
        """设置猜梗榜显示名：/梗昵称 小明"""
        async with contextlib.aclosing(quiz_svc.guess_nick_cmd(self, event, arg, asyncio=asyncio)) as results:
            async for item in results:
                yield item

    @filter.command("梗积分")
    async def guess_score_cmd(self, event: AstrMessageEvent, arg: str = ""):
        """看猜梗积分；/梗积分 清除 删自己的记录。"""
        async with contextlib.aclosing(quiz_svc.guess_score_cmd(self, event, arg, asyncio=asyncio)) as results:
            async for item in results:
                yield item

    if _EVENT_ALL is not None:

        @filter.event_message_type(_EVENT_ALL, priority=100)
        async def guess_watch(self, event: AstrMessageEvent):
            await self._guess_on_message(event)

    else:

        async def guess_watch(self, event: AstrMessageEvent):
            await self._guess_on_message(event)

    def _guess_score_delete(self, scope: str, uid: str) -> bool:
        return quiz_svc._guess_score_delete(self, scope, uid)

    # ---------------- 检索存档 ----------------

    @filter.command("梗档案", alias={"梗档案列表"})
    async def archive_cmd(self, event: AstrMessageEvent):
        """/梗档案 [编号|词]；翻页 页码；上传 [按名] 编号或词；删除 [按名] 编号或词；重整 [按名] 编号或词 | 纠错方向。"""
        async with contextlib.aclosing(archive_svc.archive_cmd(
            self, event, asyncio=asyncio, time=time, logger=logger,
            prune_timed_cache=_prune_timed_cache
        )) as results:
            async for item in results:
                yield item

    # ---------------- 2.0：权限指令 ----------------

    @filter.command("梗权限")
    async def perm_cmd(self, event: AstrMessageEvent):
        """管理权限：/梗权限 | /梗权限 管理 管理员|所有人（仅管理员）。"""
        raw = re.sub(r"^/?梗权限\s*", "", (event.message_str or "").strip()).strip()
        scope = self._scope_of(event)
        # 改权限本身永远仅管理员，不受 manage_admin_only 开关影响，防提权。
        try:
            is_admin = bool(event.is_admin())
        except Exception:  # noqa: BLE001
            is_admin = False
        current = "管理员" if self._manage_only(scope) else "所有人"
        where = "本群" if scope else "全局"
        if not raw:
            yield event.plain_result(
                f"{where}管理类指令：仅{current}可用。\n"
                "查看：/梗权限\n"
                "设置：/梗权限 管理 管理员|所有人（仅管理员）"
            )
            return
        parts = raw.split()
        if len(parts) >= 2 and parts[0] in ("管理", "manage"):
            if not is_admin:
                yield event.plain_result("只有管理员能改这个权限。")
                return
            value = parts[1]
            if value in ("管理员", "admin", "仅管理员"):
                flag = True
            elif value in ("所有人", "all", "everyone", "所有人可用"):
                flag = False
            else:
                yield event.plain_result("取值只能是「管理员」或「所有人」。")
                return
            if scope:
                self._set_group_setting(scope, "manage_admin_only", flag)
            else:
                self._set_setting("", "manage_admin_only", flag)
            await self._persist_state()
            logger.info(
                f"[memewiki] 管理权限 → {'管理员' if flag else '所有人'} "
                f"by {self._actor_label(event)} scope={scope or '-'}"
            )
            yield event.plain_result(
                f"已把{where}管理类指令设为：仅{'管理员' if flag else '所有人'}可用。"
            )
            return
        yield event.plain_result("用法：/梗权限 管理 管理员|所有人")

    @filter.command("梗群名")
    async def group_name_cmd(self, event: AstrMessageEvent):
        """给本群设置一个插件读得到的显示名；只认管理员。"""
        scope = self._scope_of(event)
        if not scope:
            yield event.plain_result("群名只能在群里设置。")
            return
        try:
            is_admin = bool(event.is_admin())
        except Exception:  # noqa: BLE001
            is_admin = False
        if not is_admin:
            yield event.plain_result("只有管理员能给本群起名。")
            return
        raw = re.sub(r"^/?梗群名\s*", "", (event.message_str or "").strip()).strip()
        if not raw:
            current = await asyncio.to_thread(self._group_label, scope)
            yield event.plain_result(
                f"本群显示名：{current}\n"
                "设置：/梗群名 <名称>\n"
                "清除：/梗群名 清除"
            )
            return
        if raw in ("清除", "删除", "清空", "reset"):
            await asyncio.to_thread(self._set_group_label, scope, "")
            logger.info(f"[memewiki] 清除群名 by {self._actor_label(event)} scope={scope}")
            yield event.plain_result("已清除本群显示名，面板会显示群号。")
            return
        label = re.sub(r"[\x00-\x1f\x7f]", "", raw).strip()[:32]
        if not label:
            yield event.plain_result("群名不能为空。")
            return
        saved = await asyncio.to_thread(self._set_group_label, scope, label)
        logger.info(f"[memewiki] 设置群名: {saved} by {self._actor_label(event)} scope={scope}")
        yield event.plain_result(f"本群显示名已设为「{saved}」。")

    # ---------------- 词条卡片渲染 ----------------

    def _render_card(self, data: dict) -> Path:
        return render_svc._render_card(self, data, theme=_RENDER_THEME, time=time, logger=logger)

    # ---------------- 确定性兜底：不依赖模型自觉 ----------------

    _ASK_PATTERN = re.compile(
        r"(?:是)?(?:什么梗|啥梗|什么来头|什么来历|什么出处|什么意思|啥意思|怎么用|怎么接|怎么玩|如何用)"
        r"(?:啊|呀|呢|的|啊这是)?[？?。！!~～]*$"
    )
    _BARE_PATTERN = re.compile(r"^[\u4e00-\u9fa5A-Za-z0-9·，,。.！!？?、/+\-_.（）()《》〈〉:：;；…\"'“”‘’\s]{2,12}$")
    # 判断「去标点后是不是一个词」用：标点/空格一律删掉再看长度。
    _BARE_STRIP = re.compile(r"[\s，,。.！!？?、/+\-_.（）()《》〈〉:：;；…\"'“”‘’·]+")
    # 「谁在问、问的是哪个词」：长句里只要前面明确有个词，就算在问梗。
    # 这样「阿一古是什么意思」不必等模型，「什么意思没看懂」也不会被当成问句。
    _ASK_ABOUT = re.compile(
        r"(?P<term>[^\s，,。！!？?、~～]{1,10}?)(?:到底|究竟)?(?:是)?"
        r"(?:什么梗|啥梗|什么意思|啥意思|什么来头|什么来历|什么出处|"
        r"怎么来的|哪儿来的|哪来的|咋来的|谁说的|怎么用|怎么接|怎么火的)"
    )
    _TERM_MISS = {"这", "那", "它", "他", "她", "你", "我", "啥", "什么", "咋", "怎么", "为什么"}
    # 明确在问梗：命中这些词才无条件联网
    _INTENT_WORDS = (
        "什么梗", "啥梗", "梗是啥", "什么来头", "什么来历", "什么出处", "啥意思",
        "什么意思", "黑话", "谐音", "缩写", "怎么来的", "谁说的", "怎么用", "怎么接",
        "啥是", "是啥",
    )
    # 意图词的「包含即放行」不能无限宽：整句口语里带个「什么意思」就绕过闸门，
    # 线上就吃过「什么意思没看懂」白联网 1.2s 的亏。超过这个字数、又没有引号/书名号
    # 把词括起来的，一律降级交给模型层判断（多花 0.65s，但不会白搜）。
    _INTENT_MAX_CHARS = 6
    _QUOTE_CHARS = "「」『』“”\"'《》【】"
    # 明显是闲聊/问状态的整句，别当梗去查（线上高频误报词）
    _CHAT_PHRASES = {
        "我是谁", "错了", "情绪", "接下一句", "你也学一个", "今天看什么", "到底多少了",
        "搜出来了吗",
    }
    # 带这些成分的多半是整句想问句，不是词条
    _SENTENCE_WORDS = re.compile(
        r"怎么样|怎么|多少|为什么|能不能|是不是|什么|了吗|了没|一下|你说|要不要|有没有"
    )
    _STOP_WORDS = {
        "在吗", "在不在", "哈哈", "哈哈哈", "笑死", "好的", "好吧", "晚安", "早安",
        "睡觉", "吃饭", "干嘛", "没事", "收到", "谢谢", "好耶", "草", "典", "乐",
    }
    _WAKE_WORDS = ()
    # 带这些成分的多半是「你/我」开头的整句，不是词条
    _PRONOUN_WORDS = ("自己", "你们", "我们", "他们", "她们", "咱们", "大家", "别人")
    # ---- 闸门（L0-L4 分层规则见 gate.py & lookup_svc.py）-------------------
    # 线上 48 小时实测：441 次预查里 137 次真的联网，其中只有约 31% 是「该查的梗」，
    # 剩下 69% 是「妈妈」「去了」「如何评价华为车系」「速猪是哪八张卡」这类整句/现实
    # 人物/游戏机制 —— 每次白等 1 秒，还可能把不相干的词条当资料塞进上下文。
    # 所以闸门分两层：先用确定性规则砍掉结构上明显不是词的（0 误杀），
    # 剩下的短词才交给一次 LLM 判定；判定期间联网查询已经在跑（投机并发），
    # 说「不查」就直接取消，既保住延迟又不污染上下文。
    _REQ_PATTERN = re.compile(
        r"找.{0,4}本|本子|发个|发我|来点|来个|给我|帮我|点歌|搜一下|搜索|查一下"
        r"|画个|画一|画好|生成|评价|锐评|自测|教你|让你学|学学"
    )
    _WORLD_PATTERN = re.compile(
        r"怎么打|几费|哪八张|多少级|几级|几几年|怎么玩|卡组|机制|战绩|比赛|多少分|赛区"
        r"|怎么过|怎么配|值得抽|抽卡|版本答案|几分"
    )
    _CHAT_EXACT = {
        "666", "6666", "test", "测试", "不是", "是的", "好的", "好吧", "可以", "确定",
        "收到", "谢谢", "晚安", "早安", "嘿嘿", "嘻嘻", "哈哈", "在吗", "在不在", "草",
        # 2026-11 线上实测：这些口语被当成短词送进联网预查，白等一次还写进档案。
        "你好", "您好", "大家好", "晚上好", "早上好", "中午好", "下午好", "晚安", "早安",
        "拜拜", "再见", "谢谢", "谢谢你", "谢谢你啊", "谢谢您", "多谢", "感谢", "辛苦了",
        "求求你了", "求求你惹", "求求你了嘛", "求求你", "求求", "拜托", "拜托了",
        "我认", "我认了", "认了", "嗯嗯", "哦哦", "好的好的", "行行行", "没事没事", "没关系",
    }
    # 只做精确匹配：这些是寒暄/道谢/求人，不是梗；不要用子串规则误伤正常词条。
    _SOCIAL_PHRASES = frozenset(_CHAT_EXACT)
    _DEREF_PATTERN = re.compile(r"^(右边|左边|上面|下面|这个|那个|这里|那里|这是|那是)")
    _SENTQ_PATTERN = re.compile(
        r"怎么样|为什么|是不是|能不能|有没有|要不要|多少|了吗|了没|在哪|什么呀|咋办"
    )
    # 给 LLM 守门人的提示词：显式给出正负例，严格 Fail-Closed 宁可漏判不误查。
    _GATE_PROMPT = (
        "你在给「梗百科」插件把关：判断这条群聊消息里有没有一个「值得查网络梗词典」的具体梗词/黑话。\n"
        "词典只收：网络热梗、贴吧/直播黑话、谐音梗、流行缩写、群友/主播绰号。\n"
        "词典不收：日常问候寒暄、礼貌用语、疑问句/反问句、让机器人做事的祈使句、日常群聊陈述句、"
        "现实新闻/人物/商品、游戏数值打法、指代不清的词、随机测试拼写。\n"
        "正例（lookup=true）：\n"
        '- "哈基米" -> {"term": "哈基米", "lookup": true}\n'
        '- "尊嘟假嘟" -> {"term": "尊嘟假嘟", "lookup": true}\n'
        '- "yyds" -> {"term": "yyds", "lookup": true}\n'
        '- "飞八分钱" -> {"term": "飞八分钱", "lookup": true}\n'
        '- "大水理论" -> {"term": "大水理论", "lookup": true}\n'
        "负例（lookup=false）：\n"
        '- "早呀" / "哈喽" / "略略略" -> {"term": "", "lookup": false}\n'
        '- "谁啊" / "腊肠好不好吃" / "现在看得见吗" -> {"term": "", "lookup": false}\n'
        '- "用语音说一句早上好" / "教我焚决" / "把图发出来" -> {"term": "", "lookup": false}\n'
        '- "奶糖还在蔬之鲜群里呢" / "tedt" -> {"term": "", "lookup": false}\n'
        "宁可漏判不误查：拿不准、或消息是完整日常句子时一律 lookup=false。\n"
        '只输出 JSON：{"term": "要查的词（不查就空）", "lookup": true 或 false}'
    )
    _MISS_TTL = 600
    _HIT_TTL = 600
    # 注意：_miss_cache / _gate_cache / _hit_cache 现在都是 __init__ 里的实例属性。
    # 1.7.3 把它们写成类属性，全进程共用一个 dict，既没有上限也从不清理。

    # 首尾这些字符一律不算词的一部分。过去只在“剥掉唤醒词”那条分支里 strip，
    # 导致同一个词能否命中取决于有没有唤醒词；统一去掉首尾标点。
    _EDGE_CHARS = " \t\r\n，,。.！!？?:：；;、~～…\"'“”‘’「」『』（）()[]【】{}<>《》"

    # 开头的 @提及：1.7.3 用 `^(@\S+\s*)+`，\S+ 是贪婪的，「@小明什么梗」这种没有空格的
    # 写法会把整句都当成昵称吃掉（结果什么都不查）。只认「@ + 名字 + 空白/结尾」。
    _AT_MENTION = re.compile(r"^@[^\s@]{1,24}(?:\s+|$)")

    def _strip_mentions(self, text: str) -> str:
        return lookup_svc._strip_mentions(self, text)

    def _wake_words(self) -> tuple[str, ...]:
        return lookup_svc._wake_words(self)

    def _clean_text(self, text: str) -> str:
        return lookup_svc._clean_text(self, text)

    def _extract_meme_query(self, text: str) -> str | None:
        return lookup_svc._extract_meme_query(self, text)

    def _append_temp(self, req, text: str) -> bool:
        return lookup_svc._append_temp(self, req, text, logger=logger)

    def _inject(self, req, text: str, what: str) -> bool:
        """注入并**检查结果**。

        以前调用方不看返回值，即使 `TextPart` 不可用（AstrBot < 4.13）也会照样打
        「预查命中并注入」，于是日志显示一切正常、模型却什么都没看到。现在失败会
        明说，并且能直接看出是哪一类资料没进去。
        """
        return lookup_svc._inject(self, req, text, what, logger=logger)

    _STYLE_LABELS = {"joke": "接梗优先", "meme": "玩梗优先", "plain": "不懂梗"}

    def _style_of(self, scope: str = '') -> str:
        return lookup_svc._style_of(self, scope)

    @staticmethod
    def _fit_hint(hint: str, limit: int) -> str:
        return lookup_svc._fit_hint(hint, limit)

    def _budget_hint(self, hint: str, remaining: int | None) -> str:
        """按剩余预算裁剪；None = 不限。"""
        return lookup_svc._budget_hint(self, hint, remaining)

    def _guidance_text(self, scope: str = '') -> str:
        """内置使用规则：不依赖用户改人设。"""
        return lookup_svc._guidance_text(self, scope)

    def _miss_hint(self, query: str, scope: str = '') -> str:
        """词库没收录时的兜底提示：让模型用 AstrBot 自带的搜索工具去查。"""
        return lookup_svc._miss_hint(self, query, scope)

    async def _astrbot_search_status(self, event: AstrMessageEvent, query: str) -> tuple[str, str]:
        """执行 AstrBot 网页搜索并区分结果状态（ok / empty / unavailable / error）。"""
        return await lookup_svc._astrbot_search_status(
            self, event, query, asyncio=asyncio, logger=logger, search_clip=SEARCH_CLIP
        )

    async def _astrbot_search(self, event: AstrMessageEvent, query: str) -> str:
        """优先用 AstrBot 自带的搜索（用户在 AstrBot 里配好的那个 provider）。"""
        return await lookup_svc._astrbot_search(
            self, event, query, asyncio=asyncio, logger=logger, search_clip=SEARCH_CLIP
        )

    def _astrbot_search_ready(self) -> tuple[bool, str]:
        """检查 AstrBot 那边有没有配好搜索，返回 (是否可用, 原因)。"""
        return lookup_svc._astrbot_search_ready(self)

    async def _search_fallback_status(self, event: AstrMessageEvent, query: str) -> tuple[str, str]:
        """只用 AstrBot 已配置的搜索，并返回执行状态。"""
        return await lookup_svc._search_fallback_status(self, event, query)

    async def _search_fallback(self, event: AstrMessageEvent, query: str) -> str:
        """只用 AstrBot 已配置的搜索；插件自己不再维护 key。"""
        return await lookup_svc._search_fallback(self, event, query)

    # ---------------- 联网开关 ----------------
    def _load_state(self) -> None:
        return lookup_svc._load_state(self, logger=logger)

    def _save_state(self) -> None:
        return lookup_svc._save_state(self, logger=logger, write_text=_write_text)

    async def _persist_state(self) -> None:
        """P3：事件循环侧持锁序列化快照，工作线程按序号加锁落盘。"""
        try:
            with lookup_svc._state_lock(self):
                seq = lookup_svc._next_state_seq(self)
                payload = json.dumps(self._state, ensure_ascii=False, indent=2)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 保存开关状态失败: {exc}")
            return
        await asyncio.to_thread(
            lookup_svc._write_state_text, self, payload, seq, write_text=_write_text,
            logger=logger
        )

    # ---------------- 4.x 投稿回流（P4） ----------------
    # 设计稿《增补篇》第七节：/梗上传、/梗关键词、/梗别名 上传、/梗投稿。
    # 只写 cnmeme.wiki 的 integration 接口，全部人工审核；插件不做任何自动上架。

    _SUBMIT_LABELS = {
        "queued": "排队中",
        "processing": "处理中",
        "needs_review": "需人工补充",
        "approved": "已通过",
        "rejected": "未通过",
        "failed": "失败",
        "cancelled": "已取消",
        "revoked": "已撤回",
        "done": "解析结束（非发布）",
        "duplicate": "视频重复",
        "blocked": "视频被阻止",
    }

    @staticmethod
    def _parse_expires(value: Any) -> float:
        """expires_at 兼容 ISO 字符串与 epoch 秒；解析失败返回 0。"""
        return contrib_svc._parse_expires(value)

    def _read_credentials(self) -> dict:
        return contrib_svc._read_credentials(self, logger=logger)

    def _write_credentials(self, data: dict) -> None:
        return contrib_svc._write_credentials(self, data, write_text=_write_text)

    def _mark_token_invalid(self, failed_token: str = "") -> None:
        return contrib_svc._mark_token_invalid(self, failed_token, logger=logger)

    def _credential_state(self) -> dict:
        return contrib_svc._credential_state(self, time=time)

    def _contribute_on(self, scope: str = '') -> bool:
        return contrib_svc._contribute_on(self, scope)

    def _contribute_admin(self, event, scope: str = '') -> bool:
        return contrib_svc._contribute_admin(self, event, scope)

    def _require_contrib(self, scope: str = '') -> str:
        return contrib_svc._require_contrib(self, scope, logger=logger)

    # ---- 凭证与站方接口 ----

    def _terms_recycled(self, terms: tuple[str, ...]) -> bool:
        return contrib_svc._terms_recycled(self, terms, logger=logger)

    async def _wiki_request(
        self,
        method: str,
        path: str,
        payload: dict | None = None,
        *,
        params: dict | None = None,
        token: str = '',
        idem: str = '',
        timeout: float = 10.0,
        terms: tuple[str, ...] = (),
        archive_version: tuple[str, str] | None = None,
    ) -> tuple[int, dict]:
        """调站方接口；本地 recycle_blocked 表示请求确定未发出（或 GET 结果已丢弃）。"""
        return await contrib_svc._wiki_request(
            self, method, path, payload, params=params, token=token, idem=idem, timeout=timeout,
            terms=terms, archive_version=archive_version, asyncio=asyncio, logger=logger, ua=UA,
            wiki_origin=WIKI_ORIGIN
        )

    async def _public_lookup(self, title: str) -> tuple[str, dict | None]:
        """站上查重：hit / miss / error。

        404 与「200 但没有精确命中」都算 miss；超时、5xx、网络异常算 error，
        调用方必须放弃上传——宁可让人再发一次，也不赌出一个重复词条。
        """
        return await contrib_svc._public_lookup(self, title, public_memes_path=PUBLIC_MEMES_PATH)

    # ---- 本地投稿库 ----

    def _submissions_conn(self):
        return contrib_svc._submissions_conn(self)

    @staticmethod
    def _init_submissions_schema(conn: sqlite3.Connection) -> None:
        return contrib_svc._init_submissions_schema(conn)

    def _submission_find_idem(self, idem: str) -> dict | None:
        return contrib_svc._submission_find_idem(self, idem)

    def _submission_by_prefix(self, prefix: str) -> list[dict]:
        return contrib_svc._submission_by_prefix(self, prefix)

    def _submission_add(
        self,
        request_id: str,
        idem: str,
        kind: str,
        title: str,
        scope: str,
        status: str,
        entry_slug: str = '',
        source: str = 'command',
        content_md: str = '',
    ) -> None:
        return contrib_svc._submission_add(
            self, request_id, idem, kind, title, scope, status, entry_slug, source, content_md,
            time=time, logger=logger
        )

    def _submission_update(
        self,
        request_id: str,
        status: str,
        entry_slug: str = '',
        review_note: str | None = None,
    ) -> None:
        return contrib_svc._submission_update(
            self, request_id, status, entry_slug, review_note, time=time, logger=logger
        )

    def _submission_recent(self, limit: int = 10) -> list[dict]:
        return contrib_svc._submission_recent(self, limit)

    def _submission_prune_synced(self) -> int:
        """词库更新成功后，只删「已确认进站」的投稿记录。

        上传的梗先在本地留着，等下一次词库更新确认站上已收录再删。
        判据是更新后的 memes 表：
        - `create`：标题已出现在词库 → 收录成功，删记录；
        - `alias` / `keyword`：状态为 approved 且 entry_slug 已在词库 → 删记录。
        其余（排队、待补充、被拒、暂时查不到）一律保留，方便重投和查进度。
        """
        return contrib_svc._submission_prune_synced(self, logger=logger)

    def _quota_add(self, kind: str, uid: str = '') -> None:
        return contrib_svc._quota_add(self, kind, uid, time=time, logger=logger)

    def _quota_count(self, hours: float = 24.0, uid: str = '') -> int:
        return contrib_svc._quota_count(self, hours, uid, time=time)

    def _contrib_quota_block(self, uid: str) -> str:
        """本地 24h 滑动窗口：全站 100/天，超 80 提示；未开「仅管理员」时再限每人。"""
        return contrib_svc._contrib_quota_block(self, uid)

    async def _contrib_create_core(
        self,
        title: str,
        body: str,
        scope: str,
        reason: str,
        quota_uid: str,
        source: str,
        archive_term: str = '',
        version = None,
        tags = None,
        keywords = None,
    ) -> tuple[dict, int]:
        """新词条投稿的共用核心：档案门禁、查重、站方回执只此一份。"""
        return await contrib_svc._contrib_create_core(
            self, title, body, scope, reason, quota_uid, source, archive_term, version, tags,
            keywords, asyncio=asyncio, integration_entry_path=INTEGRATION_ENTRY_PATH
        )

    def _video_prepare(
        self,
        video: str,
        reason: str,
        scope: str,
        uid: str,
    ) -> tuple[dict | None, int | None, str]:
        """持久化一个新幂等操作及其配额；重试原操作不再预占。"""
        return contrib_svc._video_prepare(self, video, reason, scope, uid, time=time)

    def _video_drop_unissued(self, op: dict, quota_rowid: int) -> None:
        """仅回滚由本次调用新建且确定未发出的操作及其对应额度。"""
        return contrib_svc._video_drop_unissued(self, op, quota_rowid)

    def _video_record_receipt(self, op: dict, rid: str, source: str) -> None:
        """接受回执与操作状态在同一事务写入；无受理编号的明确拒绝仅标记操作。"""
        return contrib_svc._video_record_receipt(self, op, rid, source, time=time)

    async def _submit_video(
        self,
        video: str,
        reason: str,
        scope: str,
        uid: str,
        source: str,
    ) -> tuple[dict, int]:
        """一次显式投稿的key/body先落盘；未知受理状态只用原请求重试。"""
        return await contrib_svc._submit_video(
            self, video, reason, scope, uid, source, asyncio=asyncio,
            integration_video_path=INTEGRATION_VIDEO_PATH
        )

    @staticmethod
    def _video_status_note(data: dict) -> str:
        return contrib_svc._video_status_note(data)

    # ---- 解析与纯函数 ----

    @staticmethod
    def _parse_upload(raw: str) -> tuple[str, str]:
        return contrib_svc._parse_upload(raw)

    @staticmethod
    def _validate_contribution(title: str, body: str) -> str:
        return contrib_svc._validate_contribution(title, body)

    @staticmethod
    def _merge_list(existing: list[str], new: list[str], cap: int = 30) -> list[str] | None:
        """read-merge-write：保留站上现有顺序，追加新值去重；满了返回 None。"""
        return contrib_svc._merge_list(existing, new, cap)

    @staticmethod
    def _split_keywords(raw: str) -> list[str]:
        return contrib_svc._split_keywords(raw)

    def _status_label(self, status: str) -> str:
        return contrib_svc._status_label(self, status)

    @staticmethod
    def _short_id(request_id: str) -> str:
        return contrib_svc._short_id(request_id)

    def _alias_pending(self, targets: list[str] | None = None) -> dict[str, list[str]]:
        """待上传的全局别名：upload.state 缺失按 local 算；群别名不上传。"""
        return contrib_svc._alias_pending(self, targets, logger=logger)

    def _slug_of(self, title: str) -> str:
        return contrib_svc._slug_of(self, title)

    #: 联网模式取值（配置项 / 网搜 命令 / 状态文件共用）
    #: auto   = 插件代搜，搜不到再提示模型自己搜（默认，最省心）
    #: plugin = 只插件代搜，搜不到就按「没查到」处理，不提示模型
    #: model  = 插件不代搜，只提示模型自己搜
    #: off    = 完全关闭，既不代搜也不提示
    _SEARCH_MODES = ("auto", "plugin", "model", "off")

    def _search_mode(self) -> str:
        """当前联网模式（聊天里 /网搜 设置的优先，其次配置项）。"""
        mode = str(self._state.get("search_mode") or "").strip().lower()
        if mode in self._SEARCH_MODES:
            return mode
        legacy = self._state.get("search_enabled")
        if isinstance(legacy, bool):
            return "plugin" if legacy else "off"
        raw = str(self._cfg("search_mode") or "").strip().lower()
        if raw in self._SEARCH_MODES:
            return raw
        # 1.5.1 之前没有 search_mode 的老配置：用两个布尔推
        if "search_fallback_enabled" in self.config or "miss_hint_enabled" in self.config:
            fallback = bool(self._cfg("search_fallback_enabled", True))
            hint = bool(self._cfg("miss_hint_enabled", True))
            if fallback and hint:
                return "auto"
            if fallback:
                return "plugin"
            return "model" if hint else "off"
        return "auto"

    @staticmethod
    def _allow_plugin_search(mode: str) -> bool:
        """插件自己调 AstrBot 搜索。"""
        return mode in ("auto", "plugin")

    @staticmethod
    def _allow_model_hint(mode: str) -> bool:
        """注入「让模型自己搜」的提示。"""
        return mode in ("auto", "model")

    async def _set_search_mode(self, mode: str) -> None:
        with lookup_svc._state_lock(self):
            self._state["search_mode"] = mode
            self._state.pop("search_enabled", None)
        # 落盘要 fsync，别在事件循环里同步做；序列化在事件循环侧完成。
        await self._persist_state()

    @filter.command("网搜")
    async def cmd_web_search(self, event: AstrMessageEvent):
        """联网模式：/网搜 on|off|model|状态"""
        # 1.7.3 直接 split()[1]：消息是「@小鲸鱼 网搜 off」时 parts[1] 是「网搜」本身，
        # 于是永远只会回「当前模式」，参数永远不生效。先剥 @提及 / 唤醒词 / 命令词。
        raw = self._clean_text(getattr(event, "message_str", "") or "")
        parts = raw.split()
        if parts and parts[0].lstrip("/").startswith("网搜"):
            parts = parts[1:]
        arg = parts[0].lower() if parts else "状态"
        scope = self._scope_of(event)
        _modes = {
            "auto", "on", "开", "开启", "1", "自动",
            "plugin", "插件", "代搜",
            "model", "模型", "hint",
            "off", "关", "关闭", "0",
        }
        if arg in _modes and not self._may_manage(event, scope):
            yield event.plain_result(self._refuse_manage())
            return
        try:
            max_chars = int(self._cfg("search_max_chars", 10) or 10)
        except (TypeError, ValueError):
            max_chars = 10
        if arg in ("auto", "on", "开", "开启", "1", "自动"):
            await self._set_search_mode("auto")
            logger.info("[memewiki] 联网模式 → auto")
            ready, reason = self._astrbot_search_ready()
            if ready:
                yield event.plain_result(
                    "联网模式：自动（插件先代搜，搜不到再提示模型自己搜）\n"
                    f"AstrBot 搜索服务商：{reason}\n"
                    f"只在消息 ≤{max_chars} 字、或明确问「什么梗」时才查。"
                )
            else:
                yield event.plain_result(
                    "联网模式：自动，但 AstrBot 那边还没配好搜索，实际只能提示模型自己搜。\n"
                    f"原因：{reason}\n"
                    "要插件代搜：AstrBot 控制台 → 配置 → 网页搜索：开启 + 选服务商 + 填 API Key。"
                )
        elif arg in ("plugin", "插件", "代搜"):
            await self._set_search_mode("plugin")
            logger.info("[memewiki] 联网模式 → plugin")
            ready, reason = self._astrbot_search_ready()
            if ready:
                yield event.plain_result(
                    f"联网模式：只插件代搜（{reason}）\n"
                    "插件搜不到就按「没查到」处理，不提示模型自己搜。"
                )
            else:
                yield event.plain_result(
                    "已设为只插件代搜，但 AstrBot 那边还没配好搜索，等于完全不联网。\n"
                    f"原因：{reason}"
                )
        elif arg in ("model", "模型", "hint"):
            await self._set_search_mode("model")
            logger.info("[memewiki] 联网模式 → model")
            yield event.plain_result(
                "联网模式：让模型自己搜\n"
                "插件不代搜，只在查不到时提示模型用它自己的搜索工具；模型没配搜索就等于不联网。"
            )
        elif arg in ("off", "关", "关闭", "0"):
            await self._set_search_mode("off")
            logger.info("[memewiki] 联网模式 → off")
            yield event.plain_result("联网模式：关闭。词库查不到就只说不知道，不联网。")
        else:
            mode = self._search_mode()
            label = {
                "auto": "自动（插件先搜 → 再提示模型）",
                "plugin": "只插件代搜",
                "model": "只提示模型自己搜",
                "off": "关闭",
            }.get(mode, mode)
            ready, reason = self._astrbot_search_ready()
            detail = f"可用（{reason}）" if ready else f"不可用：{reason}"
            yield event.plain_result(
                f"当前联网模式：{label}\n"
                f"AstrBot 搜索：{detail}\n"
                f"触发条件：消息 ≤{max_chars} 字，或明确问「什么梗/啥意思」\n"
                "用法：/网搜 auto（推荐）、/网搜 plugin（只代搜）、"
                "/网搜 model（只提醒模型）、/网搜 off"
            )

    def _search_hint(self, query: str, ref: str) -> str:
        return lookup_svc._search_hint(self, query, ref, search_clip=SEARCH_CLIP)

    def _no_search_hint(self, query: str) -> str:
        """消息太长、不触发联网时的轻提示：别硬解释就行。"""
        return lookup_svc._no_search_hint(self, query)

    def _remember_hit(self, query: str, ref: str, now: float, scope: str = '') -> None:
        """记住这次的搜索结果：10 分钟内同一个词直接复用，不再联网。"""
        return lookup_svc._remember_hit(self, query, ref, now, scope)

    _CAND_ONLINE_MAX = 256
    _FEEDBACK_PENDING_MAX = 256
    _CONTRIB_CONFIRM_MAX = 256
    _PENDING_CONFIRM_MAX = 256
    _REPORT_CACHE_MAX = 32

    def _cache_sweep(self, now: float) -> None:
        """内存缓存的统一清理：先删过期项，仍然超上限就按时间戳淘汰。

        1.7.3 这三张表都没有淘汰机制（`_remember_hit` 里那个 400 上限也只是
        「有过期项才清」），一个活跃群里各种稀奇古怪的词刷上几天就会一直涨。
        """
        return lookup_svc._cache_sweep(self, now, time=time, prune_timed_cache=_prune_timed_cache)

    # ---------------- 联网结果留档（search_archive.db） ----------------
    #
    # 目的：同一个梗在群里会被反复提起（「杂鱼」一周能出现十几次），每次都是
    # 本地没收录 → 联网 → 注入。留档把「搜到过的结果」按词条落到独立数据库里，
    # 下次同一个词直接复用，不联网、不过闸门，也就没有那 1 秒和一大段重复上下文。
    #
    # 为什么单独一个库：`memes.db` 每次同步都是从 wiki 整体重建的（`pack_data.py`
    # 直接覆盖），放那里会被冲掉。这里只存我们自己的检索结果，跟着插件数据走。
    #
    # 两类记录：
    #   status="ok"   —— 搜到过，内容留着复用（默认 90 天，过期后仍可作兜底）
    #   status="miss" —— 搜过但没结果，短期内不再重复搜（默认 3 天，避免误伤新梗）

    def _archive_enabled(self) -> bool:
        return archive_svc._archive_enabled(self)

    @staticmethod
    def _archive_days(value: Any, fallback: float) -> float:
        return archive_svc._archive_days(value, fallback)

    def _archive_ttl(self) -> float:
        return archive_svc._archive_ttl(self)

    def _archive_miss_ttl(self) -> float:
        return archive_svc._archive_miss_ttl(self)

    @staticmethod
    def _sqlite_file_stamp(path: Path) -> tuple | None:
        return archive_svc._sqlite_file_stamp(path)

    def _store_conn(self, path: Path, initialize, *, row_factory = None) -> sqlite3.Connection:
        """WAL 持久化；相同数据库不重复建表，也不为普通 checkpoint 重跑迁移。"""
        return archive_svc._store_conn(self, path, initialize, row_factory=row_factory)

    def _archive_conn(self) -> sqlite3.Connection:
        return archive_svc._archive_conn(self)

    @staticmethod
    def _init_archive_schema(conn: sqlite3.Connection) -> None:
        return archive_svc._init_archive_schema(conn)

    @staticmethod
    def _recycle_key(value: str) -> str:
        return archive_svc._recycle_key(value)

    def _invalidate_recycle_index(self) -> None:
        return archive_svc._invalidate_recycle_index(self)

    def _recycle_keys(self, query: str) -> frozenset[str]:
        return archive_svc._recycle_keys(self, query)

    def _build_recycle_index(self, tables: tuple) -> dict[str, frozenset[str]]:
        return archive_svc._build_recycle_index(self, tables)

    def _recycle_tombstones(self, path: Path) -> frozenset[str]:
        return archive_svc._recycle_tombstones(self, path)

    def _recycled(self, query: str, conn = None) -> bool:
        return archive_svc._recycled(self, query, conn, logger=logger)

    async def _recycled_async(self, query: str) -> bool:
        return await archive_svc._recycled_async(self, query, asyncio=asyncio)

    @contextlib.contextmanager
    def _term_permit(self, *terms: str):
        """仅为本地落盘或正式提交的前置复核持短锁，网络等待不在锁内。"""
        with archive_svc._term_permit(
            self, *terms, logger=logger
        ) as _ctx:
            yield _ctx

    async def _external_for_term(self, query: str, factory, default = None):
        return await archive_svc._external_for_term(self, query, factory, default, asyncio=asyncio)

    def _archive_delete(
        self,
        selectors: list[str],
        by_name: bool = False,
        request_id: str = '',
    ) -> list[str]:
        return archive_svc._archive_delete(self, selectors, by_name, request_id, time=time)

    def _cancel_recycled_requests(self, keys: set[str]) -> None:
        return archive_svc._cancel_recycled_requests(self, keys)

    def _archive_item(self, selector: str, *, by_name: bool) -> tuple[dict, dict | None]:
        return archive_svc._archive_item(self, selector, by_name=by_name)

    def _archive_material(self, term: str, conn = None) -> dict | None:
        return archive_svc._archive_material(self, term, conn)

    @staticmethod
    def _archive_tags_value(raw) -> list:
        """把 tags_json 文本还原成列表；脏数据当空，一行坏数据不该挡住整轮整理。"""
        return archive_svc._archive_tags_value(raw)

    @staticmethod
    def _catalog_complete(total, names) -> bool:
        """目录是否是完整全集：官方接口单次最多约 1000 条且没有 offset，count 更大就是被截断了。"""
        return archive_svc._catalog_complete(total, names)

    @classmethod
    def _catalog_state(cls, catalog) -> dict:
        """把 _tag_catalog() 的结果压成标签合并用的可信度快照。

        ok=本轮确实取到了目录；complete=目录是完整全集，而不是被接口窗口截断的一页。
        """
        return archive_svc._catalog_state(catalog)

    @classmethod
    def _archive_effective_tags(cls, current, produced, catalog = None) -> list:
        """决定这次落库写哪组分类标签：只有可信目录里命中规范名才替换，否则沿用原值。

        目录缺失、取不到，或只取到被接口窗口截断的一页时一律保原：材料逐字有据也不够，
        那正是「目录没取到却按材料自造分类」的来源。原档案本来没有标签就没有可保的，
        本轮结果直接用；目录完整可信、只是没有能对上的规范名时，允许按材料自造一次，
        但不留任何白名单——下一轮仍要重新对目录。
        """
        return archive_svc._archive_effective_tags(current, produced, catalog)

    def _archive_commit(
        self,
        term: str,
        hint: str,
        version: str,
        source: str = 'manual',
        *,
        tags = None,
        keywords = None,
        guard = None,
    ) -> bool:
        """按版本 CAS 落库：tags/keywords 传 None 表示沿用当前值（手工清空传显式 []）。"""
        return archive_svc._archive_commit(
            self, term, hint, version, source, tags=tags, keywords=keywords, guard=guard,
            time=time
        )

    def _archive_summary_commit(
        self,
        term: str,
        summary: str,
        material: dict,
        *,
        guard = None,
    ) -> bool:
        """落库 LLM 整理结果：正文与关键词按模型输出，分类标签按「有据才替换」合并。"""
        return archive_svc._archive_summary_commit(self, term, summary, material, guard=guard)

    def _live_archive_material(self, term: str) -> dict | None:
        return archive_svc._live_archive_material(self, term)

    async def _archive_preview(
        self,
        term: str,
        direction: str,
        version: str = '',
        draft: str | None = None,
    ) -> dict | None:
        return await archive_svc._archive_preview(
            self, term, direction, version, draft, asyncio=asyncio
        )

    async def _archive_rewrite(self, term: str, prompt: str, guard = None) -> bool:
        """单条「预览 + CAS 落库」；guard 是被取消时用来挡住迟到写入的闸门。"""
        return await archive_svc._archive_rewrite(self, term, prompt, guard, asyncio=asyncio)

    def _archive_correction_prompt(
        self,
        term: str,
        material: dict,
        direction: str,
        draft: str,
        sources: list | None = None,
        catalog: dict | None = None,
    ) -> str:
        return archive_svc._archive_correction_prompt(
            self, term, material, direction, draft, sources, catalog
        )

    def _archive_save_material(self, term: str, raw: str, source: str) -> None:
        return archive_svc._archive_save_material(self, term, raw, source)

    def _archive_term_key(self, query: str) -> str:
        return archive_svc._archive_term_key(self, query)

    def _archive_get(self, query: str, max_age: float | None = None) -> dict | None:
        """按词取留档；max_age 为 None 表示不管多旧都要（过期判断交给调用方）。"""
        return archive_svc._archive_get(self, query, max_age, time=time, logger=logger)

    _ARCHIVE_JUNK = re.compile(
        r"股票|证券|代码|涨|跌|基金|财报|营收|上市|IPO|新闻|记者|报道|有限公司|集团|"
        r"Inc\.|Corp|Ltd\.|股份|市值|融资|招股"
    )

    @classmethod
    def _archive_hint_usable(cls, query: str, hint: str) -> bool:
        """联网结果值不值得存进档案。

        线上踩过：搜「fw」拿到「Flow Capital Corp. will Change its Ticker」，
        搜「dc大窑50」拿到基建新闻——存进去之后每次都被当词条注入，模型就开始
        胡说。判据很土但有效：必须真的包含这个词，且不能是股市/新闻腔。
        """
        return archive_svc._archive_hint_usable(cls, query, hint)

    def _archive_put(
        self,
        query: str,
        hint: str,
        source: str,
        status: str = 'ok',
        *,
        raw_hint: str | None = None,
        original_source: str = '',
    ) -> bool:
        return archive_svc._archive_put(
            self, query, hint, source, status, raw_hint=raw_hint,
            original_source=original_source, time=time, logger=logger, search_clip=SEARCH_CLIP
        )

    def _schedule_search_summary(self, query: str, ref: str, scope: str) -> None:
        """后台把联网搜索结果整理成来源+用法，不阻塞当前回复。"""
        return archive_svc._schedule_search_summary(self, query, ref, scope, asyncio=asyncio)

    # ---------------- 站方分类标签目录（只读、可缓存、失败不改变标签） ----------------

    def _tag_catalog_path(self) -> Path | None:
        """分类目录缓存文件；实例没有数据目录时返回 None（不读也不写缓存）。

        目录只是增强信息：拿不到数据目录不该让整理失败，只是这一轮少一层本地缓存。
        """
        return archive_svc._tag_catalog_path(self)

    async def _tag_catalog(self) -> dict:
        """取站方分类目录：内存 → 本地缓存 → 官方公开接口。

        返回 {"names": [...], "table": {规范名: 站方原名}, "ok": bool, "note": str}。
        取不到时 ok=False、names 为空、note 说明原因；调用方据此保留模型原标签并向用户
        提示，绝不把「取不到目录」当成「站方没有这个标签」而静默改成自造标签。
        单次响应最多约 1000 条且没有 offset，所以未命中只代表「本页目录里没有」。
        """
        return await archive_svc._tag_catalog(
            self, asyncio=asyncio, time=time, wiki_origin=WIKI_ORIGIN
        )

    # 提示词里展示的分类名是「本次取到的目录」的子集：后端接受规则与提示必须同源，
    # 不能让模型以为清单外的分类都等于站方没有。
    CATALOG_PROMPT_NAMES = 80
    CATALOG_PROMPT_CHARS = 800

    @classmethod
    def _catalog_prompt_block(cls, catalog: dict | None) -> str:
        """把「本次取到的分类目录快照」写进提示词；拿不到时明说不可用。

        只描述这一份快照：目录是 head 子集（官方接口单次最多约 1000 条且没有 offset），
        所以未命中只说明「本页目录里没有」，不能据此判断站方没有同类分类而随手自造。
        """
        return archive_svc._catalog_prompt_block(cls, catalog)

    @staticmethod
    def _summary_format_rules() -> str:
        return archive_svc._summary_format_rules()

    def _summary_prompt(
        self,
        query: str,
        ref: str,
        instructions: str = '',
        catalog: dict | None = None,
    ) -> str:
        """联网档案摘要的提示词：按站方词条的 Markdown 结构输出。"""
        return archive_svc._summary_prompt(self, query, ref, instructions, catalog)

    async def _summarize_search(
        self,
        query: str,
        ref: str,
        instructions: str = '',
        correction: dict | None = None,
    ) -> str:
        """用当前 provider 把搜索结果压成 Markdown 的「## 来源 / ## 用法」；失败返回空串。"""
        return await archive_svc._summarize_search(
            self, query, ref, instructions, correction, asyncio=asyncio, logger=logger
        )

    async def _archive_search_summary(self, query: str, ref: str, scope: str) -> None:
        return await archive_svc._archive_search_summary(
            self, query, ref, scope, asyncio=asyncio, logger=logger, search_clip=SEARCH_CLIP
        )

    def _archive_touch(self, query: str) -> None:
        """记一次复用（只加计数，不动 updated_at，免得「多少天前」越用越新）。"""
        return archive_svc._archive_touch(self, query)

    def _archive_stats(self) -> dict:
        return archive_svc._archive_stats(self, logger=logger)

    def _archive_miss_top(self, limit: int = 5) -> list[dict]:
        """仪表盘用：查得最多、还没收录的词。人工忽略的到期前不出现。"""
        return archive_svc._archive_miss_top(self, limit, time=time, logger=logger)

    def _archive_clear(self) -> int:
        return archive_svc._archive_clear(self, logger=logger)

    def _archive_hint(
        self,
        query: str,
        hint: str,
        age: float,
        source: str,
        stale: bool = False,
    ) -> str:
        """把留档包成注入块。措辞跟「联网结果」区分开：这是存下来的，不是刚搜的。"""
        return archive_svc._archive_hint(self, query, hint, age, source, stale)

    # ---------------- 2.0：年度报告 ----------------

    def _annual_data(self, scope: str, year: int) -> dict:
        return community_svc._annual_data(self, scope, year, logger=logger)

    def _annual_summary(self, scope: str, year: int, data: dict | None = None) -> str:
        return community_svc._annual_summary(self, scope, year, data)

    def _report_cache_seconds(self) -> int:
        return community_svc._report_cache_seconds(self)

    def _render_annual_report(self, scope: str, year: int) -> Path:
        return render_svc._render_annual_report(
            self, scope, year, theme=_RENDER_THEME, time=time, logger=logger,
            prune_timed_cache=_prune_timed_cache,
        )

    # ---------------- 2.0：community.db / 屏蔽梗 ----------------

    def _community(self):
        """community.db 的短连接：榜单、指标、群档案、同步日志都放这里。

        和 memes.db 分开：词库每次同步会整体重建，群数据不能被一起冲掉。
        调用方用完必须 close()；Windows 上不缓存常驻句柄。
        """
        return community_svc._community(self)

    @staticmethod
    def _init_community_schema(conn: sqlite3.Connection) -> None:
        return community_svc._init_community_schema(conn)

    def _is_blocked(self, term: str, scope: str = '') -> bool:
        """屏蔽功能已在 2026-11-08 移除，保留空实现给旧调用点。"""
        return community_svc._is_blocked(self, term, scope)

    # ---------------- 2.0：群活跃度 / 梗榜 / 指标 ----------------

    def _ranking_on(self, scope: str = '') -> bool:
        """群覆盖 → 全局覆盖 → 配置；面板的榜单开关写 settings.json。"""
        return community_svc._ranking_on(self, scope)

    def _note_group_seen(self, scope: str, event) -> None:
        """只记「这个群还活着」的计数，不记发送者/原文；由 5 秒刷盘统一落库。"""
        return community_svc._note_group_seen(self, scope, event, time=time)

    def _trie_terms_for(self, scope: str) -> tuple[_TermTrie, _TermTrie | None]:
        """建全局树与该群小树；只读内存，调用方放进 to_thread。

        梗榜只认 memes.wiki 的词条标题（别名归一到标题）：群黑话、全局黑话
        和联网补录都不进树。单个数字/字母也进树，但是否计数由
        `_buffer_ranking` 再判一次——只有整条消息就是它时才算（见 `_is_single_alnum`）。
        """
        return community_svc._trie_terms_for(self, scope, term_trie=_TermTrie)

    async def _build_trie(self, scope: str) -> None:
        return await community_svc._build_trie(self, scope, asyncio=asyncio, logger=logger)

    def _trie_snapshot(self, scope: str) -> tuple[_TermTrie | None, _TermTrie | None]:
        return community_svc._trie_snapshot(self, scope, asyncio=asyncio)

    @staticmethod
    def _ranking_term_allowed(term: str) -> bool:
        return community_svc._ranking_term_allowed(term)

    @staticmethod
    def _message_text(event) -> str:
        """只读取真实 Plain 消息，不拼接 At/Reply/发送者等元数据。"""
        return community_svc._message_text(event)

    @staticmethod
    def _ranking_message_text(event) -> str:
        """梗榜只信 OneBot 原始群消息的顶层正文，缺失/损坏时不回退。"""
        return community_svc._ranking_message_text(event)

    def _ranking_lock(self):
        return community_svc._ranking_lock(self)

    def _ranking_db_lock(self):
        return community_svc._ranking_db_lock(self)

    def _ranking_delete(self, scope: str, term: str = '') -> int:
        return community_svc._ranking_delete(self, scope, term)

    async def _api_ranking_delete(self):
        return await webui_svc._api_ranking_delete(
            self, asyncio=asyncio, time=time, request=request, jsonify=jsonify,
            json_body=_json_body, prune_timed_cache=_prune_timed_cache, valid_scope=_valid_scope
        )

    def _buffer_ranking(self, scope: str, text: str) -> None:
        """纯内存计数；首次使用词典树时后台建树，本条消息先不计。"""
        return community_svc._buffer_ranking(
            self, scope, text, asyncio=asyncio, day_str=_day_str,
            is_single_alnum=_is_single_alnum, ranking_skip_terms=_RANKING_SKIP_TERMS
        )

    def _metric(self, key: str, value: int = 1) -> None:
        """指标只加内存；由 _flush_stats 统一写 metric_daily。"""
        return community_svc._metric(self, key, value, day_str=_day_str)

    def _flush_stats_blocking(self) -> None:
        return community_svc._flush_stats_blocking(self)

    def _flush_stats_locked(self) -> None:
        return community_svc._flush_stats_locked(self, time=time, logger=logger)

    async def _flush_stats(self) -> None:
        return await community_svc._flush_stats(self, asyncio=asyncio, logger=logger)

    async def _stats_loop(self) -> None:
        return await community_svc._stats_loop(self, asyncio=asyncio, logger=logger)

    def _cleanup_all(self) -> None:
        return community_svc._cleanup_all(self)

    def _cleanup_community(self, keep_days: int = 400) -> None:
        return community_svc._cleanup_community(
            self, keep_days, time=time, logger=logger, day_str=_day_str
        )

    def _ranking_rows(self, scope: str, days: int) -> tuple[list[dict], int, int]:
        """返回 (Top 行, 总捕捉次数, 涉及词数)；days<=0 表示全部。"""
        return community_svc._ranking_rows(
            self, scope, days, time=time, day_str=_day_str,
            ranking_skip_terms=_RANKING_SKIP_TERMS
        )

    @filter.command("梗榜")
    async def rank_cmd(self, event: AstrMessageEvent):
        async with contextlib.aclosing(community_svc.rank_cmd(
            self, event, asyncio=asyncio, time=time, prune_timed_cache=_prune_timed_cache
        )) as results:
            async for item in results:
                yield item

    @filter.command("梗风格")
    async def style_cmd(self, event: AstrMessageEvent):
        scope = self._scope_of(event)
        if not scope:
            yield event.plain_result("这个设置请在群里用；私聊里不写全局覆盖。")
            return
        raw = re.sub(r"^/?梗风格\s*", "", (event.message_str or "").strip()).strip()
        current = self._style_of(scope)
        if not raw:
            yield event.plain_result(
                f"本群当前接梗风格：{self._STYLE_LABELS[current]}（{current}）\n"
                "切换：/梗风格 接梗|玩梗|不懂"
            )
            return
        mapping = {"接梗": "joke", "玩梗": "meme", "不懂": "plain"}
        target = mapping.get(raw)
        if not target:
            yield event.plain_result("用法：/梗风格（查看）或 /梗风格 接梗|玩梗|不懂")
            return
        if not self._may_manage(event, scope):
            yield event.plain_result(self._refuse_manage())
            return
        self._set_group_setting(scope, "reply_style", target)
        await self._persist_state()
        yield event.plain_result(
            f"已把本群接梗风格改成「{self._STYLE_LABELS[target]}」。"
            + self._actor_suffix(event, scope)
        )

    def _want_image(self) -> bool:
        mode = str(self._cfg("reply_mode", "image") or "image").strip().lower()
        return mode.startswith("image") or mode.startswith("图片")

    @staticmethod
    def _spec_to_text(spec: dict) -> str:
        """把卡片 spec 转成纯文字：图片模式失败时兜底，text 模式也用它。"""
        return render_svc._spec_to_text(spec)

    def _render_doc(self, kind: str, spec: dict) -> Path:
        """通用列表/说明卡片。命令输出尽量只维护一份 spec。"""
        return render_svc._render_doc(self, kind, spec, theme=_RENDER_THEME, time=time, logger=logger)

    def _render_doc_columns(self, kind: str, spec: dict) -> Path:
        """两列说明卡片：按 section 分组，顺序切成左右两栏，两栏尽量等高。"""
        return render_svc._render_doc_columns(
            self, kind, spec, theme=_RENDER_THEME, time=time, logger=logger,
        )

    async def _rich(self, event: AstrMessageEvent, spec: dict, text: str, kind: str):
        """只读列表/统计的统一出口：image 模式发图，其余发文字；渲染失败回退文字。"""
        async with contextlib.aclosing(render_svc._rich(
            self, event, spec, text, kind, asyncio=asyncio, logger=logger,
        )) as results:
            async for item in results:
                yield item

    def _help_spec(self) -> dict:
        return render_svc._help_spec(_HELP_SECTIONS)

    @filter.command("梗百科帮助")
    async def help_cmd(self, event: AstrMessageEvent):
        spec = self._help_spec()
        async for item in self._rich(event, spec, self._spec_to_text(spec), "help"):
            yield item

    @filter.command("梗帮助")
    async def help_cmd_short(self, event: AstrMessageEvent):
        spec = self._help_spec()
        async for item in self._rich(event, spec, self._spec_to_text(spec), "help"):
            yield item

    @filter.command("梗年报")
    async def annual_cmd(self, event: AstrMessageEvent):
        async with contextlib.aclosing(community_svc.annual_cmd(
            self, event, asyncio=asyncio, time=time, logger=logger
        )) as results:
            async for item in results:
                yield item

    @staticmethod
    def _is_self(event) -> bool:
        try:
            return str(event.get_sender_id()) == str(event.get_self_id())
        except Exception:  # noqa: BLE001
            return False

    async def _watch_group_message(self, event) -> None:
        """群消息旁路：只做内存操作；建树/落库都在后台任务里。"""
        return await community_svc._watch_group_message(self, event, logger=logger)

    if _EVENT_ALL is not None:

        @filter.event_message_type(_EVENT_ALL)
        async def watch_group_message(self, event: AstrMessageEvent):
            await self._watch_group_message(event)

    else:

        async def watch_group_message(self, event: AstrMessageEvent):
            # 老 AstrBot 没有 EventMessageType.ALL：只能从 prefetch/指令里补计数。
            await self._watch_group_message(event)

    def _normalize_query(self, query: str) -> str:
        """把「杂鱼杂鱼」「666666」「已取餐已取餐」这类重复折叠成基词，便于命中缓存。

        折叠前先查库：库里有原词（`BanBanBan`、`OIOIOI`、`你好你好你好`）就别折，
        否则会把一个真标题折成半个词，甚至折到别的词条上（线上踩过 `OIOIOI`→`OI`）。
        """
        return lookup_svc._normalize_query(self, query)

    def _asked_term(self, text: str) -> str:
        """「阿一古是什么意思」→「阿一古」；抠不出具体词就说明不是在问某个梗。"""
        return lookup_svc._asked_term(self, text)

    def _worth_search(
        self, raw: str, query: str, candidates: list[str] | None = None
    ) -> bool | None:
        """本地词库没收录时，判断这条查询值不值得联网查（5 层闸门）。"""
        return lookup_svc._worth_search(self, raw, query, candidates=candidates)

    def _gate_mode(self) -> str:
        return lookup_svc._gate_mode(self)

    def _gate_timeout(self) -> float:
        return lookup_svc._gate_timeout(self)

    def _pick_gate_providers(self) -> list[tuple[str, Any]]:
        """解析模型候选链：首选(gate_provider_id) → 备用(fallback_provider_id) → 默认主模型。"""
        return lookup_svc._pick_gate_providers(self, logger=logger)

    def _pick_gate_provider(self):
        """守门人用哪个 provider：配了 gate_provider_id 就用它，否则回退备用或当前对话模型。"""
        return lookup_svc._pick_gate_provider(self, logger=logger)

    async def _gate_llm(
        self,
        raw: str,
        query: str,
        candidates: list[str] | None = None,
        scope: str = '',
    ) -> tuple[bool | None, str]:
        """LLM 守门人：这条消息值不值得查梗。

        返回 `(allow, term)`；`allow is None` 表示没判定（模式关闭/无 provider/超时/出错）。
        `candidates` 非空时把它们写进同一句 prompt，让模型能认出
        「消息其实是某个长标题的前半截」——不额外发请求，只是多几行字。
        """
        return await lookup_svc._gate_llm(
            self, raw, query, candidates, scope, asyncio=asyncio, time=time, logger=logger
        )

    def _local_term_block(self, *texts: str, scope: str = '') -> str:
        """群内黑话/群梗兜底：闸门想拦，但本地其实认识这个词，就别拦。

        检查两处：`user_terms`（/黑话 记的）和 `slang`（随插件带的群梗表）。
        线上教训：「猛攻区」是群内术语，模型判成「不查」，白丢一次真梗；
        只要有人把它记进黑话表，这里就能兜住，不用改代码。
        """
        return lookup_svc._local_term_block(self, *texts, scope=scope)

    def _inject_deadline(self) -> float:
        """预查多久之内还有意义。超时的注入没用（回复早发出去了），还会污染上下文。"""
        return lookup_svc._inject_deadline(self)

    def _related_titles(self, tags: list, exclude: str, scope: str = '') -> list[str]:
        """meme 风格：从标签里找最多 2 个其它标题，只给标题省预算。"""
        return lookup_svc._related_titles(self, tags, exclude, scope)

    async def _lookup_fast(self, query: str, scope: str = '', lite: bool = False) -> str:
        """只查本地：群内梗 / 自定义黑话 / 别名 / 内置词典。毫秒级，不联网。"""
        return await lookup_svc._lookup_fast(self, query, scope, lite, asyncio=asyncio)

    def _dict_hint(self, query: str, text: str, scope: str = '') -> str:
        return lookup_svc._dict_hint(self, query, text, scope)

    @filter.on_llm_request()
    async def prefetch_meme(self, event: AstrMessageEvent, req):
        """消息像梗查询时，先查好注入上下文，避免模型硬猜；同时注入内置用法。"""
        try:
            scope = self._scope_of(event)
            self._metric("prefetch.total")
            # 猜梗局内及判分中不注入、不查梗，公布前保密。
            if (getattr(self, "_guess", {}).get(scope)
                    or scope in getattr(self, "_guess_judging", set())):
                return
            raw = self._message_text(event)
            # ① 标题直通旁路：整句（或去掉 @/唤醒词后）正好是库里的标题就直接查，
            #    不再过形状判断。线上 702/6683 条标题因为太长/带标点/带空格被
            #    _extract_meme_query 挡在外面（「16加8减肥法（曲解版）」「.jpg」
            #    「Hey, you!」），一次主键查询就能修掉。
            def local_query():
                for cand in ((raw or "").strip(), self._clean_text(raw)):
                    if cand and self._title_exists(cand):
                        return cand, cand
                return "", self._extract_meme_query(raw)

            direct, query = await asyncio.to_thread(local_query)
            style = self._style_of(scope)
            # plain（不懂梗）：只有整句正好是标题、或明确在问梗时才查；闲聊不注入。
            if style == "plain" and not (direct or self._asked_term(raw)):
                self._metric("prefetch.plain_skip")
                logger.info(f"[memewiki] 不懂梗模式，跳过预查: {raw[:40]!r}")
                return
            guidance_len = 0
            if self._cfg("inject_guidance", True):
                guidance = self._guidance_text(scope)
                if self._append_temp(req, guidance):
                    guidance_len = len(guidance)
                    logger.info("[memewiki] 已注入内置用法说明")
            if not query:
                # 原来这里是 debug，线上根本看不见，导致「为什么没触发」无从排查。
                logger.info(
                    f"[memewiki] 不预查：{raw[:40]!r}（{self._extract_reason(raw)}）"
                )
                return
            # 直通命中时别折叠：它已经是完整标题（「BanBanBan」「OIOIOI」不是重复打字）。
            query = direct or await asyncio.to_thread(self._normalize_query, query)
            mode = self._search_mode()
            now = time.time()
            self._cache_sweep(now)
            try:
                budget = int(self._cfg("inject_budget_chars", 1200) or 0)
            except (TypeError, ValueError):
                budget = 1200
            remaining: int | None = None if budget <= 0 else max(0, budget - guidance_len)

            # ① 先查本地（群内梗 / 黑话 / 内置词典）：毫秒级，命中就注入，
            #    不管联网开关是什么——这些数据本来就在磁盘上，不花钱。
            t_fast = time.time()
            fast_text = await self._lookup_fast(
                query, scope=scope, lite=(remaining is not None and remaining < 400)
            )
            fast_ms = (time.time() - t_fast) * 1000
            if fast_text:
                hint = self._budget_hint(
                    self._dict_hint(query, fast_text, scope=scope), remaining
                )
                if hint and self._inject(req, hint, f"本地命中 {query}"):
                    self._metric("prefetch.local")
                    self._metric("inject.chars", len(hint))
                    logger.info(
                        f"[memewiki] 预查命中并注入: {query}"
                        f" ({len(hint)} 字, 本地 {fast_ms:.0f}ms)"
                    )
                return

            if await self._recycled_async(query):
                return

            # ①.5 检索存档：这个词以前联网查过，结果还留着 → 直接复用。
            #     不过闸门（不需要判断还要不要查，因为已经不花钱了）、不联网。
            if self._archive_enabled():
                arch = await asyncio.to_thread(self._archive_get, query, self._archive_ttl())
                if arch and arch["status"] == "ok" and arch["hint"]:
                    await asyncio.to_thread(self._archive_touch, query)
                    hint = self._budget_hint(
                        self._archive_hint(query, arch["hint"], arch["age"], arch["source"]),
                        remaining,
                    )
                    if not hint:
                        return
                    injected = self._inject(req, hint, f"存档命中 {query}")
                    if not injected:
                        return
                    self._metric("prefetch.archive")
                    self._metric("inject.chars", len(hint))
                    logger.info(
                        f"[memewiki] 档案命中，跳过联网: {query}"
                        f"（{arch['age'] / 86400:.0f} 天前，{len(hint)} 字，"
                        f"第 {arch['hits'] + 1} 次复用）"
                    )
                    return

            # ② 本地没收录：先过 5 层闸门（先判后搜 + Fail-Closed，严禁判定前投机写 miss）。
            # ②.5 前缀候选（「妈妈」→「妈妈契约」）：提供给 L3 加分与 L4 守门人；
            #      守门人挑中哪条就直接用本地词条。
            cands = [] if direct else await asyncio.to_thread(self._prefix_candidates, query, scope=scope)
            verdict = self._worth_search(raw, query, candidates=cands)
            if verdict is False:
                local = self._local_term_block(query, raw, scope=scope)
                if local:
                    hint = self._budget_hint(
                        self._dict_hint(query, local, scope=scope), remaining
                    )
                    if hint and self._inject(req, hint, f"黑话兜底 {query}"):
                        logger.info(f"[memewiki] 闸门想拦，但本地有这个词，直接用: {query}")
                    return
                self._miss_cache[(scope, query)] = now + self._MISS_TTL
                self._metric("prefetch.gate_blocked")
                logger.info(
                    f"[memewiki] 闸门拦下（规则），跳过联网: {query}（{len(raw)} 字）"
                )
                return
            if verdict is True or self._gate_mode() != "llm":
                hint = await self._network_stage(event, query, mode, now, scope=scope)
            else:
                allow, gate_term = await self._gate_llm(raw, query, cands or None, scope=scope)
                # 守门人从候选里挑了一条：说明「妈妈」指的是「妈妈契约」，直接注入。
                if allow is True and gate_term and gate_term in cands:
                    picked = await self._lookup_fast(gate_term, scope=scope)
                    if picked:
                        hint = self._budget_hint(
                            self._dict_hint(gate_term, picked, scope=scope), remaining
                        )
                        if hint and self._inject(req, hint, f"候选中选 {gate_term}"):
                            logger.info(
                                f"[memewiki] 守门人从候选里选了「{gate_term}」: {query}"
                            )
                            return
                    hint = ""
                elif allow is True:
                    target = (
                        gate_term
                        if (gate_term and 2 <= len(gate_term) <= 12 and not re.search(r"[\s，。！？]", gate_term))
                        else query
                    )
                    hint = await self._network_stage(event, target, mode, now, scope=scope)
                else:
                    local = self._local_term_block(query, raw, scope=scope)
                    if local:
                        hint = self._budget_hint(
                            self._dict_hint(query, local, scope=scope), remaining
                        )
                        if hint and self._inject(req, hint, f"黑话兜底 {query}"):
                            logger.info(
                                f"[memewiki] 闸门想拦，但本地有这个词，直接用: {query}"
                            )
                        return
                    if allow is False:
                        self._miss_cache[(scope, query)] = now + self._MISS_TTL
                    self._metric("prefetch.gate_blocked")
                    logger.info(
                        f"[memewiki] 闸门拦下（{'LLM' if allow is False else 'LLM Fail-Closed'}），未联网: {query}"
                    )
                    return
            if hint:
                # 过期注入直接丢：线上见过「预查」卡 22 秒才返回，那时回复早就发出去了，
                # 慢一步塞进去的资料不但没用，还会占着上下文骗模型。
                spent = time.time() - now
                deadline = self._inject_deadline()
                if deadline and spent > deadline:
                    logger.info(
                        f"[memewiki] 预查耗时 {spent:.1f}s 超过 {deadline:.0f}s，丢弃过期注入: {query}"
                    )
                    return
                hint = self._budget_hint(hint, remaining)
                if not hint:
                    return
                if self._inject(req, hint, f"联网结果 {query}"):
                    self._metric("inject.chars", len(hint))
                    logger.info(f"[memewiki] 注入上下文: {query}（{len(hint)} 字）")
                else:
                    logger.warning(f"[memewiki] 注入了但没进去，模型看不到「{query}」的资料")
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 预查异常: {exc}")

    async def _network_stage(
        self,
        event: AstrMessageEvent,
        query: str,
        mode: str,
        now: float,
        scope: str = '',
    ) -> str:
        """本地没收录时走一趟联网，返回要注入的文本（"" = 不注入）。

        命中就返回词条注入块；没命中按模式返回「可以自己搜」的提示或 ""。
        这个协程可能被闸门取消，所以**不要在这里写 req**，只返回文本。
        """
        return await lookup_svc._network_stage(
            self, event, query, mode, now, scope, asyncio=asyncio, time=time, logger=logger,
            fast_timeout=FAST_TIMEOUT, miss_sentinel=MISS_SENTINEL
        )
