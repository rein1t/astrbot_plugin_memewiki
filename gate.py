"""新版 5 层分层闸门（纯函数，无网络与持久化）。

层级设计：
- L0：规范化、显式问梗与已知梗模板强白名单直通；
- L1：长度与基础噪音（单字、超长整段、纯标点、URL、无效纯数字、测试拼写）；
- L2：规则硬拦截（问候/礼貌/拟声、明显问句、祈使/指令、现实事实/指代、日常群聊陈述）；
- L3：候选词长度与结构评分分流（高分直通、低分直拒、灰区进 L4）；
- L4：由 lookup_svc._gate_llm + prefetch_meme 负责（先判后搜 + Fail-Closed）。
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Callable, Sequence


@dataclass(frozen=True)
class GateDecision:
    action: str  # "allow" | "reject" | "llm"
    term: str
    reason: str
    score: int = 0
    layer: str = "L0"


EDGE_CHARS = " \t\r\n，,。.！!？?:：；;、~～…\"'“”‘’「」『』（）()[]【】{}<>《》·"

_AT_MENTION_RE = re.compile(r"^@[^\s@]{1,24}(?:\s+|$)")
_URL_RE = re.compile(r"https?://|www\.|[a-z0-9-]+\.(?:com|cn|net|org|io|tv|wiki|me|cc)\b", re.I)

_ASK_ABOUT_RE = re.compile(
    r"(?P<term>[^\s，,。！!？?、~～]{1,10}?)(?:到底|究竟)?(?:是)?"
    r"(?:什么梗|啥梗|什么意思|啥意思|什么来头|什么来历|什么出处|"
    r"怎么来的|哪儿来的|哪来的|咋来的|谁说的|怎么接|怎么火的)"
)
_ASK_SUFFIX_RE = re.compile(
    r"(?:到底|究竟)?(?:是)?(?:什么梗|啥梗|梗是啥|什么来头|什么来历|什么出处|什么意思|啥意思|怎么来的|谁说的|怎么接)"
    r"(?:啊|呀|呢|的|啊这是)?[？?。！!~～]*$"
)
_TERM_NON_TARGET = frozenset({
    "这", "那", "它", "他", "她", "你", "我", "啥", "什么", "咋", "怎么", "为什么",
    "这个", "那个", "这句话", "那句话", "上面", "刚才", "下文", "前面", "所以", "所以说",
    "到底", "究竟", "于是", "然后",
})
_NON_TARGET_PREFIXES = (
    "这", "那", "它", "他", "她", "你", "我", "啥", "什么", "咋", "怎么", "为啥",
    "为什么", "所以", "但是", "因为", "虽然", "不过", "然后", "到底", "究竟",
)
_QUOTE_CHARS = "「」『』“”\"'《》【】"

_MEME_TEMPLATES = (
    re.compile(r"^(?:感觉)?不如[\u4e00-\u9fa5A-Za-z0-9]{2,8}$"),
    re.compile(r"^[\u4e00-\u9fa5A-Za-z0-9]{2,6}(?:启动|起动)$"),
    re.compile(r"^(?:尊嘟假嘟|典中典|赢麻了|破防了|绷不住)$"),
)

_TEST_NOISE = frozenset({
    "test", "tedt", "tset", "tes", "tst", "demo", "ping", "pong",
    "asdf", "asdfg", "qwer", "qwerty", "zxcv", "abcd", "abc",
    "测试", "测试词", "测一下", "测一测",
})
_TEST_TYPO_RE = re.compile(r"^(?:te[sd]t|tset)\d*$", re.I)
_REPEAT_ASCII_RE = re.compile(r"^([a-z])\1{1,}$", re.I)
_CHAT_DIGITS = frozenset({"233", "2333", "23333", "555", "5555", "777", "888", "999"})
_LONG_NUMERIC_MEMES = frozenset({"114514", "1919810"})

_MODAL_TAIL_RE = re.compile(r"[呀啊哇哈啦哦呢嘛吧喔咯咧呐~～]+$")
_REPEAT_ONOMATOPOEIA_RE = re.compile(r"^(?:哈{2,}|嘿{2,}|嘻{2,}|呵{2,}|嗯{2,}|哦{2,}|啊{2,}|略{2,}|呜{2,}|嘤{2,})$")

_GREETING_SOCIAL = frozenset({
    "早", "早安", "早啊", "早上好", "午安", "中午好", "下午好", "晚上好", "晚安",
    "你好", "您好", "大家好", "哈喽", "hello", "hi", "hey", "嗨", "在吗", "在不在", "有人吗",
    "谢谢", "谢谢你", "谢谢您", "多谢", "感谢", "辛苦了",
    "拜拜", "再见", "88", "886",
    "好的", "好吧", "好耶", "收到", "明白", "了解", "可以", "确定", "行", "行行行",
    "没事", "没事没事", "没关系", "不用", "算了", "不是", "是的", "对", "对对对", "确实",
    "我认", "我认了", "认了", "求求", "求求你", "求求你了", "求求你惹", "求求你了嘛", "拜托", "拜托了",
    "嗯", "嗯嗯", "哦", "哦哦", "啊", "啊啊", "哈哈", "哈哈哈", "嘿嘿", "嘻嘻", "呵呵", "略略略",
    "草", "典", "乐", "笑死", "吃饭", "睡觉", "干嘛",
})

_STOP_WORDS = frozenset({
    "在吗", "在不在", "哈哈", "哈哈哈", "笑死", "好的", "好吧", "晚安", "早安",
    "睡觉", "吃饭", "干嘛", "没事", "收到", "谢谢", "好耶", "草", "典", "乐",
})

_CHAT_PHRASES = frozenset({
    "我是谁", "错了", "情绪", "接下一句", "你也学一个", "今天看什么", "到底多少了", "搜出来了吗",
})

_QUESTION_TAIL_RE = re.compile(r"[吗嘛么呢没]$")
_AB_QUESTION_RE = re.compile(
    r"([\u4e00-\u9fa5])不\1|好不好|是不是|能不能|有没有|要不要|会不会|行不行|对不对|可不可以|算不算|值不值"
)
_WH_WORD_RE = re.compile(
    r"谁|什么|啥|哪儿|哪里|哪个|哪位|怎么|咋|为什么|为啥|多少|几个|几点|几岁|几号|怎样"
)

_REQUEST_WORDS = (
    "用语音", "发语音", "发个", "发一", "来个", "来点", "给我", "帮我", "陪我",
    "画个", "画一", "做个", "写个", "生成", "搜一下", "查一下", "点歌",
    "教我", "背一遍", "背诵", "朗读", "念一遍", "申请查询", "如何评价",
)
_REQ_PATTERN = re.compile(
    r"(?:用|发|来|给|放|听|录|说|读|念|唱)(?:一段|一句|个|条|张|张图)?(?:语音|图片|照片|表情|视频|音频|文件|歌)"
    r"|把.{1,8}(?:发出来|发给我|发过来|说一遍|读一遍|念一遍|写出来|画出来|背一遍)"
    r"|^(?:教我|帮我|给我|替我|请|快|来个|来点|发个|发一|发我|画个|画一|画好|写个|写一|做个|做一|背一遍|背诵|朗读|翻译|总结|概括|解释|分析|查一下|搜一下|搜索|查询|申请|点歌|评价|锐评|如何评价|怎么评价|陪我|哄我)"
    r"|找.{0,4}本|本子|发个|发我|来点|来个|给我|帮我|点歌|搜一下|搜索|查一下|画个|画一|画好|生成|评价|锐评|自测|教你|让你学|学学"
)

_WORLD_PATTERN = re.compile(
    r"怎么打|几费|哪八张|多少级|几级|几几年|怎么玩|卡组|机制|战绩|比赛|多少分|赛区"
    r"|怎么过|怎么配|值得抽|抽卡|版本答案|几分|多少钱|几号|几点|在哪"
)
_DEREF_PATTERN = re.compile(r"^(?:右边|左边|上面|下面|这个|那个|这里|那里|这是|那是|前面|后面)")
_PRONOUN_WORDS = ("自己", "你们", "我们", "他们", "她们", "咱们", "大家", "别人")
_DAILY_CHAT_RE = re.compile(
    r"(?:还在|正在|已经|刚刚|刚才|今天|昨天|明天|现在|所以|但是|因为|虽然|如果|要是)"
    r".*(?:群里|家里|公司|学校|班里|店里|路上|里|了|呢|啊|呀|吧|嘛|的)"
)
_DAILY_EXCLAMATION_RE = re.compile(
    r"^(?:笑死|吓死|冷死|热死|饿死|累死|困死|气死|烦死|疼死|痛死|爽死|惨死)(?:我|人|你)?了$"
    r"|^(?:外面|屋里|楼下|天上)?(?:下雨|下雪|刮风|打雷|出太阳|降温|升温)了$"
    r"|^(?:看笑|想你|想他|想她|想我|爽|老|睡|醒|饿|饱|渴|醉|困|累|忙|烦|怕|懂|好|完|行|算|凉|寄|润|鸽)了$"
    r"|^(?:早就|刚刚|刚才|已经|快要|马上)(?:出|走|来|去|到|完|好|没|吃|睡|买|卖)了$"
    r"|^(?:真的假的|假的吧|真的吗|早就出了|不知道啊)$"
)

_FUNC_CHARS = frozenset("的了着过把被给让在还就都太很挺真也又再才并却只")
_MODAL_TAIL_CHARS = frozenset("啊呀哇呢吧嘛哦喔啦咯咧呐")
_PUNCT_SPACE_RE = re.compile(r"[\s，,。.！!？?、/+\-_.（）()《》〈〉:：;；…\"'“”‘’·]+")


def strip_mentions(text: str) -> str:
    t = (text or "").strip()
    while t:
        m = _AT_MENTION_RE.match(t)
        if not m:
            break
        t = t[m.end():].strip()
    while t.startswith("@") and (len(t) == 1 or t[1].isspace()):
        t = t[1:].lstrip()
    return t


def normalize_text(text: str) -> str:
    return strip_mentions(text).strip(EDGE_CHARS)


def extract_asked_term(text: str) -> str:
    m = _ASK_ABOUT_RE.search(text or "")
    if m:
        term = m.group("term")
    else:
        m2 = _ASK_SUFFIX_RE.search(text or "")
        if not m2:
            return ""
        term = (text or "")[:m2.start()]
    term = re.sub(
        r"^(?:我想知道|想问一下|想问下|想问|问一下|问下|请问|那个|这个|这|那)",
        "",
        term,
    )
    term = term.strip(" 的是「」『』“”\"'《》【】，,。.！!？?~～")
    if not (2 <= len(term) <= 10):
        return ""
    if term in _TERM_NON_TARGET or term.startswith(_NON_TARGET_PREFIXES):
        return ""
    return term


def _is_noise_digits(q: str) -> str:
    if not q.isdigit():
        return ""
    if len(q) <= 2:
        return "short_digits"
    if len(q) >= 7 and q not in _LONG_NUMERIC_MEMES:
        return "long_digits"
    if len(set(q)) == 1:
        return "repeat_digits"
    if q in "01234567890" or q in "9876543210":
        return "seq_digits"
    if q in _CHAT_DIGITS:
        return "chat_digits"
    return ""


def _l0_whitelist(raw_clean: str, q: str, asked_term_fn: Callable[[str], str] | None) -> GateDecision | None:
    term = ""
    if asked_term_fn is not None:
        term = (asked_term_fn(raw_clean) or "").strip()
        if term and (term in _TERM_NON_TARGET or term.startswith(_NON_TARGET_PREFIXES)):
            term = ""
    if not term:
        term = extract_asked_term(raw_clean)
    if term:
        return GateDecision("allow", term, "explicit_ask", score=10, layer="L0")
    for pattern in _MEME_TEMPLATES:
        if pattern.match(q):
            return GateDecision("allow", q, "meme_template", score=10, layer="L0")
    return None


def _l1_noise(raw_clean: str, q: str, core: str, max_chars: int) -> GateDecision | None:
    if not core or len(core) < 2:
        return GateDecision("reject", q, "too_short", score=-10, layer="L1")
    if _URL_RE.search(raw_clean):
        return GateDecision("reject", q, "url_noise", score=-10, layer="L1")
    if not re.search(r"[\u4e00-\u9fa5A-Za-z0-9]", core):
        return GateDecision("reject", q, "punct_only", score=-10, layer="L1")
    q_low = q.lower()
    if q_low in _TEST_NOISE or _TEST_TYPO_RE.match(q_low) or _REPEAT_ASCII_RE.match(q_low):
        return GateDecision("reject", q, "test_noise", score=-10, layer="L1")
    digit_reason = _is_noise_digits(core)
    if digit_reason:
        return GateDecision("reject", q, digit_reason, score=-10, layer="L1")
    bound = max(2, min(int(max_chars or 10), 20))
    if len(q) > bound or len(core) > bound:
        return GateDecision("reject", q, "too_long", score=-10, layer="L1")
    return None


def _l2_rules(raw_clean: str, q: str) -> GateDecision | None:
    q_low = q.lower()
    raw_low = raw_clean.lower()
    stripped_q = _MODAL_TAIL_RE.sub("", q_low)
    stripped_raw = _MODAL_TAIL_RE.sub("", raw_low)
    candidates = {q_low, raw_low}
    if stripped_q:
        candidates.add(stripped_q)
    if stripped_raw:
        candidates.add(stripped_raw)

    if candidates & _GREETING_SOCIAL or candidates & _STOP_WORDS or candidates & _CHAT_PHRASES:
        return GateDecision("reject", q, "greeting", score=-10, layer="L2")
    if _REPEAT_ONOMATOPOEIA_RE.match(q) or _REPEAT_ONOMATOPOEIA_RE.match(raw_clean):
        return GateDecision("reject", q, "greeting", score=-10, layer="L2")

    # 祈使/指令优先于部分泛词，保证原因清晰
    if any(w in raw_clean for w in _REQUEST_WORDS) or _REQ_PATTERN.search(raw_clean) or _REQ_PATTERN.search(q):
        return GateDecision("reject", q, "imperative", score=-10, layer="L2")

    # 明显问句：句末疑问助词、正反问、选择问、疑问代词
    for target in (q, raw_clean):
        if len(target) >= 3 and _QUESTION_TAIL_RE.search(target):
            return GateDecision("reject", q, "interrogative", score=-10, layer="L2")
        if _AB_QUESTION_RE.search(target):
            return GateDecision("reject", q, "interrogative", score=-10, layer="L2")
        if len(target) >= 5 and "还是" in target:
            return GateDecision("reject", q, "interrogative", score=-10, layer="L2")
        if _WH_WORD_RE.search(target):
            return GateDecision("reject", q, "interrogative", score=-10, layer="L2")

    if _WORLD_PATTERN.search(raw_clean) or _WORLD_PATTERN.search(q):
        return GateDecision("reject", q, "world_fact", score=-10, layer="L2")
    if _DEREF_PATTERN.match(q) and len(q) <= 8:
        return GateDecision("reject", q, "deref", score=-10, layer="L2")
    if any(k in q for k in _PRONOUN_WORDS):
        return GateDecision("reject", q, "daily_chat", score=-10, layer="L2")
    if len(q) >= 3 and q[:1] in "我你他她它咱这那":
        return GateDecision("reject", q, "daily_chat", score=-10, layer="L2")
    if len(q) >= 4 and q[:1] in "不没别请快都还就再又也":
        return GateDecision("reject", q, "daily_chat", score=-10, layer="L2")
    if _DAILY_CHAT_RE.search(raw_clean) or _DAILY_CHAT_RE.search(q):
        return GateDecision("reject", q, "daily_chat", score=-10, layer="L2")
    if _DAILY_EXCLAMATION_RE.match(raw_clean) or _DAILY_EXCLAMATION_RE.match(q):
        return GateDecision("reject", q, "daily_chat", score=-10, layer="L2")
    return None


def _l3_score(raw_clean: str, q: str, prefix_hits: Sequence[str]) -> int:
    score = 0
    has_func = any(ch in _FUNC_CHARS for ch in q)
    has_modal = len(q) >= 3 and q[-1] in _MODAL_TAIL_CHARS

    if 2 <= len(q) <= 4 and not has_func and not has_modal:
        score += 2

    is_ascii_abbrev = bool(re.fullmatch(r"[A-Za-z]{2,6}", q))
    is_alnum_short = bool(re.fullmatch(r"[A-Za-z0-9]{2,6}", q))
    is_digit_meme = q.isdigit() and 4 <= len(q) <= 6
    if is_ascii_abbrev or is_digit_meme or (re.search(r"[A-Za-z0-9]", q) and len(q) <= 6 and not _PUNCT_SPACE_RE.search(q)):
        score += 2
        if is_alnum_short and len(q) >= 5:
            score += 1

    if prefix_hits:
        score += 2

    func_hits = sum(1 for ch in set(q) if ch in _FUNC_CHARS)
    if func_hits >= 2:
        score -= 2 * (func_hits - 1)
    if has_modal:
        score -= 2
    if _PUNCT_SPACE_RE.search(raw_clean) and not re.search(r"[A-Za-z0-9]", q):
        score -= 2
    return score


def evaluate(
    raw: str,
    query: str = "",
    *,
    max_chars: int = 10,
    gate_mode: str = "llm",
    prefix_hits: Sequence[str] = (),
    asked_term_fn: Callable[[str], str] | None = None,
) -> GateDecision:
    """对群聊短句执行 L0–L3 闸门判定，返回 GateDecision(action, term, reason, score, layer)。"""
    raw_clean = normalize_text(raw)
    q = (query or "").strip(EDGE_CHARS) or raw_clean
    core = _PUNCT_SPACE_RE.sub("", q)
    mode = (gate_mode or "llm").strip().lower()
    if mode not in ("llm", "rules", "off"):
        mode = "llm"

    if mode == "off":
        if not core or len(core) < 2:
            return GateDecision("reject", q, "too_short", score=-10, layer="L1")
        return GateDecision("allow", q, "gate_off", score=0, layer="L0")

    # L0：强白名单（显式问梗 & 已知梗模板），先于长度/疑问词拦截防止误杀
    l0 = _l0_whitelist(raw_clean, q, asked_term_fn)
    if l0 is not None:
        return l0

    # L1：长度与基础噪音
    l1 = _l1_noise(raw_clean, q, core, max_chars)
    if l1 is not None:
        return l1

    # L2：确定性规则硬拦截（0 LLM 成本）
    l2 = _l2_rules(raw_clean, q)
    if l2 is not None:
        return l2

    # L3：结构与长度评分分流
    score = _l3_score(raw_clean, q, prefix_hits)
    if score <= -1:
        return GateDecision("reject", q, "score_low", score=score, layer="L3")
    if score >= 3:
        return GateDecision("allow", q, "score_high", score=score, layer="L3")
    if mode == "rules":
        if score >= 2:
            return GateDecision("allow", q, "score_rules_allow", score=score, layer="L3")
        return GateDecision("reject", q, "score_rules_reject", score=score, layer="L3")
    return GateDecision("llm", q, "gray_zone", score=score, layer="L3")
