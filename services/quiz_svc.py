"""猜梗游戏：开局、答题路由、判分和积分。"""

from __future__ import annotations

import contextlib
import hashlib
import json
import re
import sqlite3
from collections import deque
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from astrbot.api.event import AstrMessageEvent


def _guess_on(plugin, scope: str) -> bool:
    value = plugin._group_setting(scope, "guess", None)
    if value is None:
        value = plugin._state.get("guess")
    if value is None:
        value = plugin._cfg("guess_enable", True)
    return plugin._truthy(value, True)


def _guess_seconds(plugin) -> int:
    try:
        seconds = int(plugin._cfg("guess_seconds", 60) or 60)
    except (TypeError, ValueError):
        seconds = 60
    return max(15, min(seconds, 300))


def _pick_judge_provider(plugin):
    pid = str(plugin._cfg("guess_provider_id") or "").strip()
    try:
        if pid:
            return plugin.context.get_provider_by_id(pid)
        return plugin.context.get_using_provider()
    except Exception:  # noqa: BLE001
        return None


def _guess_hash(scope: str, uid: str) -> str:
    return hashlib.sha256(f"{scope}|{uid}".encode("utf-8")).hexdigest()[:16]


def _guess_entry(plugin, scope: str) -> dict | None:
    reset = getattr(plugin, "_guess_recent", None)
    recent = set(reset.get(scope) or ()) if isinstance(reset, dict) else set()
    conn = plugin._db()
    if conn is None:
        return None
    try:
        rows = conn.execute(
            "SELECT title, slug, tags, usage, origin, other, summary FROM memes"
            " WHERE origin != '' OR usage != '' ORDER BY RANDOM() LIMIT 80"
        ).fetchall()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    for row in rows:
        title = str(row[0] or "").strip()
        if not title or title in recent or plugin._is_blocked(title, scope):
            continue
        return plugin._db_row_data(row)
    return None


def _guess_hint(plugin, data: dict) -> str:
    # source.published 是资料视频的发布时间，不一定是梗的诞生年份。
    title = str(data.get("title") or "")
    tags = [t for t in (data.get("tags") or []) if t and t not in title]
    if tags:
        return f"提示：跟「{tags[0]}」有关"
    return ""


def _guess_quiz_spec(plugin, data: dict, seconds: int) -> tuple[dict, str]:
    title = str(data.get("title") or "")
    tags = " / ".join((data.get("tags") or [])[:3])
    spec = {
        "title": f"猜梗 · {title}",
        "subtitle": tags or "这梗你接得住吗",
        "sections": [
            {"type": "text", "text": "@我 说这是哪来的、怎么用，接得住的加分。"}
        ],
        "footer": f"{seconds} 秒内作答",
    }
    text = (
        f"猜梗：{title}\n"
        "@我 说这是哪来的、怎么用，接得住的加分。\n"
        f"{seconds} 秒内作答"
    )
    return spec, text


async def _guess_send(plugin, state: dict, chain, *, logger) -> None:
    try:
        await state["event"].send(chain)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 猜梗消息发送失败: {exc}")


async def _guess_on_message(plugin, event: AstrMessageEvent, *, time) -> None:
    """局内只认 @bot 的作答；普通群聊、已匹配命令继续原路由。"""
    if getattr(plugin, "_guess_stopping", False):
        return
    scope = plugin._scope_of(event)
    if not scope:
        return
    state = plugin._guess.get(scope)
    if not state or state.get("starting") or plugin._is_self(event):
        return
    if time.monotonic() >= float(state.get("deadline") or 0):
        return
    if not bool(getattr(event, "is_at_or_wake_command", False)):
        return
    # 4.29.4 在 ALL 回调之前剥掉唤醒前缀；不能只检查文本中的 /。
    get_extra = getattr(event, "get_extra", None)
    if callable(get_extra) and get_extra("handlers_parsed_params"):
        return
    text = plugin._strip_mentions(str(getattr(event, "message_str", "") or "")).strip()
    get_messages = getattr(event, "get_messages", None)
    if callable(get_messages):
        messages = get_messages()
        # wake 标志也包括引用、@全体和主动唤醒，不能当作 @bot。
        if not any(getattr(m, "type", "") == "At"
                   and str(getattr(m, "qq", "")) == str(event.get_self_id())
                   for m in messages):
            return
        text = "".join(str(getattr(m, "text", "")) for m in messages
                       if getattr(m, "type", "") == "Plain").strip()
    if not text or text.startswith(("/", "!")):
        return
    if len(re.sub(r"[\W_]+", "", text)) < 2:
        return
    uid, nick = plugin._sender_identity(event)
    if not uid:
        return
    # 先消费局内答案，再处理限额/重复；发起人与其他玩家遵守同一规则。
    event.stop_event()
    answers = state["answers"]
    mine = [item for item in answers if item["uid"] == uid]
    text = text[:200]
    if len(answers) >= 30 or len(mine) >= 3:
        return
    if any(item["uid"] == uid and item["text"] == text for item in answers):
        return
    answers.append(
        {
            "uid": uid,
            "text": text,
            "ts": time.time(),
            "seq": len(answers),
            "nick": nick,
        }
    )
    if not mine:
        await plugin._guess_send(state, event.plain_result("记下了"))


def _parse_scores(text: str, ids: list[str]) -> dict[str, tuple[int, str]]:
    raw = str(text or "")
    m = re.search(r"\{.*\}", raw, re.S)
    if not m:
        return {}
    try:
        data = json.loads(m.group(0))
    except (TypeError, ValueError):
        return {}
    rows = data.get("scores") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return {}
    out: dict[str, tuple[int, str]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        key = str(row.get("id") or "").strip().upper()
        if key not in ids:
            continue
        value = row.get("score")
        if isinstance(value, bool) or not re.fullmatch(r"-?\d+", str(value)):
            continue
        score = int(value)
        out[key] = (max(0, min(score, 3)), str(row.get("why") or "")[:20])
    return out if set(out) == set(ids) else {}


def _quiz_prompt(plugin, data: dict, answers: list[dict]) -> str:
    source = data.get("source") or {}
    lines = [
        f"梗名：{data.get('title') or ''}",
        "标签：" + "、".join((data.get("tags") or [])[:6]),
        f"出处：{source.get('video_title') or ''} · UP 主 {source.get('creator') or ''}"
        f" · {str(source.get('published') or '')[:7]}",
        "来历：" + str(data.get("origin") or "")[:300],
        "标准用法：" + str(data.get("usage") or "")[:300],
        "作答：",
    ]
    for index, answer in enumerate(answers, 1):
        lines.append(f"A{index} {str(answer.get('text') or '')[:120]}")
    return "\n".join(lines)


def _judge_by_keywords(plugin, data: dict, answers: list[dict]) -> list[dict]:
    usage = str(data.get("usage") or "")
    origin = str(data.get("origin") or "")
    tags = [str(t) for t in (data.get("tags") or []) if t]
    phrases = [p for p in re.findall(r"[「“\"]([^」”\"]{2,})[」”\"]", usage) if p]
    words = [
        w
        for w in re.split(r"[\s，,。.、；;：:（）()《》·/～~-]+", " ".join([usage, origin]))
        if len(w) >= 2
    ]
    out: list[dict] = []
    for answer in answers:
        text = str(answer.get("text") or "")
        score, why = 0, "没接住"
        if any(phrase in text for phrase in phrases):
            score, why = 3, "接住了原句"
        elif any(word in text for word in words):
            score, why = 2, "说对了出处"
        elif any(tag in text for tag in tags):
            score, why = 1, "沾边"
        out.append({**answer, "score": score, "why": why, "by": "keyword"})
    return out


async def _judge_round(plugin, data: dict, answers: list[dict], *, asyncio, logger, system_prompt: str) -> list[dict]:
    mode = str(plugin._cfg("guess_judge", "llm") or "llm").strip().lower()
    if mode != "keyword":
        provider = plugin._pick_judge_provider()
        if provider is not None:
            ids = [f"A{index}" for index in range(1, len(answers) + 1)]
            prompt = plugin._quiz_prompt(data, answers)
            try:
                resp = await asyncio.wait_for(
                    plugin._external_for_term(str(data.get("title") or ""), lambda: provider.text_chat(
                        prompt=prompt,
                        contexts=[],
                        system_prompt=system_prompt,
                        extra_user_content_parts=[],
                    )),
                    timeout=8,
                )
                parsed = plugin._parse_scores(
                    getattr(resp, "completion_text", "") or "", ids
                )
                if parsed:
                    return [
                        {
                            **answer,
                            "score": parsed[key][0],
                            "why": parsed[key][1] or "没接住",
                            "by": "llm",
                        }
                        for key, answer in zip(ids, answers)
                    ]
            except asyncio.TimeoutError:
                logger.info("[memewiki] 猜梗判分超时，改用本地关键词评分")
            except Exception as exc:  # noqa: BLE001
                logger.info("[memewiki] 猜梗判分失败，改用本地关键词评分")
    return plugin._judge_by_keywords(data, answers)


def _guess_ranking(plugin, scored: list[dict]) -> list[dict]:
    """一人多个作答取最高分；手速只给最早拿到 ≥2 分的人，且至少两人得分。"""
    by_uid: dict[str, dict] = {}
    qualified_at: dict[str, tuple[float, int]] = {}
    for item in scored:
        uid = str(item.get("uid") or "")
        if not uid:
            continue
        best = by_uid.get(uid)
        if best is None or item["score"] > best["score"]:
            by_uid[uid] = dict(item)
        if item["score"] >= 2:
            stamp = (item["ts"], item["seq"])
            if uid not in qualified_at or stamp < qualified_at[uid]:
                qualified_at[uid] = stamp
    bonus_ok = sum(item["score"] >= 1 for item in by_uid.values()) >= 2
    fastest = min(qualified_at, key=qualified_at.__getitem__) if bonus_ok and qualified_at else None
    ranked: list[dict] = []
    for uid, item in by_uid.items():
        total = int(item["score"]) + (1 if uid == fastest else 0)
        ranked.append({**item, "total": total})
    ranked.sort(key=lambda item: (-item["total"], item["ts"], item["seq"]))
    return ranked


def _guess_names(plugin, scope: str, uids: list[str]) -> dict[str, str]:
    if not uids:
        return {}
    conn = plugin._community()
    try:
        marks = ",".join("?" * len(uids))
        rows = conn.execute(
            f"SELECT uid, name FROM guess_score WHERE scope = ? AND uid IN ({marks})",
            (scope, *uids),
        ).fetchall()
    finally:
        conn.close()
    return {str(row[0]): str(row[1] or "") for row in rows}


def _guess_top(
    plugin, scope: str, limit: int = 10, days: int = 0, *, time
) -> list[dict]:
    conn = plugin._community()
    try:
        sql = (
            "SELECT uid, name, score, rounds, best, last_ts FROM guess_score"
            " WHERE scope = ?"
        )
        args: list = [scope]
        if days > 0:
            sql += " AND last_ts >= ?"
            args.append(time.time() - days * 86400)
        sql += " ORDER BY score DESC, last_ts ASC LIMIT ?"
        args.append(max(1, min(int(limit or 10), 50)))
        rows = conn.execute(sql, tuple(args)).fetchall()
    finally:
        conn.close()
    return [
        {
            "uid": str(row[0]),
            "name": str(row[1] or ""),
            "score": int(row[2] or 0),
            "rounds": int(row[3] or 0),
            "best": int(row[4] or 0),
            "last_ts": float(row[5] or 0),
        }
        for row in rows
    ]


def _guess_user_score(plugin, scope: str, uid: str) -> dict | None:
    """P6：按个人查一行积分，不受 Top N 切片限制。"""
    if not uid:
        return None
    hashed = plugin._guess_hash(scope, uid)
    with contextlib.closing(plugin._community()) as conn:
        row = conn.execute(
            "SELECT uid, name, score, rounds, best, last_ts FROM guess_score"
            " WHERE scope = ? AND uid = ?",
            (scope, hashed),
        ).fetchone()
    if not row:
        return None
    return {
        "uid": str(row[0]),
        "name": str(row[1] or ""),
        "score": int(row[2] or 0),
        "rounds": int(row[3] or 0),
        "best": int(row[4] or 0),
        "last_ts": float(row[5] or 0),
    }


def _guess_score_save(plugin, scope: str, ranked: list[dict], *, time) -> None:
    if not ranked:
        return
    now = time.time()
    conn = plugin._community()
    try:
        for item in ranked:
            uid = str(item.get("uid") or "")
            if not uid:
                continue
            conn.execute(
                "INSERT INTO guess_score(scope, uid, name, score, rounds, best, last_ts)"
                " VALUES(?, ?, '', ?, 1, ?, ?)"
                " ON CONFLICT(scope, uid) DO UPDATE SET"
                "  score = guess_score.score + excluded.score,"
                "  rounds = guess_score.rounds + 1,"
                "  best = MAX(guess_score.best, excluded.best),"
                "  last_ts = excluded.last_ts",
                (scope, plugin._guess_hash(scope, uid), int(item["total"]), int(item["total"]), now),
            )
        conn.commit()
    finally:
        conn.close()


def _guess_result_spec(plugin, data: dict, scored: list[dict], ranked: list[dict]) -> tuple[dict, str]:
    """排名在上、标准答案在下；答案一个字都不截。"""
    title = str(data.get("title") or "")
    answer = plugin._entry_text(data, for_llm=False, full=True)
    scope = str(data.get("scope") or "")
    sections: list[dict] = []
    lines = [f"猜梗结果 · {title}"]
    footer = "猜梗"
    if ranked:
        hashed = {
            str(item["uid"]): plugin._guess_hash(scope, str(item["uid"]))
            for item in ranked[:3]
        }
        raw_names = plugin._guess_names(scope, list(hashed.values()))
        names = {raw: raw_names.get(key, "") for raw, key in hashed.items()}
        rows = []
        lines.extend(["", "排名："])
        for index, item in enumerate(ranked[:3], 1):
            name = names.get(str(item["uid"])) or f"玩家 {str(item['uid'])[-4:]}"
            why = str(item.get("why") or "")
            rows.append(
                {
                    "label": f"{index}. {name}  {item['total']} 分",
                    "value": why,
                }
            )
            lines.append(f"{index}. {name}  {item['total']} 分" + (f" · {why}" if why else ""))
        sections.append({"type": "section", "title": "排名"})
        sections.append({"type": "list", "rows": rows})
        if len(ranked) > 3:
            more = f"另有 {len(ranked) - 3} 人参与。"
            sections.append({"type": "note", "text": more})
            lines.append(more)
        best = ranked[0]
        if best.get("text"):
            best_text = str(best["text"])
            sections.append({"type": "note", "text": f"最佳接梗：{best_text}"})
            lines.append(f"最佳接梗：{best_text}")
        footer = "本地评分" if any(s.get("by") == "keyword" for s in scored) else "模型评分"
    else:
        sections.append({"type": "note", "text": "这局没人作答，标准答案见下。"})
        lines.extend(["", "这局没人作答。"])
    sections.append({"type": "section", "title": "标准答案"})
    sections.append({"type": "text", "text": answer})
    lines.extend(["", "标准答案：", answer, "", f"（{footer}）"])
    spec = {
        "title": f"猜梗结果 · {title}",
        "subtitle": "排名在上 · 标准答案在下" if ranked else "标准答案在下",
        "sections": sections,
        "footer": footer,
    }
    return spec, "\n".join(lines)


async def _guess_finish(plugin, scope: str, *, asyncio, time, logger) -> None:
    state = plugin._guess.get(scope)
    if not state:
        return
    event = state["event"]
    try:
        seconds = float(state.get("seconds") or 60)
        deadline = float(state.get("deadline") or 0)
        hint_at = seconds / 2
        await asyncio.sleep(max(0.0, min(hint_at, deadline - time.monotonic())))
        if plugin._guess.get(scope) is state and time.monotonic() < deadline:
            hint = plugin._guess_hint(state["row"])
            if hint:
                await plugin._guess_send(state, event.plain_result(hint))
            await asyncio.sleep(max(0.0, deadline - time.monotonic()))
        if plugin._guess.get(scope) is not state:
            return
        plugin._guess_judging.add(scope)
        plugin._guess.pop(scope, None)
        plugin._guess_last_end[scope] = time.time()
        answers = list(state["answers"])
        data = dict(state["row"])
        data["scope"] = scope
        # 空局只公布答案，不构造参赛人、不调用判分或保存积分。
        scored = await plugin._judge_round(data, answers) if answers else []
        ranked = plugin._guess_ranking(scored) if answers else []
        spec, text = await asyncio.to_thread(plugin._guess_result_spec, data, scored, ranked)
        async for result in plugin._rich(event, spec, text, "quiz_result"):
            await plugin._guess_send(state, result)
        if ranked:
            await asyncio.to_thread(plugin._guess_score_save, scope, ranked)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 猜梗收尾失败: {exc}")
    finally:
        if plugin._guess.get(scope) is state:
            plugin._guess.pop(scope, None)
        plugin._guess_judging.discard(scope)


async def guess_cmd(plugin, event: AstrMessageEvent, arg: str = "", *, asyncio, time, logger):
    """开一局猜梗；群里开局，管理员可开关。"""
    if getattr(plugin, "_guess_stopping", False):
        return
    scope = plugin._scope_of(event)
    raw = re.sub(r"^/?猜梗\s*", "", (event.message_str or "").strip()).strip()
    if not scope:
        yield event.plain_result("猜梗只能在群里玩。")
        return
    if raw in ("开", "关"):
        if not plugin._may_manage(event, scope):
            yield event.plain_result(plugin._refuse_manage())
            return
        enabled = raw == "开"
        plugin._set_group_setting(scope, "guess", enabled)
        await plugin._persist_state()
        yield event.plain_result(
            "这个群已开启猜梗，发 /猜梗 开一局。"
            if enabled
            else "这个群已关闭猜梗；进行中的局会跑完。"
        )
        return
    if raw:
        yield event.plain_result("用法：/猜梗 开一局；/猜梗 开|关（管理员）")
        return
    if not plugin._guess_on(scope):
        yield event.plain_result("这个群没开猜梗，管理员发 `/猜梗 开` 就能玩。")
        return
    if scope in plugin._guess or scope in plugin._guess_judging:
        yield event.plain_result("这局还没结束，等公布。")
        return
    now = time.time()
    try:
        cooldown = int(plugin._cfg("guess_cooldown", 60) or 60)
    except (TypeError, ValueError):
        cooldown = 60
    last_end = plugin._guess_last_end.get(scope, 0.0)
    if last_end and now - last_end < max(0, cooldown):
        wait = int(max(0, cooldown) - (now - last_end)) + 1
        yield event.plain_result(f"刚开过一局，{wait} 秒后再来。")
        return
    rounds = plugin._guess_rounds.setdefault(scope, deque())
    while rounds and now - rounds[0] > 600:
        rounds.popleft()
    if len(rounds) >= 2:
        yield event.plain_result("这个群 10 分钟内最多玩 2 局，歇一会儿。")
        return
    # 抽题在线程中进行，先占位，避免两个开局同时越过检查。
    reservation = {"starting": True}
    plugin._guess[scope] = reservation
    try:
        data = await asyncio.to_thread(plugin._guess_entry, scope)
    except Exception:  # noqa: BLE001
        logger.warning("[memewiki] 猜梗抽题失败")
        data = None
    finally:
        if plugin._guess.get(scope) is reservation:
            plugin._guess.pop(scope, None)
    if getattr(plugin, "_guess_stopping", False):
        return
    if not data:
        yield event.plain_result("抽不到题，可能词库还没同步，请管理员在 WebUI 梗百科面板的「同步」页更新词库。")
        return
    seconds = plugin._guess_seconds()
    starter_uid, _ = plugin._sender_identity(event)
    state = {
        "row": data,
        "starting": True,
        "deadline": 0.0,
        "answers": [],
        "event": event,
        "starter_uid": starter_uid,
        "title": str(data.get("title") or ""),
        "started": now,
        "seconds": seconds,
        "task": None,
    }
    plugin._guess[scope] = state
    ready = False
    try:
        spec, text = plugin._guess_quiz_spec(data, seconds)
        async for item in plugin._rich(event, spec, text, "quiz"):
            if plugin._guess.get(scope) is not state or getattr(plugin, "_guess_stopping", False):
                return
            yield item
        if plugin._guess.get(scope) is not state or getattr(plugin, "_guess_stopping", False):
            return
        # 渲染/发送题面不占答题时间，也不能在题面前公布答案。
        state["deadline"] = time.monotonic() + seconds
        state["starting"] = False
        recent = plugin._guess_recent.setdefault(scope, deque(maxlen=20))
        recent.append(str(data.get("title") or ""))
        rounds.append(now)
        task = state["task"] = asyncio.create_task(plugin._guess_finish(scope))
        tasks = plugin.__dict__.setdefault("_guess_tasks", set())
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        ready = True
    finally:
        if not ready and plugin._guess.get(scope) is state:
            plugin._guess.pop(scope, None)


async def guess_nick_cmd(plugin, event: AstrMessageEvent, arg: str = "", *, asyncio):
    """设置猜梗榜显示名：/梗昵称 小明"""
    scope = plugin._scope_of(event)
    if not scope:
        yield event.plain_result("猜梗昵称只能在群里设置。")
        return
    raw = re.sub(r"^/?梗昵称\s*", "", (event.message_str or "").strip()).strip()
    name = re.sub(r"[\x00-\x1f\x7f]", "", raw)[:12].strip()
    if not name:
        yield event.plain_result("用法：/梗昵称 <名字>，最多 12 个字。")
        return
    uid, _ = plugin._sender_identity(event)
    if not uid:
        yield event.plain_result("识别不到你的身份，换个号再试。")
        return

    def _save() -> None:
        conn = plugin._community()
        try:
            conn.execute(
                "INSERT INTO guess_score(scope, uid, name, score, rounds, best, last_ts)"
                " VALUES(?, ?, ?, 0, 0, 0, 0)"
                " ON CONFLICT(scope, uid) DO UPDATE SET name = excluded.name",
                (scope, plugin._guess_hash(scope, uid), name),
            )
            conn.commit()
        finally:
            conn.close()

    await asyncio.to_thread(_save)
    yield event.plain_result(f"猜梗榜昵称已设为「{name}」。")


async def guess_score_cmd(plugin, event: AstrMessageEvent, arg: str = "", *, asyncio):
    """看猜梗积分；/梗积分 清除 删自己的记录。"""
    scope = plugin._scope_of(event)
    if not scope:
        yield event.plain_result("猜梗积分按群统计，去群里发 /梗积分。")
        return
    raw = re.sub(r"^/?梗积分\s*", "", (event.message_str or "").strip()).strip()
    uid, _ = plugin._sender_identity(event)
    if raw in ("清除", "删除", "清空"):
        if not uid:
            yield event.plain_result("识别不到你的身份，换个号再试。")
            return
        removed = await asyncio.to_thread(plugin._guess_score_delete, scope, uid)
        yield event.plain_result(
            "已清除你的猜梗积分。" if removed else "你还没在这个群玩过猜梗。"
        )
        return
    rows = await asyncio.to_thread(plugin._guess_top, scope, 10)
    mine = next((row for row in rows if uid and row["uid"] == plugin._guess_hash(scope, uid)), None)
    if mine is None and uid:
        mine = await asyncio.to_thread(_guess_user_score, plugin, scope, uid)
    lines = ["猜梗榜（本群）："]
    if mine:
        lines.append(
            f"你：{mine['name'] or '未命名'}  {mine['score']} 分 / {mine['rounds']} 局 / 最高 {mine['best']} 分"
        )
    if not rows:
        lines.append("还没人玩过，发 /猜梗 开一局。")
    else:
        for index, row in enumerate(rows, 1):
            lines.append(
                f"{index}. {row['name'] or ('玩家' + row['uid'][-4:])}  {row['score']} 分 / {row['rounds']} 局"
            )
    lines.append("改榜上名字：/梗昵称 <名字>；清自己的记录：/梗积分 清除")
    yield event.plain_result("\n".join(lines))


def _guess_score_delete(plugin, scope: str, uid: str) -> bool:
    with contextlib.closing(plugin._community()) as conn, conn:
        cur = conn.execute("DELETE FROM guess_score WHERE scope=? AND uid=?",
                           (scope, plugin._guess_hash(scope, uid)))
        return cur.rowcount > 0
