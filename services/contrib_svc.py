"""投稿与词条关系：黑话、别名、新词条/视频/关键词投稿、反馈、站方 API 与配额。"""

from __future__ import annotations

import aiohttp
import contextlib
import hashlib
import json
import os
import re
import sqlite3
import threading
from datetime import datetime
from email.utils import parsedate_to_datetime
from ..archive_draft import metadata_values
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from astrbot.api.event import AstrMessageEvent


def _load_slang(plugin, *, logger) -> dict[str, str]:
    """可选的群内词表：放在插件数据目录里（不放插件包），没有就是空字典。"""
    path = plugin._data_dir / "group_slang.json"
    try:
        # utf-8-sig：用户在 Windows 记事本里改过会带 BOM，utf-8 直接 json.loads 会炸。
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        if isinstance(data, dict):
            logger.info(f"[memewiki] 载入本地群梗 {len(data)} 条")
            return data
    except FileNotFoundError:
        pass
    except Exception as exc:
        logger.warning(f"[memewiki] 载入群梗失败: {exc}")
    return {}


def _lookup_slang(plugin, query: str, scope: str = '') -> str | None:
    q = query.strip()
    if not q:
        return None
    if plugin._is_blocked(q, scope):
        return None
    # 随包群梗表是全局只读数据（2.0 不按群拆），scope 参数只为统一签名。
    if q in plugin._slang and not plugin._is_blocked(q, scope):
        return plugin._slang[q]
    # 1.7.3 按字典序首个命中就返回：同一句里能命中多个词时结果不稳定。
    # 改成取最长命中，和 _find_user_term 的规则一致。
    best: tuple[str, str] | None = None
    for term, meaning in plugin._slang.items():
        if plugin._is_blocked(term, scope):
            continue
        if term and len(term) >= 2 and (term in q or q in term):
            if best is None or len(term) > len(best[0]):
                best = (term, meaning)
    return best[1] if best else None


def _terms_bucket(plugin, scope: str) -> dict[str, dict]:
    """写黑话时落到哪个表：有 scope 写本群，否则写全局。"""
    if scope:
        return plugin._user_terms_groups.setdefault(scope, {})
    return plugin._user_terms


def _aliases_bucket(plugin, scope: str) -> dict[str, dict]:
    if scope:
        return plugin._aliases_groups.setdefault(scope, {})
    return plugin._aliases


def _alias_entry(value: Any) -> dict:
    """把 v1 的字符串和 v2 的对象统一成别名条目；坏值一律当空。

    1.7.5 的 aliases.json 值就是字符串，2.0 起升级成
    {target, author, author_name, ts, upload, stale}；读老文件不能报错。
    """
    if isinstance(value, dict):
        target = str(value.get("target") or "").strip()
        if not target:
            return {}
        entry = dict(value)
        entry["target"] = target
        return entry
    target = str(value or "").strip()
    return {"target": target} if target else {}


def _effective_terms(plugin, scope: str) -> dict[str, dict]:
    table = dict(plugin._user_terms)
    if scope:
        table.update(plugin._user_terms_groups.get(scope) or {})
    return table


def _effective_aliases(plugin, scope: str) -> dict[str, str]:
    """取「叫法 → 标题」的扁平视图，给只关心指向的调用方用。"""
    table: dict[str, str] = {}
    for alias, value in plugin._aliases.items():
        entry = plugin._alias_entry(value)
        if entry:
            table[alias] = entry["target"]
    if scope:
        for alias, value in (plugin._aliases_groups.get(scope) or {}).items():
            entry = plugin._alias_entry(value)
            if entry:
                table[alias] = entry["target"]
    return table


def _alias_target(plugin, alias: str, scope: str = '', bucket: dict | None = None) -> str:
    if isinstance(bucket, dict):
        return plugin._alias_entry(bucket.get(alias)).get("target") or ""
    if scope:
        target = plugin._alias_entry(
            (getattr(plugin, "_aliases_groups", {}).get(scope) or {}).get(alias)
        ).get("target") or ""
        if target:
            return target
    return plugin._alias_entry(plugin._aliases.get(alias)).get("target") or ""


async def slang_cmd(plugin, event: AstrMessageEvent, *, asyncio, logger, time):
    """新增/查看自定义黑话：/黑话 名称 含义 | /黑话 列表 | /黑话 删除 名称

    2.0 起默认写当前群；加 `全局` 前缀才写全局（需管理员）。
    """
    raw = re.sub(r"^/?黑话\s*", "", (event.message_str or "").strip()).strip()
    scope = plugin._scope_of(event)
    if not raw:
        yield event.plain_result(
            "用法：\n"
            "/黑话 <名称> <含义>   记一条本群黑话\n"
            "/黑话 列表             看本群 + 全局\n"
            "/黑话 删除 <名称>      删掉一条（管理员）\n"
            "/黑话 全局 <名称> <含义>  记到全局（管理员）\n"
            "/黑话 删除 全局 <名称>    删全局（管理员）"
        )
        return

    if raw in ("列表", "list", "清单"):
        group = (plugin._user_terms_groups.get(scope) or {}) if scope else {}
        global_terms = plugin._user_terms or {}
        if not group and not global_terms:
            yield event.plain_result("还没人加过黑话。用 /黑话 <名称> <含义> 加一条。")
            return

        def _row(name: str, entry: dict, where: str) -> dict:
            uid = str(entry.get("author") or "")
            nick = str(entry.get("author_name") or "")
            who = f"{uid} / {nick}" if (uid and nick) else (uid or nick or "群友")
            meaning = str(entry.get("meaning") or "")[:80]
            return {"label": f"[{where}] {name}", "value": f"{meaning}（{who}）"}

        sections: list[dict] = []
        shown = 0
        group_rows = [
            _row(name, entry, "群")
            for name, entry in sorted(
                group.items(), key=lambda kv: kv[1].get("ts", ""), reverse=True
            )
        ]
        if group_rows:
            sections.append({"type": "section", "title": f"本群 {len(group_rows)} 条"})
            sections.append({"type": "list", "rows": group_rows[:40]})
            shown += len(group_rows[:40])
        global_rows = [
            _row(name, entry, "全局")
            for name, entry in sorted(
                global_terms.items(), key=lambda kv: kv[1].get("ts", ""), reverse=True
            )
        ]
        if global_rows and shown < 40:
            sections.append({"type": "section", "title": f"全局 {len(global_rows)} 条"})
            sections.append({"type": "list", "rows": global_rows[: 40 - shown]})
            shown += len(global_rows[: 40 - shown])
        total = len(group_rows) + len(global_rows)
        if total > shown:
            sections.append({"type": "note", "text": f"还有 {total - shown} 条，发 /黑话 列表 查看全部。"})
        spec = {
            "title": "群黑话",
            "subtitle": "本群优先；全局黑话所有群可用",
            "sections": sections,
            "footer": "梗百科 v2.1.1 · 黑话",
            "max_rows": 40,
        }
        plugin._metric("lookup.cmd")
        async for item in plugin._rich(event, spec, plugin._spec_to_text(spec), "slang"):
            yield item
        return

    if raw.startswith("删除") or raw.startswith("删 "):
        name = re.sub(r"^删除?\s*", "", raw).strip()
        is_global = name.startswith("全局") and (name == "全局" or name[2:3].isspace())
        if is_global:
            name = name[2:].strip()
        if not is_global and not scope:
            is_global = True   # 私聊没有“本群”，只能操作全局
        if not plugin._may_manage(event, scope):
            yield event.plain_result(plugin._refuse_manage())
            return
        bucket = plugin._user_terms if is_global else plugin._terms_bucket(scope)
        async with plugin._terms_lock:
            existed = name in bucket
            if existed:
                bucket.pop(name, None)
                await asyncio.to_thread(plugin._save_user_terms)
        if not existed:
            # yield 不能在锁里：生成器在 yield 处挂起，锁会一直被占着。
            where = "全局" if is_global else "本群"
            yield event.plain_result(f"{where}没有「{name}」这条黑话。")
            return
        plugin._invalidate_term_cache()
        if not plugin._manage_only(scope):
            logger.info(
                f"[memewiki] 删除黑话「{name}」by {plugin._actor_label(event)} "
                f"scope={scope or '-'}"
            )
        yield event.plain_result(
            f"已删除{'全局' if is_global else '本群'}黑话「{name}」。"
            + plugin._actor_suffix(event, scope)
        )
        return

    is_global = raw.startswith("全局") and (raw == "全局" or raw[2:3].isspace())
    if is_global:
        raw = raw[2:].strip()
    if not raw:
        yield event.plain_result("还差内容。格式：/黑话 [全局] <名称> <含义>")
        return
    if not scope:
        is_global = True  # 私聊没有本群：先定为全局，再走管理员门禁。
    if is_global and not plugin._may_manage(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return

    parts = raw.split(maxsplit=1)
    name = parts[0].strip().strip("：:，,")
    meaning = parts[1].strip() if len(parts) > 1 else ""
    if not meaning:
        yield event.plain_result("还差含义。格式：/黑话 <名称> <含义>\n例：/黑话 狗东 京东")
        return
    if not (1 < len(name) <= 16):
        yield event.plain_result("黑话名称要 2–16 个字。")
        return
    if len(meaning) > 300:
        yield event.plain_result("含义太长了，控制在 300 字以内。")
        return

    uid, nick = plugin._sender_identity(event)
    bucket = plugin._user_terms if is_global else plugin._terms_bucket(scope)
    async with plugin._terms_lock:
        existed = name in bucket
        bucket[name] = {
            "meaning": meaning,
            "author": uid,
            "author_name": nick,
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        await asyncio.to_thread(plugin._save_user_terms)
    plugin._invalidate_term_cache()

    logger.info(
        f"[memewiki] {'更新' if existed else '新增'}黑话: {name} = {meaning[:40]}"
        f" by {uid}({nick}) scope={scope or '-'}"
    )
    where = "全局" if is_global else "本群"
    yield event.plain_result(
        f"已{'更新' if existed else '记下'}{where}黑话「{name}」：{meaning}\n"
        f"记录人：{uid} / {nick}｜{where}共 {len(bucket)} 条。"
    )


async def alias_cmd(plugin, event: AstrMessageEvent, *, asyncio, logger, time):
    """别名管理：/梗别名 叫法 标题 | /梗别名 列表 | /梗别名 删除 叫法"""
    raw = re.sub(r"^/?梗别名\s*", "", (event.message_str or "").strip()).strip()
    scope = plugin._scope_of(event)
    if not raw:
        yield event.plain_result(
            "用法：\n"
            "/梗别名 <叫法> <词库标题>   给已有的梗起个别名（所有人）\n"
            "/梗别名 列表                看本群 + 全局\n"
            "/梗别名 删除 <叫法>         管理员或添加者\n"
            "/梗别名 全局 <叫法> <标题>  记到全局（管理员）\n"
            "例：/梗别名 mj MJ　｜　/梗别名 大电影 Absolute Cinema / 绝对电影感"
        )
        return

    if raw.startswith("上传"):
        async for item in plugin._alias_upload_flow(event, scope, raw[2:].strip()):
            yield item
        return

    if raw in ("列表", "list", "清单"):
        group = (plugin._aliases_groups.get(scope) or {}) if scope else {}
        if not group and not plugin._aliases:
            yield event.plain_result("还没设过别名。用 /梗别名 <叫法> <词库标题> 加一条。")
            return

        def row(label: str, alias: str, value: Any) -> dict:
            entry = plugin._alias_entry(value)
            target = entry.get("target") or ""
            upload = entry.get("upload") if isinstance(entry.get("upload"), dict) else {}
            tail = ""
            if upload.get("state") == "queued":
                tail = "（待上传）"
            elif upload.get("state") == "approved":
                tail = "（站方已收录）"
            elif entry.get("stale"):
                tail = "（目标已下架）"
            return {"label": f"{label} {alias}", "value": f"→ {target}{tail}"}

        sections: list[dict] = []
        shown = 0
        if group:
            sections.append({"type": "section", "title": f"本群 {len(group)} 条"})
            sections.append(
                {
                    "type": "list",
                    "rows": [
                        row("[群]", alias, value)
                        for alias, value in sorted(group.items())[:40]
                    ],
                }
            )
            shown += min(40, len(group))
        if plugin._aliases and shown < 40:
            sections.append({"type": "section", "title": f"全局 {len(plugin._aliases)} 条"})
            sections.append(
                {
                    "type": "list",
                    "rows": [
                        row("[全局]", alias, value)
                        for alias, value in sorted(plugin._aliases.items())[: 40 - shown]
                    ],
                }
            )
            shown += min(40 - shown, len(plugin._aliases))
        total = len(group) + len(plugin._aliases)
        if total > shown:
            sections.append(
                {"type": "note", "text": f"还有 {total - shown} 条，发 /梗别名 列表 查看全部。"}
            )
        spec = {
            "title": "梗别名",
            "subtitle": "梗别名全局可用",
            "sections": sections,
            "footer": "梗百科 v2.1.1 · 别名",
            "max_rows": 40,
        }
        plugin._metric("lookup.cmd")
        async for item in plugin._rich(event, spec, plugin._spec_to_text(spec), "alias"):
            yield item
        return

    if raw.startswith("删除") or raw.startswith("删 "):
        alias = re.sub(r"^删除?\s*", "", raw).strip()
        is_global = alias.startswith("全局") and (alias == "全局" or alias[2:3].isspace())
        if is_global:
            alias = alias[2:].strip()
        if not is_global and not scope:
            is_global = True
        uid, _nick = plugin._sender_identity(event)
        async with plugin._aliases_lock:
            bucket = plugin._aliases if is_global else plugin._aliases_groups.get(scope, {})
            entry = plugin._alias_entry(bucket.get(alias))
            allowed = bool(entry) and (plugin._may_manage(event, scope) or (
                bool(uid) and str(entry.get("author") or "") == uid
            ))
            if allowed:
                bucket.pop(alias)
                await plugin._persist_aliases()
        if not entry:
            where = "全局" if is_global else "本群"
            yield event.plain_result(f"{where}没有「{alias}」这条别名。")
            return
        if not allowed:
            yield event.plain_result(plugin._refuse_manage())
            return
        target = entry.get("target") or ""
        logger.info(f"[memewiki] 删除别名: {alias}（原指向 {target}）scope={scope or '-'}")
        yield event.plain_result(
            f"已删除{'全局' if is_global else '本群'}别名「{alias}」（原来指向「{target}」）。"
            + plugin._actor_suffix(event, scope)
        )
        return

    is_global = False
    if raw.startswith("全局") and (raw == "全局" or raw[2:3].isspace()):
        is_global = True
        raw = raw[2:].strip()
    elif not scope:
        is_global = True
    if not raw:
        yield event.plain_result("还差叫法。格式：/梗别名 全局 <叫法> <词库标题>")
        return
    parts = raw.split(maxsplit=1)
    alias = parts[0].strip().strip("：:，,")
    target = parts[1].strip() if len(parts) > 1 else ""
    target = target.strip().strip("「」『』\"'“”")
    if not target:
        yield event.plain_result("还差词库标题。格式：/梗别名 <叫法> <词库标题>\n例：/梗别名 mj MJ")
        return
    if not (1 < len(alias) <= 16):
        yield event.plain_result("叫法要 2–16 个字。")
        return
    if alias == target:
        yield event.plain_result("叫法和标题一样，就不用加别名了。")
        return
    if await asyncio.to_thread(plugin._title_exists, alias):
        yield event.plain_result(f"「{alias}」本身就是词库标题，直接说就能查到，不用加别名。")
        return
    if not await asyncio.to_thread(plugin._title_exists, target):
        near = await asyncio.to_thread(plugin._search_titles, target, 3)
        hint = f"\n相近的有：{'、'.join(near)}" if near else ""
        yield event.plain_result(f"词库里没有「{target}」这个标题，别名就没法指过去。{hint}")
        return

    if is_global and not plugin._may_manage(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return

    uid, nick = plugin._sender_identity(event)
    async with plugin._aliases_lock:
        bucket = plugin._aliases if is_global else plugin._aliases_bucket(scope)
        existed = alias in bucket
        bucket[alias] = {
            "target": target,
            "author": uid,
            "author_name": nick,
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        await plugin._persist_aliases()
        count = len(bucket)
    where = "全局" if is_global else "本群"
    logger.info(
        f"[memewiki] {'更新' if existed else '新增'}别名: {alias} → {target} "
        f"by {uid}({nick}) scope={scope or '-'} global={is_global}"
    )
    yield event.plain_result(
        f"已{'更新' if existed else '记下'}{where}别名「{alias}」→「{target}」\n"
        f"以后有人只说「{alias}」，就按「{target}」这条词条理解。共 {count} 条{where}别名。"
        + plugin._actor_suffix(event, scope)
    )


async def _alias_upload_flow(
    plugin,
    event: AstrMessageEvent,
    scope: str,
    rest: str,
    *,
    asyncio,
    prune_timed_cache,
    time,
):
    """把本地全局别名提交成站上 edit 请求：先清单，再「确认」。"""
    alias_arg = (rest or "").strip()
    confirmed = False
    if alias_arg.startswith("确认"):
        confirmed = True
        alias_arg = alias_arg[2:].strip()
    targets = [
        part.strip()
        for part in re.split(r"[,，、\s]+", alias_arg)
        if part.strip()
    ]
    pending = await asyncio.to_thread(plugin._alias_pending, targets)
    if not pending:
        if targets:
            yield event.plain_result(
                "这几条没有待上传的本地别名（可能已提交、目标已下架，或不是全局别名）。"
            )
        else:
            yield event.plain_result(
                "没有待上传的全局别名。先用 /梗别名 全局 <叫法> <标题> 加几条。"
            )
        return
    blocked = await asyncio.to_thread(plugin._require_contrib, scope)
    if blocked:
        yield event.plain_result(blocked)
        return
    if not plugin._contribute_admin(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return
    uid, _nick = plugin._sender_identity(event)
    key = f"{scope or 'global'}|{uid}"
    if confirmed:
        cached = plugin._contrib_confirm.pop(key, None)
        if not cached or cached[0] < time.monotonic():
            yield event.plain_result("确认过期了，请重新发 /梗别名 上传 看一眼清单。")
            return
        if not targets:
            targets = [str(item) for item in (cached[1].get("targets") or [])]
            pending = await asyncio.to_thread(plugin._alias_pending, targets)
            if not pending:
                yield event.plain_result("这批别名状态变了，没有可上传的了。")
                return
    used = await asyncio.to_thread(plugin._quota_count, 24)
    if used >= 100:
        yield event.plain_result("今天的投稿配额用完了（100 条/天），明天再试。")
        return
    remaining = 100 - used
    daily = int(plugin._cfg("alias_upload_daily", 5) or 0)
    if daily > 0 and len(pending) > daily:
        yield event.plain_result(
            f"一次最多上传 {daily} 条词条（现在 {len(pending)} 条），分批发吧。"
        )
        return
    if len(pending) > remaining:
        yield event.plain_result(
            f"今天只剩 {remaining} 条配额，这批有 {len(pending)} 条，整批不发；明天再试。"
        )
        return
    if not confirmed:
        now = time.monotonic()
        plugin._contrib_confirm[key] = (now + 120, {"targets": targets})
        if len(plugin._contrib_confirm) > plugin._CONTRIB_CONFIRM_MAX:
            prune_timed_cache(plugin._contrib_confirm, now, plugin._CONTRIB_CONFIRM_MAX)
        lines = ["将上传这些全局别名（一条词条一次请求）："]
        for target, aliases in pending.items():
            head = "、".join(aliases[:6])
            if len(aliases) > 6:
                head += "…"
            lines.append(f"· {target}：{head}")
        lines.append("确认发 /梗别名 上传 确认（120 秒内有效）")
        yield event.plain_result("\n".join(lines))
        return
    token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
    if not token:
        yield event.plain_result("投稿凭证不见了，请管理员检查 credentials.json。")
        return
    async for item in plugin._alias_upload_execute(event, scope, uid, pending, token):
        yield item


async def _alias_upload_core(
    plugin,
    scope: str,
    uid: str,
    pending: dict,
    token: str,
    *,
    asyncio,
    integration_entry_path,
    public_memes_path,
    time,
) -> dict:
    ok = 0
    skipped: list[str] = []
    failed: list[str] = []
    stop_reason = ""
    queued: dict[tuple[str, str], str] = {}

    def record_queued(request_id, idem, target, slug):
        plugin._submission_add(request_id, idem, "alias", target, scope, "queued", slug)
        plugin._quota_add("alias", uid)

    for target, aliases in pending.items():
        slug = await asyncio.to_thread(plugin._slug_of, target)
        if await asyncio.to_thread(plugin._terms_recycled, (target, slug)):
            skipped.append(f"{target}（已在档案回收站）")
            continue
        if not slug:
            skipped.append(f"{target}（词库里找不到）")
            continue
        status, data = await plugin._wiki_request(
            "GET",
            public_memes_path,
            params={"q": target, "limit": 3},
            token=token,
            timeout=8.0,
            terms=(target, slug),
        )
        if data.get("recycle_blocked"):
            skipped.append(f"{target}（已回收或删除/同步锁忙，本次未上传）")
            continue
        if status in (401, 403):
            if token:
                await asyncio.to_thread(plugin._mark_token_invalid, token)
            stop_reason = "投稿凭证失效，已停止"
            break
        if status == 429:
            stop_reason = "站方限流（429），已停止，剩下的留到明天"
            break
        if status == 0 or status >= 500:
            stop_reason = "站方暂时不可用，已停止"
            break
        item = None
        for candidate in data.get("items") or []:
            if isinstance(candidate, dict) and str(candidate.get("title") or "") == target:
                item = candidate
                break
        if not item:
            skipped.append(f"{target}（站上还查不到）")
            continue
        existing = [str(value) for value in (item.get("aliases") or [])]
        added = [alias for alias in aliases if alias not in existing]
        if not added:
            skipped.append(f"{target}（站上都有了）")
            continue
        merged = plugin._merge_list(existing, added)
        if merged is None:
            skipped.append(f"{target}（站上别名已满 30 个）")
            continue
        idem = hashlib.sha256(
            f"{slug}|{','.join(sorted(added))}".encode("utf-8")
        ).hexdigest()[:40]
        payload = {
            "kind": "edit",
            "entry_slug": slug,
            "changes": {"aliases": merged},
            "reason": "群友反馈常用叫法搜不到，补充别名",
            "search_query": added[0],
        }
        st, resp = await plugin._wiki_request(
            "POST",
            integration_entry_path,
            payload,
            token=token,
            idem=idem,
            timeout=15.0,
            terms=(target, slug),
        )
        if resp.get("recycle_blocked"):
            skipped.append(f"{target}（已回收或删除/同步锁忙，本次未上传）")
            continue
        if st in (401, 403):
            if token:
                await asyncio.to_thread(plugin._mark_token_invalid, token)
            stop_reason = "投稿凭证失效，已停止"
            break
        if st == 429:
            stop_reason = "站方限流（429），已停止，剩下的留到明天"
            break
        if st == 202:
            request_id = str(resp.get("request_id") or "")
            await asyncio.to_thread(record_queued, request_id, idem, target, slug)
            queued.update(((target, alias), request_id) for alias in added)
            ok += 1
            continue
        if 400 <= st < 500:
            failed.append(f"{target}（HTTP {st}）")
            continue
        stop_reason = "站方暂时不可用，已停止"
        break
    if queued:
        async with plugin._aliases_lock:
            now = time.strftime("%Y-%m-%d %H:%M:%S")
            touched = False
            for (target, alias), request_id in queued.items():
                entry = plugin._alias_entry(plugin._aliases.get(alias))
                upload = entry.get("upload")
                # 上游等待期间可能已经换目标或提交；只标记仍待上传的原指向。
                if entry.get("target") != target or entry.get("stale"):
                    continue
                if isinstance(upload, dict) and str(upload.get("state") or "local") != "local":
                    continue
                entry["upload"] = {"state": "queued", "request_id": request_id, "at": now}
                plugin._aliases[alias] = entry
                touched = True
            if touched:
                await plugin._persist_aliases()
    return {
        "ok": ok,
        "skipped": skipped,
        "failed": failed,
        "stop_reason": stop_reason,
    }


async def _alias_upload_execute(
    plugin,
    event: AstrMessageEvent,
    scope: str,
    uid: str,
    pending: dict,
    token: str,
):
    result = await plugin._alias_upload_core(scope, uid, pending, token)
    ok = int(result.get("ok") or 0)
    skipped = list(result.get("skipped") or [])
    failed = list(result.get("failed") or [])
    stop_reason = str(result.get("stop_reason") or "")
    lines: list[str] = []
    if ok:
        lines.append(f"已提交 {ok} 条词条的别名，等待审核。")
    if skipped:
        head = "；".join(skipped[:6])
        if len(skipped) > 6:
            head += "…"
        lines.append("跳过：" + head)
    if failed:
        lines.append("失败：" + "；".join(failed[:6]))
    if stop_reason:
        lines.append(stop_reason)
    if not lines:
        lines.append("这批没有可上传的别名。")
    lines.append("审核结果可发 /梗投稿 查看。")
    yield event.plain_result("\n".join(lines))


async def _persist_aliases(plugin, *, aliases_io) -> None:
    """调用方持有 _aliases_lock，直到线程写完才允许下一次变更或重载。"""
    plugin._invalidate_recycle_index()  # 内存已变更，不等写盘线程启动才作废旧图。
    try:
        await aliases_io(plugin._save_aliases)
    finally:
        plugin._invalidate_term_cache()


async def _delete_saved_alias(plugin, scope: str, alias: str) -> tuple[str, int] | None:
    async with plugin._aliases_lock:
        bucket = plugin._aliases_groups.get(scope) if scope else plugin._aliases
        if not isinstance(bucket, dict) or alias not in bucket:
            return None
        target = plugin._alias_target(alias, scope, bucket=bucket)
        bucket.pop(alias)
        await plugin._persist_aliases()
        return target, len(bucket)


def _alias_pending_items(plugin) -> list[dict]:
    return [
        {
            "target": target,
            "slug": plugin._slug_of(target),
            "aliases": list(aliases),
            "count": len(aliases),
        }
        for target, aliases in plugin._alias_pending().items()
    ]


def _alias_pending(plugin, targets: list[str] | None = None, *, logger) -> dict[str, list[str]]:
    """待上传的全局别名：upload.state 缺失按 local 算；群别名不上传。"""
    wanted = {str(t).strip() for t in (targets or []) if str(t).strip()}
    pending: dict[str, list[str]] = {}
    try:
        path = getattr(plugin, "_archive_path", None)
        tombstones = plugin._recycle_tombstones(path) if path else frozenset()
    except (OSError, sqlite3.Error) as exc:
        logger.warning(f"[memewiki] 无法读取待传别名的回收键: {exc}")
        return pending
    for alias, value in plugin._aliases.copy().items():
        entry = plugin._alias_entry(value)
        target = str(entry.get("target") or "")
        if (not target or entry.get("stale") or (wanted and target not in wanted)
                or not plugin._recycle_keys(target).isdisjoint(tombstones)):
            continue
        upload = entry.get("upload") if isinstance(entry.get("upload"), dict) else {}
        if str(upload.get("state") or "local") != "local":
            continue
        pending.setdefault(target, []).append(alias)
    return {target: sorted(aliases) for target, aliases in sorted(pending.items())}


def _contrib_counts(plugin, *, logger) -> dict[str, int]:
    conn = None
    counts: dict[str, int] = {}
    try:
        conn = plugin._submissions_conn()
        for row in conn.execute(
            "SELECT status, COUNT(*) FROM submissions GROUP BY status"
        ).fetchall():
            counts[str(row[0] or "")] = int(row[1] or 0)
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 读取投稿统计失败: {exc}")
    finally:
        if conn is not None:
            conn.close()
    return counts


def _parse_expires(value: Any) -> float:
    """expires_at 兼容 ISO 字符串与 epoch 秒；解析失败返回 0。"""
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value or "").strip()
    if not text:
        return 0.0
    try:
        return float(text)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        pass
    try:
        return parsedate_to_datetime(text).timestamp()
    except (TypeError, ValueError):
        return 0.0


def _credentials_lock(plugin):
    """凭证读写的进程内互斥锁；Probe/旧实例没有该属性时惰性补上。"""
    lock = getattr(plugin, "_credentials_lock", None)
    if lock is None:
        # RLock：_mark_token_invalid 持锁期间会回调 plugin._write_credentials，同线程可重入。
        lock = plugin.__dict__.setdefault("_credentials_lock", threading.RLock())
    return lock


def _read_credentials(plugin, *, logger) -> dict:
    with _credentials_lock(plugin):
        try:
            raw = json.loads(plugin._credentials_path.read_text(encoding="utf-8-sig"))
        except FileNotFoundError:
            return {}
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 读取投稿凭证失败: {exc}")
            return {}
        return raw if isinstance(raw, dict) else {}


def _write_credentials(plugin, data: dict, *, write_text) -> None:
    with _credentials_lock(plugin):
        write_text(plugin._credentials_path, json.dumps(data, ensure_ascii=False, indent=2))


def _mark_token_invalid(plugin, failed_token: str = "", *, logger) -> None:
    """标记失效；failed_token 非空时只在它仍是当前 token 时才写（防轮换后误杀新凭证）。"""
    with _credentials_lock(plugin):
        try:
            raw = plugin._read_credentials()
        except Exception:  # noqa: BLE001
            return
        if not isinstance(raw, dict) or not raw or raw.get("token_invalid"):
            return
        current = str(raw.get("token") or "")
        if failed_token and current != failed_token:
            return
        raw = dict(raw)
        raw["token_invalid"] = True
        try:
            plugin._write_credentials(raw)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 标记投稿凭证失效失败: {exc}")


def _credential_state(plugin, *, time) -> dict:
    data = plugin._read_credentials()
    token = str(data.get("token") or "")
    exp = plugin._parse_expires(data.get("expires_at"))
    now = time.time()
    return {
        "connected": bool(token),
        "client_id": data.get("client_id"),
        "name": str(data.get("name") or ""),
        "expires_at": exp,
        "expires_in_days": max(0, int((exp - now) // 86400)) if exp else 0,
        "expired": bool(exp and exp <= now),
        "token_invalid": bool(data.get("token_invalid")),
        "token_masked": ("••••" + token[-4:]) if token else "",
    }


def _contribute_on(plugin, scope: str = '') -> bool:
    if scope:
        override = plugin._group_setting(scope, "contribute", None)
        if override is not None:
            return plugin._truthy(override, False)
    return plugin._truthy(plugin._cfg("contribute_enable", False), False)


def _contribute_admin(plugin, event, scope: str = '') -> bool:
    if not plugin._truthy(plugin._cfg("contribute_admin_only", True), True):
        return True
    try:
        return bool(event.is_admin())
    except Exception:  # noqa: BLE001
        return False


def _require_contrib(plugin, scope: str = '', *, logger) -> str:
    if not plugin._contribute_on(scope):
        return (
            "投稿回流没开。管理员可在插件配置里打开「开启投稿回流」"
            "（contribute_enable），再试。"
        )
    state = plugin._credential_state()
    if not state["connected"]:
        return "还没连接梗Wiki（缺 credentials.json），请管理员先配置投稿凭证。"
    if state["token_invalid"]:
        return "投稿凭证失效了，请管理员重新领取/轮换后再试。"
    if state["expired"]:
        return "投稿凭证已过期（90 天），请管理员重新领取后再试。"
    if 0 < state["expires_in_days"] <= 7:
        logger.warning(
            f"[memewiki] 投稿凭证 {state['expires_in_days']} 天后到期，请及时 rotate"
        )
    return ""


def _terms_recycled(plugin, terms: tuple[str, ...], *, logger) -> bool:
    try:
        return any(plugin._recycled(term) for term in terms if term)
    except (OSError, ValueError, sqlite3.Error) as exc:
        logger.warning(f"[memewiki] 回收站读取失败，本次不外调: {exc}")
        return True


async def _wiki_request(
    plugin,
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
    asyncio,
    logger,
    ua,
    wiki_origin,
) -> tuple[int, dict]:
    """调站方接口；本地 recycle_blocked 表示请求确定未发出（或 GET 结果已丢弃）。"""
    url = wiki_origin + path
    headers = {"User-Agent": ua, "Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if idem:
        headers["Idempotency-Key"] = idem
    is_post = method == "POST"
    blocked = "词条已回收或删除/同步锁忙，本次未请求"

    def check_before_request() -> str:
        if plugin._terms_recycled(terms):
            return blocked
        if not is_post:
            return ""
        # 最终提交只在短锁内放行；退出文件锁后发起请求，不持锁等待网络。
        try:
            with plugin._term_permit(*terms) as allowed:
                if not allowed:
                    return blocked
                if archive_version is not None:
                    term, version = archive_version
                    material = plugin._archive_material(term)
                    if not material or material["version"] != version:
                        return "档案已回收或更新，本次未提交审核"
        except (OSError, ValueError, sqlite3.Error) as exc:
            logger.warning(f"[memewiki] 投稿许可不可用: {exc}")
            return blocked
        return ""

    if terms and await asyncio.to_thread(plugin._terms_recycled, terms):
        return 0, {"error": blocked, "recycle_blocked": True}
    session = await plugin._get_session()
    previous = None
    for attempt in range(2):
        if terms:
            denied = await asyncio.to_thread(check_before_request)
            if denied:
                # 首次 POST 若已尝试，后一次被拦也不能声称「未发送」。
                if is_post and previous is not None:
                    return previous
                return 0, {"error": denied, "recycle_blocked": True}
        try:
            async with session.request(
                method,
                url,
                json=payload,
                params=params,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as resp:
                text = await resp.text()
                data: dict = {}
                if text:
                    try:
                        parsed = json.loads(text)
                    except ValueError:
                        data = {"raw": text[:300]}
                    else:
                        data = parsed if isinstance(parsed, dict) else {"raw": parsed}
                        data.pop("recycle_blocked", None)  # 该标记只能由本地门禁发出。
                status = resp.status
        except Exception as exc:  # noqa: BLE001
            status, data = 0, {"error": f"{type(exc).__name__}: {exc}"}
        if not is_post and terms and await asyncio.to_thread(plugin._terms_recycled, terms):
            return 0, {"error": blocked, "recycle_blocked": True}
        if attempt == 1 or 0 < status < 500:
            return status, data
        previous = status, data
        await asyncio.sleep(0.5)
    return 0, {"error": "请求失败"}


async def _public_lookup(plugin, title: str, *, public_memes_path) -> tuple[str, dict | None]:
    """站上查重：hit / miss / error。

    404 与「200 但没有精确命中」都算 miss；超时、5xx、网络异常算 error，
    调用方必须放弃上传——宁可让人再发一次，也不赌出一个重复词条。
    """
    status, data = await plugin._external_for_term(title, lambda: plugin._wiki_request(
        "GET", public_memes_path, params={"q": title, "limit": 5}, timeout=8.0, terms=(title,)
    ), (0, {}))
    if status == 0:
        return "error", None
    if status == 404:
        return "miss", None
    if status != 200:
        return "error", None
    for item in data.get("items") or []:
        if isinstance(item, dict) and plugin._hit_exact(item, title):
            return "hit", item
    return "miss", None


def _submissions_conn(plugin):
    return plugin._store_conn(plugin._submissions_path, plugin._init_submissions_schema, row_factory=sqlite3.Row)


def _init_submissions_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        BEGIN IMMEDIATE;
        CREATE TABLE IF NOT EXISTS submissions (
            request_id TEXT PRIMARY KEY,
            idem_key   TEXT NOT NULL,
            kind       TEXT NOT NULL,
            title      TEXT NOT NULL,
            scope      TEXT NOT NULL,
            status     TEXT NOT NULL,
            entry_slug TEXT NOT NULL DEFAULT '',
            review_note TEXT NOT NULL DEFAULT '',
            content_md TEXT NOT NULL DEFAULT '',
            source     TEXT NOT NULL DEFAULT 'command',
            created_at REAL NOT NULL,
            checked_at REAL NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS video_operations (
            video TEXT PRIMARY KEY, idem_key TEXT NOT NULL, reason TEXT NOT NULL,
            scope TEXT NOT NULL, uid TEXT NOT NULL, request_id TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'pending', created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS quota (
            kind TEXT NOT NULL,
            ts   REAL NOT NULL,
            uid  TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS idx_submissions_created
            ON submissions(created_at);
        CREATE INDEX IF NOT EXISTS idx_quota_ts ON quota(ts);
        """
    )
    cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(quota)")}
    if "uid" not in cols:
        conn.execute("ALTER TABLE quota ADD COLUMN uid TEXT NOT NULL DEFAULT ''")
    sub_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(submissions)")}
    if "source" not in sub_cols:
        conn.execute(
            "ALTER TABLE submissions ADD COLUMN source TEXT NOT NULL DEFAULT 'command'"
        )
    if "review_note" not in sub_cols:
        conn.execute(
            "ALTER TABLE submissions ADD COLUMN review_note TEXT NOT NULL DEFAULT ''"
        )
    if "content_md" not in sub_cols:
        conn.execute(
            "ALTER TABLE submissions ADD COLUMN content_md TEXT NOT NULL DEFAULT ''"
        )


def _submission_find_idem(plugin, idem: str) -> dict | None:
    if not idem:
        return None
    conn = plugin._submissions_conn()
    try:
        row = conn.execute(
            "SELECT * FROM submissions WHERE idem_key = ? ORDER BY created_at DESC LIMIT 1",
            (idem,),
        ).fetchone()
    except sqlite3.Error:
        row = None
    finally:
        conn.close()
    return dict(row) if row else None


def _submission_by_prefix(plugin, prefix: str) -> list[dict]:
    prefix = (prefix or "").strip()
    if not prefix:
        return []
    conn = plugin._submissions_conn()
    try:
        rows = conn.execute(
            "SELECT * FROM submissions WHERE request_id LIKE ? "
            "ORDER BY created_at DESC LIMIT 2",
            (prefix + "%",),
        ).fetchall()
    except sqlite3.Error:
        rows = []
    finally:
        conn.close()
    return [dict(row) for row in rows]


def _submission_add(
    plugin,
    request_id: str,
    idem: str,
    kind: str,
    title: str,
    scope: str,
    status: str,
    entry_slug: str = '',
    source: str = 'command',
    content_md: str = '',
    *,
    logger,
    time,
) -> None:
    conn = plugin._submissions_conn()
    try:
        conn.execute(
            "INSERT OR REPLACE INTO submissions"
            " (request_id, idem_key, kind, title, scope, status, entry_slug, source,"
            "  content_md, created_at, checked_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,0)",
            (
                request_id,
                idem,
                kind,
                title,
                scope,
                status,
                entry_slug,
                source,
                content_md,
                time.time(),
            ),
        )
        conn.commit()
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 写投稿记录失败: {exc}")
    finally:
        conn.close()


def _submission_update(
    plugin,
    request_id: str,
    status: str,
    entry_slug: str = '',
    review_note: str | None = None,
    *,
    logger,
    time,
) -> None:
    conn = plugin._submissions_conn()
    try:
        if review_note is None:
            conn.execute(
                "UPDATE submissions SET status = ?, entry_slug = ?, checked_at = ?"
                " WHERE request_id = ?",
                (status, entry_slug or "", time.time(), request_id),
            )
        else:
            conn.execute(
                "UPDATE submissions SET status = ?, entry_slug = ?, review_note = ?,"
                " checked_at = ? WHERE request_id = ?",
                (status, entry_slug or "", review_note, time.time(), request_id),
            )
        conn.commit()
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 更新投稿记录失败: {exc}")
    finally:
        conn.close()


def _submission_recent(plugin, limit: int = 10) -> list[dict]:
    limit = max(1, min(int(limit or 10), 200))
    conn = plugin._submissions_conn()
    try:
        rows = conn.execute(
            "SELECT * FROM submissions ORDER BY created_at DESC LIMIT ?", (limit,)
        ).fetchall()
    except sqlite3.Error:
        rows = []
    finally:
        conn.close()
    return [dict(row) for row in rows]


def _submission_prune_synced(plugin, *, logger) -> int:
    """词库更新成功后，只删「已确认进站」的投稿记录。

    上传的梗先在本地留着，等下一次词库更新确认站上已收录再删。
    判据是更新后的 memes 表：
    - `create`：标题已出现在词库 → 收录成功，删记录；
    - `alias` / `keyword`：状态为 approved 且 entry_slug 已在词库 → 删记录。
    其余（排队、待补充、被拒、暂时查不到）一律保留，方便重投和查进度。
    """
    db = getattr(plugin, "_db", None)
    conn = db() if callable(db) else None
    if conn is None:
        return 0
    try:
        titles = {
            str(row[0] or "").strip().casefold()
            for row in conn.execute("SELECT title FROM memes")
        }
        slugs = {
            str(row[0] or "").strip()
            for row in conn.execute("SELECT slug FROM memes")
        }
    except sqlite3.Error:
        return 0
    finally:
        conn.close()
    if not titles and not slugs:
        return 0
    sub = plugin._submissions_conn()
    try:
        rows = sub.execute(
            "SELECT request_id, kind, title, status, entry_slug FROM submissions"
        ).fetchall()
        dead: list[str] = []
        for row in rows:
            rid = str(row[0] or "")
            kind = str(row[1] or "")
            title = str(row[2] or "").strip().casefold()
            status = str(row[3] or "")
            slug = str(row[4] or "").strip()
            if kind == "create" and title and title in titles:
                dead.append(rid)
            elif kind in ("alias", "keyword") and status == "approved" and slug and slug in slugs:
                dead.append(rid)
        for rid in dead:
            sub.execute("DELETE FROM submissions WHERE request_id = ?", (rid,))
        if dead:
            sub.commit()
        return len(dead)
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 清理已收录投稿失败: {exc}")
        return 0
    finally:
        sub.close()


def _quota_add(plugin, kind: str, uid: str = '', *, logger, time) -> None:
    conn = plugin._submissions_conn()
    try:
        conn.execute(
            "INSERT INTO quota (kind, ts, uid) VALUES (?,?,?)",
            (kind, time.time(), uid or ""),
        )
        conn.commit()
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 写投稿配额失败: {exc}")
    finally:
        conn.close()


def _quota_count(plugin, hours: float = 24.0, uid: str = '', *, time) -> int:
    since = 0.0 if hours <= 0 else time.time() - hours * 3600
    conn = plugin._submissions_conn()
    try:
        if uid:
            row = conn.execute(
                "SELECT COUNT(*) FROM quota WHERE ts >= ? AND uid = ?", (since, uid)
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) FROM quota WHERE ts >= ?", (since,)
            ).fetchone()
        return int(row[0]) if row else 0
    except sqlite3.Error:
        return 0
    finally:
        conn.close()


def _contrib_quota_block(plugin, uid: str) -> str:
    """本地 24h 滑动窗口：全站 100/天，超 80 提示；未开「仅管理员」时再限每人。"""
    used = plugin._quota_count(24)
    if used >= 100:
        return "今天的投稿配额用完了（全接入方 100 条/天），明天再试。"
    if not plugin._truthy(plugin._cfg("contribute_admin_only", True), True):
        daily = int(plugin._cfg("contribute_daily_per_user", 3) or 0)
        if daily > 0 and uid:
            mine = plugin._quota_count(24, uid)
            if mine >= daily:
                return f"你今天已经投了 {mine} 条，上限 {daily} 条，明天再试。"
    return ""


async def _contrib_create_core(
    plugin,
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
    *,
    asyncio,
    integration_entry_path,
) -> tuple[dict, int]:
    """新词条投稿的共用核心：档案门禁、查重、站方回执只此一份。"""
    terms = (archive_term, title)

    def checked_material() -> tuple[bool, dict | None]:
        if plugin._terms_recycled(terms):
            return False, None
        if not archive_term:
            return True, None
        material = plugin._archive_material(archive_term)
        return bool(material and material["version"] == version), material

    conflict = (
        "档案已回收或更新，请重新打开后投稿" if archive_term else "词条已回收，本次未提交审核"
    )
    allowed, material = await asyncio.to_thread(checked_material)
    if not allowed:
        return {"status": "error", "message": conflict}, 409
    try:
        picked_tags = metadata_values(
            tags if tags is not None else (material["tags"] if material else []), "标签"
        )
        picked_keywords = metadata_values(
            keywords if keywords is not None else (material["keywords"] if material else []),
            "关键词",
        )
    except ValueError as exc:
        return {"status": "error", "message": str(exc)}, 400
    err = plugin._validate_contribution(title, body)
    if err:
        return {"status": "error", "message": err}, 400
    blocked = await asyncio.to_thread(plugin._require_contrib, scope)
    if blocked:
        return {"status": "error", "message": blocked}, 400
    quota = await asyncio.to_thread(plugin._contrib_quota_block, quota_uid)
    if quota:
        return {"status": "error", "message": quota}, 429
    hit = await asyncio.to_thread(plugin._local_match, title, scope)
    if hit:
        return {"status": "error", "message": f"词库里已经有了：《{hit}》"}, 409
    if archive_term:
        state, item = await plugin._external_for_term(
            archive_term, lambda: plugin._public_lookup(title), ("error", {})
        )
    else:
        state, item = await plugin._public_lookup(title)
    allowed, _ = await asyncio.to_thread(checked_material)
    if not allowed:
        return {"status": "error", "message": conflict}, 409
    if state == "hit":
        slug = str(item.get("slug") or "") if isinstance(item, dict) else ""
        if slug:
            with contextlib.suppress(Exception):
                if archive_term:
                    await plugin._external_for_term(
                        archive_term, lambda: plugin._detail_cached(slug)
                    )
                else:
                    await plugin._detail_cached(slug)
        return (
            {"status": "error", "message": f"站上已经收录了「{title}」，不用重复投稿"},
            409,
        )
    if state == "error":
        return {"status": "error", "message": "现在连不上梗Wiki，60 秒后再试"}, 502
    token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
    if not token:
        return {
            "status": "error",
            "message": "读取投稿凭证失败，本次没有提交；请稍后重试，若持续失败请管理员检查 credentials.json。",
        }, 503
    idem = hashlib.sha256(os.urandom(16)).hexdigest()[:40]
    payload = {
        "kind": "create",
        "changes": {
            "title": title,
            "content_md": body,
            "tags_csv": ",".join(picked_tags),
            "keywords": picked_keywords,
        },
        "reason": reason,
    }
    status, resp = await plugin._wiki_request(
        "POST",
        integration_entry_path,
        payload,
        token=token,
        idem=idem,
        timeout=15.0,
        terms=terms,
        archive_version=(archive_term, version) if archive_term else None,
    )
    if resp.get("recycle_blocked"):
        message = str(resp.get("error") or "词条已回收或删除/同步锁忙，本次未提交审核")
        return {"status": "error", "message": message}, 409
    if status in (401, 403):
        if token:
            await asyncio.to_thread(plugin._mark_token_invalid, token)
        return {"status": "error", "message": "投稿凭证失效"}, 401
    if status == 429:
        return {"status": "error", "message": "站方限流（429），稍后再试"}, 429
    if status == 409:
        return {"status": "error", "message": "这个标题正在审核或已存在"}, 409
    if status == 202:
        request_id = str(resp.get("request_id") or "")
        duplicate = bool(resp.get("duplicate"))
        if duplicate:
            old = await asyncio.to_thread(plugin._submission_find_idem, idem)
            if old:
                request_id = str(old.get("request_id") or request_id)
        await asyncio.to_thread(
            plugin._submission_add,
            request_id,
            idem,
            "create",
            title,
            scope,
            "queued",
            source=source,
            content_md=body,
        )
        await asyncio.to_thread(plugin._quota_add, "create", quota_uid)
        return {
            "status": "ok",
            "request_id": request_id,
            "short_id": plugin._short_id(request_id),
            "duplicate": duplicate,
            "message": "已提交，等待审核",
        }, 200
    if status == 0 or status >= 500:
        return {"status": "error", "message": "站方暂时不可用，这次没提交成功"}, 502
    message = str(resp.get("detail") or resp.get("message") or "").strip()
    return {"status": "error", "message": message or f"站方返回 {status}"}, 400


def _video_prepare(
    plugin,
    video: str,
    reason: str,
    scope: str,
    uid: str,
    *,
    time,
) -> tuple[dict | None, int | None, str]:
    """持久化一个新幂等操作及其配额；重试原操作不再预占。"""
    with contextlib.closing(plugin._submissions_conn()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT * FROM video_operations WHERE video=?", (video,)).fetchone()
        if row:
            return dict(row), None, ""
        quota = plugin._contrib_quota_block(uid)
        if quota:
            return None, None, quota
        now = time.time()
        count = conn.execute(
            "SELECT COUNT(*) FROM video_operations WHERE created_at>=?", (now - 86400,)
        ).fetchone()[0]
        if count >= 20:
            return None, None, "视频投稿本地24小时上限20条（含受理未知的保留操作），稍后再试"
        idem = hashlib.sha256(os.urandom(16)).hexdigest()[:40]
        conn.execute(
            "INSERT INTO video_operations(video,reason,scope,uid,idem_key,created_at) VALUES(?,?,?,?,?,?)",
            (video, reason, scope, uid, idem, now),
        )
        quota_rowid = conn.execute(
            "INSERT INTO quota(kind,ts,uid) VALUES('video',?,?)", (now, uid)
        ).lastrowid
        op = {"video": video, "reason": reason, "scope": scope, "uid": uid, "idem_key": idem,
              "created_at": now, "request_id": "", "status": "pending"}
        return op, quota_rowid, ""


def _video_drop_unissued(plugin, op: dict, quota_rowid: int) -> None:
    """仅回滚由本次调用新建且确定未发出的操作及其对应额度。"""
    with contextlib.closing(plugin._submissions_conn()) as conn, conn:
        removed = conn.execute(
            "DELETE FROM video_operations WHERE video=? AND idem_key=? AND status='pending' AND request_id=''",
            (op["video"], op["idem_key"]),
        ).rowcount
        if removed:
            conn.execute(
                "DELETE FROM quota WHERE rowid=? AND kind='video' AND ts=? AND uid=?",
                (quota_rowid, op["created_at"], op["uid"]),
            )


def _video_record_receipt(plugin, op: dict, rid: str, source: str, *, time) -> None:
    """接受回执与操作状态在同一事务写入；无受理编号的明确拒绝仅标记操作。"""
    with contextlib.closing(plugin._submissions_conn()) as conn, conn:
        if not rid:
            conn.execute(
                "UPDATE video_operations SET status='blocked' WHERE video=? AND idem_key=? AND status='pending'",
                (op["video"], op["idem_key"]),
            )
            return
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT OR IGNORE INTO submissions(request_id,idem_key,kind,title,scope,status,source,content_md,created_at)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (rid, op["idem_key"], "video", op["video"], op["scope"], "queued", source,
             json.dumps({"video": op["video"], "reason": op["reason"]}, ensure_ascii=False), time.time()),
        )
        conn.execute(
            "UPDATE video_operations SET request_id=?,status='queued' WHERE video=? AND idem_key=?",
            (rid, op["video"], op["idem_key"]),
        )


async def _submit_video(
    plugin,
    video: str,
    reason: str,
    scope: str,
    uid: str,
    source: str,
    *,
    asyncio,
    integration_video_path,
) -> tuple[dict, int]:
    """一次显式投稿的key/body先落盘；未知受理状态只用原请求重试。"""
    blocked = await asyncio.to_thread(plugin._require_contrib, scope)
    if blocked:
        return {"status":"error", "message":blocked}, 400
    video, reason = video.strip(), reason.strip()
    match = re.fullmatch(r"BV[0-9A-Za-z]{10}", video)
    if not match:
        match = re.fullmatch(r"https://(?:www\.)?bilibili\.com/video/(BV[0-9A-Za-z]{10})/?(?:[?][^\s#]*)?(?:#[^\s]*)?", video)
        if not match:
            return {"status":"error", "message":"请填写有效BV号或 https://www.bilibili.com/video/BV… 链接"}, 400
        video = match.group(1)
    if not 1 <= len(reason) <= 2000:
        return {"status":"error", "message":"提交理由须为 1–2000 字"}, 400
    if await asyncio.to_thread(plugin._terms_recycled, (video,)):
        return {"status":"error", "message":"该视频关联档案已回收，本次不提交"}, 409
    lock = getattr(plugin, "_video_submit_lock", None)
    if lock is None:
        plugin._video_submit_lock = lock = asyncio.Lock()
    async with lock:
        # 工作线程不能被 CancelledError 中断；若还未提交就取消，收完预占再回滚。
        reserve = asyncio.create_task(asyncio.to_thread(plugin._video_prepare, video, reason, scope, uid))
        try:
            op, quota_rowid, quota = await asyncio.shield(reserve)
        except asyncio.CancelledError:
            op, quota_rowid, _ = await reserve
            if op is not None and quota_rowid is not None:
                await asyncio.to_thread(plugin._video_drop_unissued, op, quota_rowid)
            raise
        if op is None:
            return {"status":"error", "message":quota}, 429
        if op["request_id"]:
            short = plugin._short_id(op["request_id"])
            return {"status":"ok", "duplicate":True, "request_id":op["request_id"], "short_id":short,
                    "message":f"该BV已经提交（编号 {short}），不重复投递。跟进：/梗投稿 状态 {short}"}, 200
        if op["status"] != "pending":
            return {"status":"error", "message":"该BV上次被站方拒绝或冲突，本地保留记录，请先核查；不强制重跑。"}, 409
        # 相同BV重试忽略新理由，绝不变更原body或幂等键。
        token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
        if not token:
            return {
                "status": "error",
                "message": "读取投稿凭证失败，暂时无法提交；原操作与额度保留，请稍后重试或请管理员检查 credentials.json。",
            }, 503
        code, data = await plugin._wiki_request("POST", integration_video_path,
                    {"video":op["video"], "reason":op["reason"]}, token=token, idem=op["idem_key"],
                    timeout=15.0, terms=(video,))
        if data.get("recycle_blocked"):
            if quota_rowid is not None:
                await asyncio.to_thread(plugin._video_drop_unissued, op, quota_rowid)
            return {"status":"error", "message":"该视频关联档案已回收或删除/同步锁忙，本次未提交"}, 409
        if code == 202 and str(data.get("request_id") or ""):
            rid = str(data["request_id"])
            await asyncio.to_thread(plugin._video_record_receipt, op, rid, source)
            short = plugin._short_id(rid)
            return {"status":"ok", "request_id":rid, "short_id":short, "duplicate":bool(data.get("duplicate")),
                    "message":f"站方已受理BV解析（编号 {short}），不代表生成完成或发布。跟进：/梗投稿 状态 {short}"}, 200
        if code in (401,403):
            if token:
                await asyncio.to_thread(plugin._mark_token_invalid, token)
            message = "投稿凭证或权限失效，请管理员核查；原操作保留。"
        elif code == 429:
            message = "站方限流（429），稍后重试；原操作与额度保留。"
        elif code == 0 or code >= 500 or code == 202:
            message = "本次受理状态未知，未当作成功；再次提交相同BV将用原key和原理由重试，请勿换入口重复投递。"
        else:
            await asyncio.to_thread(plugin._video_record_receipt, op, "", source)
            message = f"站方拒绝或数据冲突（HTTP {code}），未当作成功，不强制重跑。"
        return {"status":"error", "message":message}, (code if code in (401,403,409,429) else 502 if code == 0 or code >= 500 or code == 202 else 400)


def _video_status_note(data: dict) -> str:
    lines = ["视频解析状态不等于词条发布；需逐条审核并核实公开详情。"]
    task = data.get("video_task")
    if isinstance(task, dict):
        lines.append("解析：" + str(task.get("status") or "未知") + " · 进度 " + str(task.get("progress_pct", "未知")))
    result = data.get("result")
    if isinstance(result, dict) and result.get("message"):
        lines.append(str(result["message"])[:400])
    proposals = data.get("proposals")
    for proposal in proposals[:30] if isinstance(proposals, list) else []:
        if isinstance(proposal, dict):
            lines.append("候选：" + str(proposal.get("title") or proposal.get("entry_slug") or "未命名")[:80]
                         + " · " + str(proposal.get("status") or "未知")[:40]
                         + " · " + str(proposal.get("review_note") or "")[:200]
                         + " · 词条slug：" + str(proposal.get("entry_slug") or "无")[:100])
    return "\n".join(lines)


def _parse_upload(raw: str) -> tuple[str, str]:
    text = (raw or "").strip()
    if "=" not in text:
        return "", ""
    title, body = text.split("=", 1)
    return title.strip(), body.strip()


def _validate_contribution(title: str, body: str) -> str:
    if not title or not body:
        return "格式：/梗上传 <标题>=<正文>（等号前是标题，后面是正文）"
    if "\n" in title or "\r" in title:
        return "标题不能换行；正文可以换行，放在等号后面。"
    if not (2 <= len(title) <= 40):
        return "标题要 2–40 个字。"
    if not (30 <= len(body) <= 4000):
        return "正文要 30–4000 个字（现在 %d 字）。" % len(body)
    return ""


def _merge_list(existing: list[str], new: list[str], cap: int = 30) -> list[str] | None:
    """read-merge-write：保留站上现有顺序，追加新值去重；满了返回 None。"""
    if len(existing) >= cap:
        return None
    merged = [str(value) for value in existing]
    for value in new:
        text = str(value or "").strip()
        if text and text not in merged:
            merged.append(text)
        if len(merged) >= cap:
            break
    return merged


def _split_keywords(raw: str) -> list[str]:
    out: list[str] = []
    for part in re.split(r"[,，、;；\s]+", str(raw or "")):
        word = part.strip()
        if word and word not in out:
            out.append(word)
    return out


def _status_label(plugin, status: str) -> str:
    key = str(status or "").strip().lower()
    return plugin._SUBMIT_LABELS.get(key, key or "未知")


def _short_id(request_id: str) -> str:
    text = str(request_id or "")
    return text[:6] if len(text) > 6 else text


def _slug_of(plugin, title: str) -> str:
    conn = plugin._db()
    if conn is None:
        return ""
    try:
        row = conn.execute(
            "SELECT slug FROM memes WHERE title = ? LIMIT 1", (title,)
        ).fetchone()
        return str(row[0] or "") if row else ""
    except sqlite3.Error:
        return ""
    finally:
        conn.close()


async def contribute_video_cmd(plugin, event: AstrMessageEvent):
    """只转交BV给站方异步解析，不下载视频或调用本地模型。"""
    scope = plugin._scope_of(event)
    if not plugin._contribute_admin(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return
    raw = re.sub(r"^/?梗视频\s*", "", (event.message_str or "").strip())
    parts = raw.split(None, 1)
    if len(parts) != 2:
        yield event.plain_result("用法：/梗视频 <BV号或B站视频链接> <提交理由>；交站方解析，不代表发布。")
        return
    uid, _ = plugin._sender_identity(event)
    result, _status = await plugin._submit_video(parts[0], parts[1], scope, uid, "command")
    yield event.plain_result(result["message"])


async def contribute_upload_cmd(plugin, event: AstrMessageEvent, *, logger):
    """投稿新词条：/梗上传 <标题>=<正文>（进人工审核，不等于已收录）"""
    raw = re.sub(r"^/?梗上传\s*", "", (event.message_str or "").strip())
    scope = plugin._scope_of(event)
    if not plugin._contribute_on(scope):
        yield event.plain_result(
            "投稿回流没开。管理员可在插件配置里打开「开启投稿回流」（contribute_enable）。"
        )
        return
    if not plugin._contribute_admin(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return
    title, body = plugin._parse_upload(raw)
    uid, _nick = plugin._sender_identity(event)
    result, status = await plugin._contrib_create_core(
        title=title,
        body=body,
        scope=scope,
        reason="群友在群里找不到这个词，提交给梗百科",
        quota_uid=uid,
        source="command",
    )
    if status != 200:
        yield event.plain_result(result["message"])
        return
    short = result["short_id"]
    if result.get("duplicate"):
        yield event.plain_result(f"这条你已经提交过了（编号 {short}），还在等审核。")
    else:
        yield event.plain_result(
            "已提交，等待审核（编号 %s）。\n"
            "审核通过后发 /梗 就能查到；跟进进度发 /梗投稿 状态 %s" % (short, short)
        )
    logger.info(f"[memewiki] 投稿已提交 request={result['request_id']} title={title} by {uid}")


async def contribute_keyword_cmd(
    plugin,
    event: AstrMessageEvent,
    *,
    asyncio,
    integration_entry_path,
    logger,
):
    """补充关键词：/梗关键词 <词条>=<词1,词2>（read-merge-write，最多 30 个）"""
    raw = re.sub(r"^/?梗关键词\s*", "", (event.message_str or "").strip())
    scope = plugin._scope_of(event)
    if not plugin._contribute_on(scope):
        yield event.plain_result("投稿回流没开。管理员可在插件配置里打开「开启投稿回流」。")
        return
    if not plugin._contribute_admin(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return
    title, kw_raw = plugin._parse_upload(raw)
    words = plugin._split_keywords(kw_raw)
    if not title or not words:
        yield event.plain_result("格式：/梗关键词 <词库标题>=<相关词1,相关词2>，一次最多 5 个。")
        return
    if not await asyncio.to_thread(plugin._title_exists, title):
        yield event.plain_result(f"词库里没有「{title}」这条，先在本地收录再补关键词。")
        return
    if len(words) > 5:
        yield event.plain_result(f"一次最多 5 个关键词（现在 {len(words)} 个）。")
        return
    bad = [word for word in words if not (2 <= len(word) <= 20)]
    if bad:
        yield event.plain_result("关键词要 2–20 个字：" + "、".join(bad[:5]))
        return
    blocked = await asyncio.to_thread(plugin._require_contrib, scope)
    if blocked:
        yield event.plain_result(blocked)
        return
    uid, _nick = plugin._sender_identity(event)
    quota = await asyncio.to_thread(plugin._contrib_quota_block, uid)
    if quota:
        yield event.plain_result(quota)
        return
    slug = await asyncio.to_thread(plugin._slug_of, title)
    if not slug:
        yield event.plain_result("本地查不到这个词条的 slug，没法提交修改。")
        return
    if await asyncio.to_thread(plugin._terms_recycled, (title, slug)):
        yield event.plain_result("词条已回收，本次未提交关键词。")
        return
    state, item = await plugin._public_lookup(title)
    if await asyncio.to_thread(plugin._terms_recycled, (title, slug)):
        yield event.plain_result("词条已回收，本次未提交关键词。")
        return
    if state == "error":
        yield event.plain_result("现在连不上梗Wiki，60 秒后再试（这次没有提交）。")
        return
    if state != "hit" or not isinstance(item, dict) or str(item.get("title") or "") != title:
        yield event.plain_result(f"站上还没有「{title}」这条，等它被收录后再补关键词。")
        return
    existing = [str(value) for value in (item.get("keywords") or [])]
    added = [word for word in words if word not in existing]
    if not added:
        yield event.plain_result("这几个站上都有了，不用提交。")
        return
    merged = plugin._merge_list(existing, added)
    if merged is None:
        yield event.plain_result(f"站上关键词已经满 30 个了，加不进去：{title}")
        return
    idem = hashlib.sha256(
        f"{slug}|kw|{','.join(sorted(added))}".encode("utf-8")
    ).hexdigest()[:40]
    token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
    if not token:
        yield event.plain_result(
            "读取投稿凭证失败，这次没有提交关键词，请稍后重试或请管理员检查 credentials.json。"
        )
        return
    payload = {
        "kind": "edit",
        "entry_slug": slug,
        "changes": {"keywords": merged},
        "reason": "群友反馈这些词也能叫它，补充关键词",
        "search_query": added[0],
    }
    status, data = await plugin._wiki_request(
        "POST",
        integration_entry_path,
        payload,
        token=token,
        idem=idem,
        timeout=15.0,
        terms=(title, slug),
    )
    if data.get("recycle_blocked"):
        yield event.plain_result("词条已回收或删除/同步锁忙，本次未提交关键词。")
        return
    if status in (401, 403):
        if token:
            await asyncio.to_thread(plugin._mark_token_invalid, token)
        yield event.plain_result("投稿凭证失效了，请管理员重新领取后再试。")
        return
    if status == 429:
        yield event.plain_result("站方限流了（429），过一会儿再试；这次没有提交。")
        return
    if status == 202:
        request_id = str(data.get("request_id") or "")
        await asyncio.to_thread(
            plugin._submission_add, request_id, idem, "keyword", title, scope, "queued", slug
        )
        await asyncio.to_thread(plugin._quota_add, "keyword", uid)
        short = plugin._short_id(request_id)
        yield event.plain_result(
            f"关键词已提交，等待审核（编号 {short}）。跟进发 /梗投稿 状态 {short}"
        )
        logger.info(
            f"[memewiki] 关键词已提交 request={request_id} title={title} words={added}"
        )
        return
    if status == 0 or status >= 500:
        yield event.plain_result("站方暂时不可用，这次没有提交成功，60 秒后再试。")
        return
    message = str(data.get("detail") or data.get("message") or "").strip()
    yield event.plain_result(
        "提交失败（HTTP %d）%s" % (status, f"：{message}" if message else "")
    )


async def contribute_status_cmd(
    plugin,
    event: AstrMessageEvent,
    *,
    asyncio,
    integration_request_path,
    time,
):
    """看自己的投稿：/梗投稿 | /梗投稿 状态 <编号>"""
    raw = re.sub(r"^/?梗投稿\s*", "", (event.message_str or "").strip())
    scope = plugin._scope_of(event)
    if raw.startswith("状态"):
        prefix = raw[2:].strip()
        if not prefix:
            yield event.plain_result("用法：/梗投稿 状态 <编号前几位>")
            return
        rows = await asyncio.to_thread(plugin._submission_by_prefix, prefix)
        if not rows:
            yield event.plain_result(f"本地没有编号以「{prefix}」开头的投稿。")
            return
        if len(rows) > 1:
            options = "、".join(plugin._short_id(row["request_id"]) for row in rows[:4])
            yield event.plain_result(f"编号不唯一：{options}；多给几位再试。")
            return
        record = rows[0]
        request_id = str(record.get("request_id") or "")
        if time.time() - float(record.get("checked_at") or 0) < 10:
            yield event.plain_result("刚查过，10 秒后再试。")
            return
        blocked = await asyncio.to_thread(plugin._require_contrib, scope)
        if blocked:
            yield event.plain_result(blocked)
            return
        token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
        if not token:
            yield event.plain_result(
                "读取投稿凭证失败，暂时查不了投稿状态，请稍后重试或请管理员检查 credentials.json。"
            )
            return
        status, data = await plugin._wiki_request(
            "GET",
            integration_request_path + request_id,
            token=token,
            timeout=10.0,
        )
        if status in (401, 403):
            if token:
                await asyncio.to_thread(plugin._mark_token_invalid, token)
            yield event.plain_result("投稿凭证失效了，请管理员重新领取后再试。")
            return
        if status == 404:
            yield event.plain_result("站方查不到这条投稿（可能已被清理），本地记录保留。")
            return
        if status != 200:
            yield event.plain_result("现在连不上梗Wiki，稍后再试。")
            return
        new_status = str(data.get("status") or record.get("status") or "processing")
        entry_slug = str(data.get("entry_slug") or record.get("entry_slug") or "")
        review_note = str(data.get("review_note") or "").strip()[:600]
        if record.get("kind") == "video":
            review_note = plugin._video_status_note(data)
        await asyncio.to_thread(plugin._submission_update, request_id, new_status, entry_slug, review_note)
        label = plugin._status_label(new_status)
        lines = [
            f"编号 {plugin._short_id(request_id)}《{record.get('title')}》：{label}",
        ]
        if record.get("kind") == "video":
            lines.append(review_note)
        elif new_status == "approved":
            lines.append("已通过，发 /梗 就能查到了。")
        elif new_status == "needs_review":
            lines.append("站方要求补充后再审。")
            if review_note:
                lines.append("审核意见：" + review_note)
            else:
                lines.append("这次站方没返回意见，稍后再查一次状态。")
        elif new_status == "rejected":
            lines.append("这条没通过；可以改改内容再投。")
        elif new_status in ("failed", "cancelled", "revoked"):
            lines.append("这条已结束；需要的话重新提交。")
        yield event.plain_result("\n".join(lines))
        return
    rows = await asyncio.to_thread(plugin._submission_recent, 10)
    if not rows:
        yield event.plain_result(
            "还没有投稿记录。发 /梗上传 <标题>=<正文> 试一条（进人工审核）。"
        )
        return
    lines = ["最近投稿："]
    for row in rows:
        ts = time.strftime("%m-%d %H:%M", time.localtime(float(row.get("created_at") or 0)))
        lines.append(
            "%s  《%s》  %s  %s"
            % (
                plugin._short_id(str(row.get("request_id") or "")),
                row.get("title") or "",
                plugin._status_label(str(row.get("status") or "")),
                ts,
            )
        )
    lines.append("查单条：/梗投稿 状态 <编号>")
    yield event.plain_result("\n".join(lines))


async def feedback_cmd(plugin, event: AstrMessageEvent, *, asyncio):
    """反馈词条问题：/梗反馈 <词条> <问题>（或 <词条>=<新正文>）"""
    raw = re.sub(r"^/?梗反馈\s*", "", (event.message_str or "").strip()).strip()
    scope = plugin._scope_of(event)
    if not plugin._contribute_on(scope):
        yield event.plain_result(
            "投稿回流没开。管理员可在插件配置里打开「开启投稿回流」（contribute_enable）。"
        )
        return
    if not plugin._contribute_admin(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return
    uid, _nick = plugin._sender_identity(event)

    if raw in ("确认", "确定", "提交", "确认提交"):
        record = plugin._feedback_take(scope, uid)
        if not record:
            yield event.plain_result("没有待确认的反馈（清单 5 分钟内有效），重新发 /梗反馈 吧。")
            return
        plugin._feedback_drop(scope, uid)
        async for item in plugin._feedback_submit(event, scope, uid, record):
            yield item
        return
    if raw in ("取消", "算了", "撤销"):
        plugin._feedback_drop(scope, uid)
        yield event.plain_result("已取消，没有提交。")
        return

    if not raw:
        yield event.plain_result(
            "用法：/梗反馈 <词条> <哪里不对>（来源或用法写错都行）\n"
            "或：/梗反馈 <词条>=<改好的正文>\n"
            "发完会先给你看清单，回「确认」才提交审核。"
        )
        return

    title, note, direct = await asyncio.to_thread(plugin._feedback_split, raw)
    if not title:
        yield event.plain_result("没认出词条名。格式：/梗反馈 <词条> <哪里不对>")
        return
    row = await asyncio.to_thread(plugin._entry_row, title)
    if row is None:
        near = await asyncio.to_thread(plugin._search_titles, title, 3)
        hint = f"\n相近的有：{'、'.join(near)}" if near else ""
        yield event.plain_result(f"词库里没有「{title}」这条。{hint}")
        return
    data = await asyncio.to_thread(plugin._db_row_data, row)
    if not data.get("slug"):
        yield event.plain_result(f"「{title}」没有 slug，改不了站上词条。")
        return
    blocked = await asyncio.to_thread(plugin._require_contrib, scope)
    if blocked:
        yield event.plain_result(blocked)
        return
    if await asyncio.to_thread(plugin._terms_recycled, (title, data["slug"])):
        yield event.plain_result("词条已回收，本次不整理或提交反馈。")
        return
    if await asyncio.to_thread(plugin._quota_count, 24) >= 100:
        yield event.plain_result("今天的投稿配额用完了（全接入方 100 条/天），明天再试。")
        return
    if await asyncio.to_thread(plugin._quota_count, 24, uid) >= 10:
        yield event.plain_result("你今天反馈得有点多（上限 10 条），明天再试。")
        return

    new_usage = ""
    new_origin = ""
    if direct:
        new_usage = note.strip()
        if len(new_usage) < 20:
            yield event.plain_result("新正文至少 20 个字；只想说问题就别用等号，直接写问题。")
            return
    else:
        if not note:
            yield event.plain_result(
                "还差一句问题说明。例：/梗反馈 康神开播了 这个用法过时了，现在多指直播翻车"
            )
            return
        proposal = await plugin._feedback_propose(data, note)
        new_usage = str(proposal.get("usage") or "")
        new_origin = str(proposal.get("origin") or "")
        if not new_usage and not new_origin:
            yield event.plain_result(
                "模型这次没看出要改哪一段（或没有可用模型）。可以直接把新正文发我：\n"
                f"/梗反馈 {title}=<新正文>"
            )
            return

    record = {
        "title": title,
        "slug": data["slug"],
        "usage_old": data.get("usage") or "",
        "usage_new": new_usage,
        "origin_old": data.get("origin") or "",
        "origin_new": new_origin,
        "note": note,
        "reason": (
            f"群友反馈词条内容有问题：{note[:80]}"
            if note
            else "群友反馈词条正文有误，提交修正版"
        ),
    }
    plugin._feedback_keep(scope, uid, record)
    blocks = []
    if new_origin:
        blocks.append(
            f"【来源】\n当前：{plugin._clip(record['origin_old'] or '（空）', 120)}\n改为：{new_origin}"
        )
    if new_usage:
        blocks.append(
            f"【用法】\n当前：{plugin._clip(record['usage_old'] or '（空）', 120)}\n改为：{new_usage}"
        )
    detail = f"说明：{note}" if note else "说明：群友直接给的新正文"
    yield event.plain_result(
        f"《{title}》将提交修改\n\n"
        + "\n\n".join(blocks)
        + f"\n\n{detail}\n"
        "回「确认」提交审核，回「取消」放弃（5 分钟内有效）。"
    )


def _feedback_take(plugin, scope: str, uid: str, *, time) -> dict | None:
    key = f"{scope}|{uid}"
    item = plugin._feedback_pending.get(key)
    if not item:
        return None
    ts, record = item
    if time.time() - ts > plugin._FEEDBACK_TTL:
        plugin._feedback_pending.pop(key, None)
        return None
    return record


def _feedback_keep(plugin, scope: str, uid: str, record: dict, *, prune_timed_cache, time) -> None:
    now = time.time()
    plugin._feedback_pending[f"{scope}|{uid}"] = (now, record)
    if len(plugin._feedback_pending) > plugin._FEEDBACK_PENDING_MAX:
        prune_timed_cache(plugin._feedback_pending, now - plugin._FEEDBACK_TTL, plugin._FEEDBACK_PENDING_MAX)


def _feedback_drop(plugin, scope: str, uid: str) -> None:
    plugin._feedback_pending.pop(f"{scope}|{uid}", None)


def _entry_row(plugin, title: str):
    """按标题取本地词库行（title/slug/tags/usage/origin/other/summary）。"""
    conn = plugin._db()
    if conn is None:
        return None
    try:
        return conn.execute(
            "SELECT title, slug, tags, usage, origin, other, summary "
            "FROM memes WHERE title = ? LIMIT 1",
            (title,),
        ).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def _feedback_split(plugin, raw: str) -> tuple[str, str, bool]:
    """拆出 (标题, 反馈文本, 是否直接给了新正文)。

    优先 `<标题>=<新正文>`；否则在文本开头匹配已知标题（标题含空格也行），
    剩下的当问题说明；都不匹配就按第一个空白切。
    """
    text = (raw or "").strip()
    if not text:
        return "", "", False
    if "=" in text:
        title, body = text.split("=", 1)
        return title.strip().strip("「」『』"), body.strip(), True
    titles = sorted(plugin._all_titles(), key=len, reverse=True)
    lowered = text.casefold()
    for title in titles:
        if len(title) < 2:
            continue
        if lowered.startswith(title.casefold()):
            rest = text[len(title):]
            if rest and not rest[0].isspace() and rest[0] not in "，,：:":
                continue
            return title, rest.strip(" ，,：:").strip(), False
    parts = text.split(maxsplit=1)
    if len(parts) == 1:
        return parts[0].strip(), "", False
    return parts[0].strip(), parts[1].strip(), False


async def _feedback_propose(plugin, data: dict, note: str, *, asyncio, logger) -> dict:
    """让模型判断问题在「来源」还是「用法」，返回只含改动字段的 dict。

    没模型、超时、解析失败或模型认为不用改时返回空 dict。
    """
    provider = plugin._pick_gate_provider()
    if provider is None:
        return {}
    prompt = (
        "你在维护「梗百科」词条。下面是词条当前的来源与用法，以及群友反馈的问题。\n"
        "先判断问题出在哪一段，只改有问题的那一段：\n"
        "- 来源：出处作品/人物/台词归属，20-120 字，写清出自哪部作品、谁说的；\n"
        "- 用法：群里怎么用、什么语气，80-150 字。\n"
        "没问题的字段原样返回，不要改；没把握的内容不要编；不要标题、不要列表。\n\n"
        f"词条：{data.get('title') or ''}\n"
        f"当前来源：{data.get('origin') or '（空）'}\n"
        f"当前用法：{data.get('usage') or '（空）'}\n"
        f"群友反馈：{note[:500]}\n\n"
        '只输出 JSON：{"origin": "改后的来源（不改就原样）", "usage": "改后的用法（不改就原样）"}'
    )
    try:
        resp = await asyncio.wait_for(
            plugin._external_for_term(str(data.get("title") or ""), lambda: provider.text_chat(
                prompt=prompt,
                contexts=[],
                system_prompt="你是梗百科的资料维护助手，只按反馈改词条字段，不回答用户。",
                extra_user_content_parts=[],
            )),
            timeout=25.0,
        )
    except asyncio.TimeoutError:
        logger.info(f"[memewiki] 反馈改写超时: {data.get('title')}")
        return {}
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"[memewiki] 反馈改写失败: {exc}")
        return {}
    text = (getattr(resp, "completion_text", "") or "").strip()
    text = re.sub(r"^```[a-zA-Z]*\s*|```$", "", text).strip()
    parsed: dict = {}
    if "{" in text and "}" in text:
        try:
            raw = json.loads(text[text.index("{"): text.rindex("}") + 1])
            if isinstance(raw, dict):
                parsed = raw
        except (ValueError, TypeError):
            parsed = {}
    origin = str(parsed.get("origin") or "").strip().strip("「」『』\"'“”")
    usage = str(parsed.get("usage") or "").strip().strip("「」『』\"'“”")
    if not parsed:
        usage = text.strip("「」『』\"'“”")
        origin = ""
    out: dict = {}
    old_origin = str(data.get("origin") or "").strip()
    old_usage = str(data.get("usage") or "").strip()
    if origin and origin != old_origin and 2 <= len(origin) <= 200:
        out["origin"] = origin[:200]
    if usage and usage != old_usage and 20 <= len(usage) <= 600:
        out["usage"] = usage[:600]
    if not parsed:
        out.pop("origin", None)
    return out


def _md_replace(md: str, old: str, new: str) -> str | None:
    """在还原出来的 Markdown 里替换一段正文；空白、列表编号差异也能对上。"""
    if old and old in md:
        return md.replace(old, new, 1)
    norm_old = re.sub(r"\s+", " ", re.sub(r"(?m)^\d+\. ", "- ", old or "")).strip()
    if not norm_old:
        return None
    out: list[str] = []
    index: list[int] = []
    i = 0
    while i < len(md):
        if i == 0 or md[i - 1] == "\n":
            m = re.match(r"\d+\. ", md[i:])
            if m:
                for ch in "- ":
                    out.append(ch)
                    index.append(i)
                i += m.end()
                continue
        ch = md[i]
        if ch.isspace():
            j = i
            while j < len(md) and md[j].isspace():
                j += 1
            out.append(" ")
            index.append(i)
            i = j
            continue
        out.append(ch)
        index.append(i)
        i += 1
    while out and out[0] == " ":
        out.pop(0)
        index.pop(0)
    norm = "".join(out)
    at = norm.find(norm_old)
    if at < 0:
        return None
    start = index[at]
    end = index[at + len(norm_old) - 1] + 1
    return md[:start] + new + md[end:]


async def _feedback_content_md(plugin, slug: str, record: dict, *, api_base) -> tuple[str, str]:
    """取站上正文还原成 Markdown，替换这条反馈要改的那段；返回 (正文, 错误)。"""
    from urllib.parse import quote as _quote

    data = await plugin._external_for_term(slug, lambda: plugin._api_get(api_base + "/" + _quote(slug, safe=""))) or {}
    item = data.get("item") if isinstance(data, dict) else None
    raw = str((item or {}).get("content_html") or "")
    if not raw:
        return "", "没取到站上正文（可能网络不稳），这次没有提交，稍后再试。"
    md = plugin._html_to_md(raw)
    for old_key, new_key, label in (
        ("origin_old", "origin_new", "来源"),
        ("usage_old", "usage_new", "用法"),
    ):
        old = str(record.get(old_key) or "").strip()
        new = str(record.get(new_key) or "").strip()
        if not new:
            continue
        replaced = plugin._md_replace(md, old, new)
        if replaced is None:
            return "", (
                f"站上正文里没找到原来的【{label}】，可能已经被人改过；"
                "这次没有提交，可以到站上手动改。"
            )
        md = replaced
    return md, ""


async def _feedback_send_core(
    plugin,
    record: dict,
    uid: str,
    *,
    asyncio,
    integration_entry_path,
    logger,
) -> tuple[int, str, str]:
    """提交一条反馈修改，返回 (HTTP 状态, 给用户的话, request_id)。"""
    token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
    if not token:
        return 0, "读取投稿凭证失败，本次没有提交反馈，请稍后重试；若持续失败请管理员检查 credentials.json。", ""
    slug = record["slug"]
    terms = (record["title"], slug)
    if await asyncio.to_thread(plugin._terms_recycled, terms):
        return 409, "词条已回收，本次未提交反馈。", ""
    changes: dict = {}
    if record.get("usage_new") or record.get("origin_new"):
        md, err = await plugin._feedback_content_md(slug, record)
        if err:
            return 0, err, ""
        changes["content_md"] = md
    idem = hashlib.sha256(
        f"{slug}|{json.dumps(changes, ensure_ascii=False, sort_keys=True)}".encode("utf-8")
    ).hexdigest()[:40]
    payload = {
        "kind": "edit",
        "entry_slug": slug,
        "changes": changes,
        "reason": record["reason"],
        "search_query": record["title"],
    }
    status, data = await plugin._wiki_request(
        "POST",
        integration_entry_path,
        payload,
        token=token,
        idem=idem,
        timeout=15.0,
        terms=terms,
    )
    if data.get("recycle_blocked"):
        return 409, "词条已回收或删除/同步锁忙，本次未提交反馈。", ""
    if status in (401, 403):
        if token:
            await asyncio.to_thread(plugin._mark_token_invalid, token)
        return status, "投稿凭证失效了，请管理员重新领取后再试。", ""
    if status == 429:
        return status, "站方限流了（429），过一会儿再试；这次没有提交。", ""
    if status == 202:
        request_id = str(data.get("request_id") or "")
        await asyncio.to_thread(
            plugin._submission_add, request_id, idem, "feedback", record["title"],
            record.get("scope") or "", "queued", slug
        )
        await asyncio.to_thread(plugin._quota_add, "feedback", uid)
        short = plugin._short_id(request_id)
        logger.info(
            f"[memewiki] 反馈修改已提交 request={request_id} title={record['title']}"
        )
        return status, f"反馈已提交，等待审核（编号 {short}）。跟进发 /梗投稿 状态 {short}", request_id
    if status == 0 or status >= 500:
        return status, "站方暂时不可用，这次没有提交成功，60 秒后再试。", ""
    message = str(data.get("detail") or data.get("message") or "").strip()
    return status, "提交失败（HTTP %d）%s" % (status, f"：{message}" if message else ""), ""


async def _feedback_submit(
    plugin, event: AstrMessageEvent, scope: str, uid: str, record: dict, *, asyncio
):
    blocked = await asyncio.to_thread(plugin._require_contrib, scope)
    if blocked:
        yield event.plain_result(blocked)
        return
    record["scope"] = scope
    _status, message, _rid = await plugin._feedback_send_core(record, uid)
    yield event.plain_result(message)


async def _feedback_on_message(plugin, event: AstrMessageEvent) -> None:
    """群友在群里直接回「确认」「取消」时走这里（不用带 /梗反馈）。"""
    if plugin._is_self(event):
        return
    text = plugin._strip_mentions(event.message_str or "").strip()
    if not text or text.startswith(("/", "!")):
        return
    if text in ("确认", "确定", "提交", "确认提交"):
        action = "confirm"
    elif text in ("取消", "算了", "撤销"):
        action = "cancel"
    else:
        return
    scope = plugin._scope_of(event)
    uid, _nick = plugin._sender_identity(event)
    record = plugin._feedback_take(scope, uid)
    if not record:
        return
    if action == "confirm" and not plugin._contribute_admin(event, scope):
        yield event.plain_result(plugin._refuse_manage())
        return
    plugin._feedback_drop(scope, uid)
    try:
        event.stop_event()
    except Exception:  # noqa: BLE001
        pass
    if action == "cancel":
        yield event.plain_result("已取消，这条反馈没有提交。")
        return
    async for item in plugin._feedback_submit(event, scope, uid, record):
        yield item
