"""WebUI 面板接口：路由注册、全部 /api 处理器、请求体解析与报表缓存。"""

from __future__ import annotations

import base64
import contextlib
import os
import re
import sqlite3
from datetime import datetime
from ..archive_draft import metadata_values
from ..correction_source import SourceReadError


def _register_web_apis(plugin, *, logger) -> None:
    routes = [
        ("/astrbot_plugin_memewiki/scopes", plugin._api_scopes, ["GET"], "列出有数据的群与全局"),
        ("/astrbot_plugin_memewiki/terms", plugin._api_terms_list, ["GET"], "列出自定义黑话"),
        ("/astrbot_plugin_memewiki/terms/save", plugin._api_terms_save, ["POST"], "新增或更新自定义黑话"),
        ("/astrbot_plugin_memewiki/terms/delete", plugin._api_terms_delete, ["POST"], "删除自定义黑话"),
        ("/astrbot_plugin_memewiki/aliases", plugin._api_aliases_list, ["GET"], "列出别名"),
        ("/astrbot_plugin_memewiki/aliases/save", plugin._api_aliases_save, ["POST"], "新增或更新别名"),
        ("/astrbot_plugin_memewiki/aliases/delete", plugin._api_aliases_delete, ["POST"], "删除别名"),
        ("/astrbot_plugin_memewiki/titles", plugin._api_titles_search, ["GET"], "按关键词搜词库标题"),
        ("/astrbot_plugin_memewiki/sync", plugin._api_sync, ["POST"], "立即更新词库"),
        ("/astrbot_plugin_memewiki/sync/status", plugin._api_sync_status, ["GET"], "更新进度"),
        ("/astrbot_plugin_memewiki/stats", plugin._api_stats, ["GET"], "仪表盘统计"),
        ("/astrbot_plugin_memewiki/ranking", plugin._api_ranking, ["GET"], "梗榜数据"),
        ("/astrbot_plugin_memewiki/ranking/delete", plugin._api_ranking_delete, ["POST"], "删除或二次确认清空本群梗榜"),
        ("/astrbot_plugin_memewiki/report", plugin._api_report, ["POST"], "年度报告图片"),
        ("/astrbot_plugin_memewiki/style", plugin._api_style, ["POST"], "切换接梗风格"),
        ("/astrbot_plugin_memewiki/group-settings", plugin._api_group_settings, ["POST"], "群级设置"),
        ("/astrbot_plugin_memewiki/group-name", plugin._api_group_name, ["POST"], "设置本群显示名"),
        ("/astrbot_plugin_memewiki/archive", plugin._api_archive, ["GET"], "检索档案"),
        ("/astrbot_plugin_memewiki/archive/save", plugin._api_archive_save, ["POST"], "编辑档案"),
        ("/astrbot_plugin_memewiki/archive/delete", plugin._api_archive_delete, ["POST"], "删除档案"),
        ("/astrbot_plugin_memewiki/archive/summarize", plugin._api_archive_summarize, ["POST"], "单条档案纠错预览"),
        ("/astrbot_plugin_memewiki/archive/batch", plugin._api_archive_summarize_batch, ["POST"], "一键整理选中的或全部档案"),
        ("/astrbot_plugin_memewiki/archive/batch/state", plugin._api_archive_batch_state, ["GET"], "一键整理进度"),
        ("/astrbot_plugin_memewiki/archive/batch/cancel", plugin._api_archive_batch_cancel, ["POST"], "停止一键整理"),
        ("/astrbot_plugin_memewiki/archive/detail", plugin._api_archive_detail, ["GET"], "加载单条档案与编辑版本"),
        ("/astrbot_plugin_memewiki/contrib/status", plugin._api_contrib_status, ["GET"], "投稿连接与队列概览"),
        ("/astrbot_plugin_memewiki/contrib/submissions", plugin._api_contrib_submissions, ["GET"], "投稿队列"),
        ("/astrbot_plugin_memewiki/contrib/request", plugin._api_contrib_request, ["GET"], "查询单条投稿"),
        ("/astrbot_plugin_memewiki/contrib/rotate", plugin._api_contrib_rotate, ["POST"], "续期投稿凭证"),
        ("/astrbot_plugin_memewiki/contrib/connect", plugin._api_contrib_connect, ["POST"], "领取投稿凭证"),
        ("/astrbot_plugin_memewiki/contrib/create", plugin._api_contrib_create, ["POST"], "面板补一条"),
        ("/astrbot_plugin_memewiki/contrib/video", plugin._api_contrib_video, ["POST"], "提交BV给梗Wiki解析"),
        ("/astrbot_plugin_memewiki/guess/top", plugin._api_guess_top, ["GET"], "猜梗榜"),
        ("/astrbot_plugin_memewiki/source/coverage", plugin._api_source_coverage, ["GET"], "出处信息覆盖"),
        ("/astrbot_plugin_memewiki/miss", plugin._api_miss, ["GET"], "查不到的词"),
        ("/astrbot_plugin_memewiki/miss/ignore", plugin._api_miss_ignore, ["POST"], "忽略查不到的词"),
        ("/astrbot_plugin_memewiki/alias/pending", plugin._api_alias_pending, ["GET"], "待上传别名"),
        ("/astrbot_plugin_memewiki/alias/upload", plugin._api_alias_upload, ["POST"], "上传待审别名"),
        ("/astrbot_plugin_memewiki/alias/reconcile", plugin._api_alias_reconcile, ["GET"], "别名对账摘要"),
        ("/astrbot_plugin_memewiki/alias/delete", plugin._api_alias_delete, ["POST"], "删除本地别名"),
    ]
    for route, handler, methods, desc in routes:
        try:
            plugin.context.register_web_api(route, handler, methods, desc)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 注册接口 {route} 失败: {exc}")
    logger.info("[memewiki] 已注册 WebUI 接口：scopes / terms / aliases / titles")


def _term_row(name: str, entry: dict) -> dict:
    return {
        "name": name,
        "meaning": str(entry.get("meaning") or ""),
        "author": str(entry.get("author") or ""),
        "author_name": str(entry.get("author_name") or ""),
        "ts": str(entry.get("ts") or ""),
    }


def _scope_overview(plugin, *, logger) -> dict[str, dict]:
    """合并群元数据/词条/别名/屏蔽，给面板选择器用；不碰消息原文。"""
    out: dict[str, dict] = {}
    conn = None
    try:
        conn = plugin._community()
        for row in conn.execute(
            "SELECT scope, label, last_seen, msg_count FROM group_meta"
        ).fetchall():
            key = str(row["scope"] or "")
            if key:
                out[key] = {
                    "label": str(row["label"] or ""),
                    "auto_label": str(row["label"] or ""),
                    "group_name": "",
                    "last_seen": float(row["last_seen"] or 0),
                    "msg_count": int(row["msg_count"] or 0),
                    "count": 0,
                }
        for row in conn.execute("SELECT scope, label FROM group_labels").fetchall():
            key = str(row["scope"] or "")
            if key and row["label"]:
                entry = out.setdefault(
                    key,
                    {
                        "label": "",
                        "auto_label": "",
                        "group_name": "",
                        "last_seen": 0.0,
                        "msg_count": 0,
                        "count": 0,
                    },
                )
                entry["group_name"] = str(row["label"])[:32]
                entry["label"] = entry["group_name"]
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"[memewiki] 读取群概览失败: {exc}")
    finally:
        if conn is not None:
            conn.close()
    for key, bucket in plugin._user_terms_groups.items():
        if key:
            entry = out.setdefault(
                key,
                {
                    "label": "",
                    "auto_label": "",
                    "group_name": "",
                    "last_seen": 0.0,
                    "msg_count": 0,
                    "count": 0,
                },
            )
            entry["count"] = len(bucket or {})
    for key in plugin._aliases_groups:
        if key:
            out.setdefault(
                key,
                {
                    "label": "",
                    "auto_label": "",
                    "group_name": "",
                    "last_seen": 0.0,
                    "msg_count": 0,
                    "count": 0,
                },
            )
    return out


def _source_coverage(plugin, *, logger) -> tuple[dict, int]:
    conn = plugin._db()
    if conn is None:
        return {"status": "error", "message": "词库还没准备好"}, 503
    try:
        memes = int(conn.execute("SELECT COUNT(*) FROM memes").fetchone()[0])
        built_at = ""
        with contextlib.suppress(sqlite3.Error):
            row = conn.execute("SELECT value FROM meta WHERE key = 'built_at'").fetchone()
            built_at = str(row[0]) if row else ""
        extras = 0
        creators = 0
        with_bvid = 0
        with_creator = 0
        latest_published = ""
        enabled = False
        try:
            with_bvid = int(
                conn.execute(
                "SELECT COUNT(*) FROM extras WHERE bvid != ''"
                ).fetchone()[0]
            )
            with_creator = int(
                conn.execute(
                "SELECT COUNT(DISTINCT creator) FROM extras WHERE creator != ''"
                ).fetchone()[0]
            )
            with contextlib.suppress(sqlite3.Error):
                row = conn.execute(
                "SELECT MAX(published) FROM extras WHERE published != ''"
                ).fetchone()
                latest_published = str(row[0]) if row and row[0] else ""
            extras = with_bvid
            creators = with_creator
            enabled = True
        except sqlite3.Error:
            enabled = False
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 读取出处覆盖失败: {exc}")
        return {"status": "error", "message": "读词库失败"}, 500
    finally:
        conn.close()
    return {
        "status": "ok",
        "enabled": enabled,
        "memes": memes,
        "total": memes,
        "extras": extras,
        "with_bvid": with_bvid,
        "with_creator": with_creator,
        "creators": creators,
        "latest_published": latest_published,
        "built_at": built_at,
    }, 200


async def _api_scopes(plugin, *, asyncio, jsonify):
    """给面板的 scope 选择器：全局 + 所有出现过消息/词条/别名/屏蔽的群。"""
    items = [{"scope": "", "label": "全局", "count": len(plugin._user_terms)}]
    overview = await asyncio.to_thread(plugin._scope_overview)
    for scope in sorted(overview, key=lambda k: overview[k].get("last_seen") or 0, reverse=True):
        entry = overview[scope]
        items.append(
            {
                "scope": scope,
                "label": entry.get("label") or plugin._scope_label(scope),
                "group_name": str(entry.get("group_name") or ""),
                "auto_label": str(entry.get("auto_label") or ""),
                "count": int(entry.get("count") or 0),
                "msg_count": int(entry.get("msg_count") or 0),
                "last_seen": float(entry.get("last_seen") or 0),
            }
        )
    return jsonify({"status": "ok", "count": len(items), "items": items})


async def _api_terms_list(plugin, *, jsonify, request, valid_scope):
    scope = valid_scope(str(request.args.get("scope") or ""))
    bucket = (plugin._user_terms_groups.get(scope) or {}) if scope else plugin._user_terms
    items = []
    for name, entry in sorted(
        bucket.items(),
        key=lambda kv: str(kv[1].get("ts") or ""),
        reverse=True,
    ):
        row = plugin._term_row(name, entry)
        row["scope"] = scope
        items.append(row)
    return jsonify({"status": "ok", "scope": scope, "count": len(items), "items": items})


async def _api_terms_save(
    plugin,
    *,
    asyncio,
    json_body,
    jsonify,
    logger,
    request,
    time,
    valid_scope,
):
    data = await json_body(request)
    name = str(data.get("name") or "").strip()
    meaning = str(data.get("meaning") or "").strip()
    scope = valid_scope(str(data.get("scope") or ""))
    if not (1 < len(name) <= 16):
        return jsonify({"status": "error", "message": "名称要 2–16 个字"}), 400
    if not meaning or len(meaning) > 300:
        return jsonify({"status": "error", "message": "含义要 1–300 个字"}), 400

    async with plugin._terms_lock:
        bucket = plugin._terms_bucket(scope)
        existed = name in bucket
        if existed:
            entry = dict(bucket.get(name) or {})
            entry["meaning"] = meaning
            entry["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            bucket[name] = entry
        else:
            bucket[name] = {
                "meaning": meaning,
                "author": "webui",
                "author_name": "WebUI",
                "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            }
        await asyncio.to_thread(plugin._save_user_terms)
    plugin._invalidate_term_cache()
    logger.info(f"[memewiki] WebUI {'更新' if existed else '新增'}黑话: {name} scope={scope or '-'}")
    return jsonify({"status": "ok", "existed": existed, "scope": scope, "count": len(bucket)})


async def _api_terms_delete(plugin, *, asyncio, json_body, jsonify, logger, request, valid_scope):
    data = await json_body(request)
    name = str(data.get("name") or "").strip()
    scope = valid_scope(str(data.get("scope") or ""))
    async with plugin._terms_lock:
        bucket = plugin._terms_bucket(scope)
        if name not in bucket:
            return jsonify({"status": "error", "message": f"没有「{name}」这条黑话"}), 404
        bucket.pop(name, None)
        await asyncio.to_thread(plugin._save_user_terms)
    plugin._invalidate_term_cache()
    logger.info(f"[memewiki] WebUI 删除黑话: {name} scope={scope or '-'}")
    return jsonify({"status": "ok", "scope": scope, "count": len(bucket)})


async def _api_aliases_list(plugin, *, jsonify, request, valid_scope):
    scope = valid_scope(str(request.args.get("scope") or ""))
    bucket = (plugin._aliases_groups.get(scope) or {}) if scope else plugin._aliases
    items = []
    for alias, value in sorted(bucket.items()):
        entry = plugin._alias_entry(value)
        if not entry:
            continue
        upload = entry.get("upload") if isinstance(entry.get("upload"), dict) else {}
        items.append({
            "alias": alias,
            "target": entry.get("target") or "",
            "author": str(entry.get("author") or ""),
            "author_name": str(entry.get("author_name") or ""),
            "state": str(upload.get("state") or ""),
            "stale": bool(entry.get("stale")),
            "scope": scope,
        })
    return jsonify({"status": "ok", "scope": scope, "count": len(items), "items": items})


async def _api_aliases_save(
    plugin,
    *,
    asyncio,
    json_body,
    jsonify,
    logger,
    request,
    time,
    valid_scope,
):
    data = await json_body(request)
    alias = str(data.get("alias") or "").strip()
    target = str(data.get("target") or "").strip()
    scope = valid_scope(str(data.get("scope") or ""))
    if not (1 < len(alias) <= 16):
        return jsonify({"status": "error", "message": "叫法要 2–16 个字"}), 400
    if not (1 <= len(target) <= 80):
        return jsonify({"status": "error", "message": "要填一个词库里已有的标题"}), 400
    if alias == target:
        return jsonify({"status": "error", "message": "叫法和标题一样，就不用加别名了"}), 400
    async with plugin._aliases_lock:
        if not await asyncio.to_thread(plugin._title_exists, target):
            return jsonify({"status": "error", "message": f"词库里没有「{target}」这个标题"}), 400
        if await asyncio.to_thread(plugin._title_exists, alias):
            return jsonify({
                "status": "error",
                "message": f"「{alias}」本身就是词库标题，直接说就能查到，不用加别名",
            }), 400
        bucket = plugin._aliases_bucket(scope)
        existed = alias in bucket
        # 面板改过叫法就按「本地新别名」算，之前的站方上传状态作废。
        bucket[alias] = {
            "target": target,
            "author": "webui",
            "author_name": "WebUI",
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        await plugin._persist_aliases()
        count = len(bucket)
    logger.info(
        f"[memewiki] WebUI {'更新' if existed else '新增'}别名: {alias} → {target} scope={scope or '-'}"
    )
    return jsonify({"status": "ok", "existed": existed, "scope": scope, "count": count})


async def _api_aliases_delete(plugin, *, json_body, jsonify, logger, request, valid_scope):
    data = await json_body(request)
    alias = str(data.get("alias") or "").strip()
    scope = valid_scope(str(data.get("scope") or ""))
    deleted = await plugin._delete_saved_alias(scope, alias)
    if deleted is None:
        return jsonify({"status": "error", "message": f"没有「{alias}」这条别名"}), 404
    target, count = deleted
    logger.info(f"[memewiki] WebUI 删除别名: {alias}（原指向 {target}）scope={scope or '-'}")
    return jsonify({"status": "ok", "scope": scope, "count": count})


async def _api_titles_search(plugin, *, asyncio, jsonify, request):
    """给前端挑「指向的标题」用：按包含关系捞库里的标题，最多 12 条。"""
    q = str(request.args.get("q") or "").strip()
    items = await asyncio.to_thread(plugin._search_titles, q, 12) if q else []
    return jsonify({"status": "ok", "query": q, "count": len(items), "items": items})


async def _api_sync(plugin, *, asyncio, json_body, jsonify, request):
    data = await json_body(request)
    full = bool(data.get("full"))
    manual = plugin._sync_manual_task
    if (plugin._sync_lock.locked() or plugin._sync_state.get("running")
            or (manual is not None and not manual.done())):
        return jsonify({"status": "busy"}), 409
    # 用户点了按钮就立刻返回，后台继续跑；面板轮询 /sync/status。
    plugin._sync_manual_task = asyncio.create_task(
        plugin._run_sync(trigger="panel", full=full)
    )
    return jsonify({"status": "started", "full": full})


async def _api_sync_status(plugin, *, asyncio, jsonify, logger):
    db = {"count": 0, "mtime": 0, "size": 0, "bundled": False}
    try:
        path = await asyncio.to_thread(plugin._readable_db_path)
        if path is not None:
            stat = await asyncio.to_thread(path.stat)
            db = {
                "count": await asyncio.to_thread(plugin._db_count, path),
                "mtime": stat.st_mtime,
                "size": stat.st_size,
                "bundled": path == plugin._bundled_db_path,
            }
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"[memewiki] 读取同步状态里的词库信息失败: {exc}")
    state = plugin._sync_state
    summary = state.get("summary") or {}
    return jsonify(
        {
            "status": "ok",
            "running": bool(state.get("running")),
            "started_at": float(state.get("started_at") or 0),
            "rc": state.get("rc"),
            "log": list(state.get("log") or []),
            "db": db,
            # 面板要能区分「本轮完整完成」和「只推进了一批、还剩详情」：
            # 只报条数会把截断/部分批次显示成全部成功。
            "summary": summary,
            "progress": plugin._sync_progress_text(summary),
            "last_sync_at": plugin._sync_ts(plugin._state.get("last_sync_at")) or None,
            "last_sync_rc": plugin._state.get("last_sync_rc"),
        }
    )


async def _api_stats(plugin, *, asyncio, day_str, jsonify, logger, request, valid_scope):
    scope = valid_scope(str(request.args.get("scope") or ""))
    try:
        days = int(request.args.get("days") or 7)
    except (TypeError, ValueError):
        days = 7
    days = max(1, min(days, 90))
    db = {"count": 0, "mtime": 0, "size": 0, "bundled": False}
    try:
        path = await asyncio.to_thread(plugin._readable_db_path)
        if path is not None:
            stat = await asyncio.to_thread(path.stat)
            db = {
                "count": await asyncio.to_thread(plugin._db_count, path),
                "mtime": stat.st_mtime,
                "size": stat.st_size,
                "bundled": path == plugin._bundled_db_path,
            }
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"[memewiki] 读取词库信息失败: {exc}")
    archive = await asyncio.to_thread(plugin._archive_stats)
    today_raw = await asyncio.to_thread(plugin._metrics_snapshot, day_str())
    today = {
        "prefetch": int(today_raw.get("prefetch.total") or 0),
        "local": int(today_raw.get("prefetch.local") or 0),
        "online": int(today_raw.get("prefetch.online") or 0),
        "miss": int(today_raw.get("prefetch.miss") or 0),
        "inject_chars": int(today_raw.get("inject.chars") or 0),
        "gate_blocked": int(today_raw.get("prefetch.gate_blocked") or 0),
    }
    trend = await asyncio.to_thread(plugin._metrics_trend, days)
    rows, total, terms = await asyncio.to_thread(plugin._ranking_rows, scope, days)
    settings = {
        "reply_mode": str(plugin._cfg("reply_mode", "image") or "image"),
        "reply_style": plugin._style_of(scope),
        "inject_budget_chars": int(plugin._cfg("inject_budget_chars", 1200) or 0),
        "ranking": plugin._ranking_on(scope),
        "manage_admin_only": plugin._manage_only(scope),
    }
    miss_top = await asyncio.to_thread(plugin._archive_miss_top, 5)
    last_sync_at = plugin._sync_ts(plugin._state.get("last_sync_at")) or None
    last_sync_count = int(plugin._state.get("last_sync_count") or 0)
    today_sync_count = plugin._sync_today_count(last_sync_at, last_sync_count)
    return jsonify(
        {
            "status": "ok",
            "scope": scope,
            "label": await asyncio.to_thread(plugin._group_label, scope),
            "group_name": await asyncio.to_thread(plugin._custom_group_label, scope),
            "days": days,
            "db": db,
            "archive": archive,
            "today": today,
            "trend": trend,
            "ranking": rows,
            "ranking_total": total,
            "ranking_terms": terms,
            "miss_top": miss_top,
            "settings": settings,
            "sync": {
                "last_sync_at": last_sync_at,
                "last_sync_rc": plugin._state.get("last_sync_rc"),
                "last_sync_count": last_sync_count,
                "today_count": today_sync_count,
                "running": bool(plugin._sync_state.get("running")),
            },
        }
    )


async def _api_ranking(plugin, *, asyncio, jsonify, request, valid_scope):
    scope = valid_scope(str(request.args.get("scope") or ""))
    period = str(request.args.get("period") or "week").strip().lower()
    if period in ("all", "总", "全部"):
        days = 0
    elif period in ("month", "月", "30"):
        days = 30
    else:
        period, days = "week", 7
    rows, total, terms = await asyncio.to_thread(plugin._ranking_rows, scope, days)
    return jsonify(
        {
            "status": "ok",
            "scope": scope,
            "period": period,
            "days": days,
            "items": rows,
            "total": total,
            "terms": terms,
        }
    )


async def _api_group_name(plugin, *, asyncio, json_body, jsonify, logger, request, valid_scope):
    data = await json_body(request)
    scope = valid_scope(str(data.get("scope") or ""))
    if not scope:
        return jsonify({"status": "error", "message": "群名只能设置到具体群"}), 400
    label = re.sub(r"[\x00-\x1f\x7f]", "", str(data.get("label") or "")).strip()[:32]
    saved = await asyncio.to_thread(plugin._set_group_label, scope, label)
    logger.info(f"[memewiki] WebUI 设置群名: {saved or '(清除)'} scope={scope}")
    return jsonify({
        "status": "ok",
        "scope": scope,
        "group_name": saved,
        "label": saved or plugin._scope_label(scope),
    })


async def _api_report(plugin, *, asyncio, json_body, jsonify, logger, request, valid_scope):
    data = await json_body(request)
    scope = valid_scope(str(data.get("scope") or ""))
    if not scope:
        return jsonify({"status": "error", "message": "年报按群生成，请先选群"}), 400
    try:
        year = int(data.get("year") or datetime.now().year)
    except (TypeError, ValueError):
        year = datetime.now().year
    if not (2000 <= year <= 2100):
        return jsonify({"status": "error", "message": "年份要在 2000–2100 之间"}), 400
    try:
        path = await asyncio.to_thread(plugin._render_annual_report, scope, year)
        raw = await asyncio.to_thread(path.read_bytes)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 面板生成年报失败: {exc}")
        return jsonify({"status": "error", "message": "年报生成失败，请稍后重试"}), 500
    plugin._metric("report.generated")
    return jsonify(
        {
            "status": "ok",
            "ok": True,
            "scope": scope,
            "year": year,
            "mime": "image/png",
            "data": base64.b64encode(raw).decode("ascii"),
        }
    )


async def _api_style(plugin, *, asyncio, json_body, jsonify, request, valid_scope):
    data = await json_body(request)
    scope = valid_scope(str(data.get("scope") or ""))
    raw = str(data.get("style") or "").strip().lower()
    style = {"接梗": "joke", "玩梗": "meme", "不懂": "plain"}.get(raw, raw)
    if style not in plugin._STYLE_LABELS:
        return jsonify({"status": "error", "message": "风格只能是 joke/meme/plain"}), 400
    plugin._set_setting(scope, "reply_style", style)
    await plugin._persist_state()
    return jsonify({"status": "ok", "scope": scope, "style": style})


async def _api_group_settings(plugin, *, asyncio, json_body, jsonify, request, valid_scope):
    data = await json_body(request)
    scope = valid_scope(str(data.get("scope") or ""))
    key = str(data.get("key") or "").strip()
    value = data.get("value")
    if key not in (
        "reply_style",
        "ranking",
        "manage_admin_only",
        "contribute",
        "guess",
    ):
        return jsonify({"status": "error", "message": "不支持的设置项"}), 400
    if key == "reply_style":
        raw = str(value or "").strip().lower()
        value = {"接梗": "joke", "玩梗": "meme", "不懂": "plain"}.get(raw, raw)
        if value not in plugin._STYLE_LABELS:
            return jsonify({"status": "error", "message": "风格只能是 joke/meme/plain"}), 400
    else:
        value = plugin._truthy(value, False)
    plugin._set_setting(scope, key, value)
    await plugin._persist_state()
    return jsonify({"status": "ok", "scope": scope, "key": key, "value": value})


async def _api_archive(plugin, *, asyncio, jsonify, request):
    q = str(request.args.get("q") or "").strip()
    order = str(request.args.get("order") or "desc")
    try:
        page = int(request.args.get("page") or 1)
        size = int(request.args.get("size") or 10)
        if not 1 <= page <= 9999999999 or size < 1 or order not in ("asc", "desc"):
            raise ValueError()
    except (TypeError, ValueError):
        return jsonify({"status":"error", "message":"页码必须为正整数，入库顺序须为 asc 或 desc"}), 400
    payload = await asyncio.to_thread(plugin._archive_page, q, page, size, order)
    payload.update({"status":"ok", "query":q})
    return jsonify(payload)


async def _api_archive_detail(plugin, *, asyncio, jsonify, request):
    term = str(request.args.get("term") or "").strip()
    if not term or await plugin._recycled_async(term):
        return jsonify({"status":"error", "message":"档案不存在或已回收"}), 409
    try:
        row, material = await asyncio.to_thread(plugin._archive_item, term, by_name=True)
    except ValueError as exc:
        return jsonify({"status":"error", "message":str(exc)}), 404
    if not material or await plugin._recycled_async(term):
        return jsonify({"status":"error", "message":"档案不存在或已回收"}), 409
    return jsonify({"status":"ok", "term":term, "number":row["number"], "hint":material["hint"],
                    "source":row["source"], "original_source":material["source"], "created_at":row["created_at"],
                    "updated_at":material["updated_at"], "tags":material["tags"], "keywords":material["keywords"],
                    "legacy":material["legacy"], "version":material["version"]})


async def _api_archive_save(plugin, *, asyncio, json_body, jsonify, logger, request):
    data = await json_body(request)
    term = str(data.get("term") or "").strip()
    hint = str(data.get("hint") or "").strip()
    version = str(data.get("version") or "")
    if not term or not re.fullmatch(r"[0-9a-f]{64}", version):
        return jsonify({"status":"error", "message":"请重新打开单条档案后保存（缺少有效版本）"}), 400
    if len(hint) > 2000:
        return jsonify({"status":"error", "message":"本地档案内容最多 2000 字"}), 400
    try:
        tags = metadata_values(data["tags"], "标签") if "tags" in data else None
        keywords = metadata_values(data["keywords"], "关键词") if "keywords" in data else None
    except ValueError as exc:
        return jsonify({"status":"error", "message":str(exc)}), 400
    try:
        if not await asyncio.to_thread(plugin._archive_commit, term, hint, version, "manual",
                                       tags=tags, keywords=keywords):
            return jsonify({"status":"error", "message":"档案已回收或被更新，请重新打开；本次未覆盖"}), 409
        material = await asyncio.to_thread(plugin._archive_material, term)
    except sqlite3.Error as exc:
        logger.warning(f"[memewiki] 编辑档案失败: {exc}")
        return jsonify({"status":"error", "message":"保存失败，旧档案保留"}), 500
    return jsonify({"status":"ok", "term":term, "chars":len(hint), "version":material["version"] if material else ""})


async def _api_archive_delete(plugin, *, asyncio, json_body, jsonify, request):
    data = await json_body(request)
    terms = data.get("terms") if isinstance(data.get("terms"), list) else [data.get("term")]
    if not terms or len(terms) > 1000 or any(not isinstance(t, str) or not t.strip() for t in terms):
        return jsonify({"status":"error", "message":"请选择档案"}), 400
    try:
        removed = await asyncio.to_thread(plugin._archive_delete, terms, by_name=True)
    except ValueError as exc:
        return jsonify({"status":"error", "message":str(exc)}), 400
    except sqlite3.Error:
        return jsonify({"status":"error", "message":"移入回收站失败，原档案未删除"}), 500
    return jsonify({"status":"ok", "removed":len(removed), "terms":removed})


async def _api_archive_summarize(plugin, *, json_body, jsonify, request):
    data = await json_body(request)
    term = str(data.get("term") or "").strip()
    direction = str(data.get("direction") or "").strip()
    version = str(data.get("version") or "")
    draft = data.get("draft")
    if "terms" in data or not term or not direction or len(direction) > 2000 or not re.fullmatch(r"[0-9a-f]{64}", version):
        return jsonify({"status":"error", "message":"仅支持单条纠错；请填写 1–2000 字重整方向并重新加载档案版本"}), 400
    if not isinstance(draft, str) or len(draft) > 4000:
        return jsonify({"status":"error", "message":"待编辑正文最多 4000 字"}), 400
    try:
        preview = await plugin._archive_preview(term, direction, version, draft)
    except SourceReadError as exc:
        return jsonify({"status":"error", "message":f"指定网页未能取材：{exc}；未调用模型，原档案未改"}), 422
    if not preview:
        return jsonify({"status":"error", "message":"未生成预览（已回收、版本变化、无可用模型、超时或输出不合格）；原档案未改"}), 409
    hint = preview["hint"]
    payload = {"status":"ok", "term":term, "hint":str(hint), "tags":preview["tags"], "keywords":preview["keywords"],
               "version":preview["material"]["version"],
               "tag_catalog_ok":bool(getattr(hint, "tag_catalog_ok", True)),
               "tag_catalog_complete":bool(preview.get("tag_catalog_complete", True)),
               "tag_catalog_note":str(getattr(hint, "tag_catalog_note", "") or ""),
               "tag_matched":int(getattr(hint, "tag_matched", 0) or 0),
               "tags_kept":bool(preview.get("tags_kept")),
               "tags_reason":str(preview.get("tags_reason") or ""),
               "message":"仅为预览，点击保存编辑内容后才落库"}
    if payload["tags_reason"] == "original_kept":
        # 模型给了分类，但目录不可用/不完整又没命中规范名：提示必须与实际落库结果一致。
        payload["message"] = ("这轮给出的分类没有对上可信的站方目录，预览沿用原档案标签；"
                              "正文与关键词照常，点击保存才落库")
    elif preview.get("tags_kept"):
        payload["message"] = ("模型这轮没有给出可核对的分类标签，预览沿用原档案标签；"
                              "正文与关键词照常，点击保存才落库")
    if payload["tag_catalog_ok"] and not payload["tag_catalog_complete"]:
        payload["message"] = "本次只取到部分分类目录，未命中的分类沿用原档案标签；" + payload["message"]
    if not payload["tag_catalog_ok"] and payload["tag_catalog_note"]:
        payload["message"] = f"{payload['tag_catalog_note']}；{payload['message']}"
    return jsonify(payload)


async def _api_archive_summarize_batch(
    plugin,
    *,
    archive_refresh_direction,
    asyncio,
    json_body,
    jsonify,
    logger,
    request,
    time,
):
    """一键整理：不填方向就走内置核对要求；勾选只整理所选，不勾选整理全部待整理档案。

    点击只做「取队列快照 + 起后台任务」就返回；整轮由固定队列自己往下走，中途可轮询
    archive/batch/state 看进度，也可用 archive/batch/cancel 停。显式选择最多 1000 条。
    """
    data = await json_body(request)
    raw = data.get("terms")
    if raw is None:
        raw = []
    if not isinstance(raw, list):
        return jsonify({"status":"error", "message":"请以列表形式提交要整理的档案"}), 400
    if len(raw) > 1000:
        return jsonify({"status":"error", "message":"一次最多选择 1000 条档案"}), 400
    if any(not isinstance(item, str) or not item.strip() for item in raw):
        return jsonify({"status":"error", "message":"请选择要整理的档案"}), 400
    direction = str(data.get("direction") or "").strip()
    if len(direction) > 2000:
        return jsonify({"status":"error", "message":"重整方向最多 2000 字"}), 400
    if not direction:
        direction = archive_refresh_direction
    if not plugin._archive_enabled():
        return jsonify({"status":"error", "message":"档案功能未开启，未做任何整理"}), 409
    lock = getattr(plugin, "_archive_batch_lock", None)
    if lock is None:
        plugin._archive_batch_lock = lock = asyncio.Lock()
    async with lock:
        current = getattr(plugin, "_archive_batch_job", None)
        if isinstance(current, dict) and current.get("status") == "running":
            return jsonify({"status":"busy", "message":"上一轮整理还没结束，等它收工或点停止再点"}), 409
        selectors = [item.strip() for item in raw]
        try:
            targets, skipped = await asyncio.to_thread(plugin._archive_batch_targets, selectors)
        except Exception as exc:  # noqa: BLE001 - 取队列失败不许把面板打成 500 栈
            logger.warning(f"[memewiki] 一键整理取队列失败: {exc}")
            return jsonify({"status":"error", "message":"读取档案失败，未做任何整理"}), 500
        if not targets:
            reason = "所选档案都已不在" if selectors else "没有待整理的档案"
            return jsonify({"status":"ok", "running":False, "mode":("selected" if selectors else "full"),
                            "queued":0, "handled":0, "done":[], "failed":[], "skipped":skipped,
                            "remaining":0, "queue_total":0, "stopped":"", "current":"",
                            "message":f"{reason}，未自动上传"})
        try:
            queue_total = await asyncio.to_thread(plugin._archive_pending_count)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 统计待整理档案失败: {exc}")
            queue_total = 0
        job = {
            "id": int(time.time() * 1000),
            "mode": "selected" if selectors else "full",
            "direction": direction,
            "queue": list(targets),
            "total": len(targets),
            "index": 0,
            "current": "",
            "done": [],
            "failed": [],
            "skipped": list(skipped),
            "queue_total": int(queue_total or 0),
            "cancel": False,
            "status": "running",
            "stopped": "",
            "message": "",
            "started_at": time.time(),
            "finished_at": 0.0,
        }
        plugin._archive_batch_job = job
        plugin._archive_batch_task = asyncio.create_task(plugin._archive_batch_run(job))
        return jsonify({
            "status":"ok",
            "running":True,
            "mode":job["mode"],
            "queued":job["total"],
            "handled":0,
            "done":[],
            "failed":[],
            "skipped":job["skipped"],
            "remaining":job["total"],
            "queue_total":job["queue_total"],
            "stopped":"",
            "current":"",
            "message":(f"已开始整理 {job['total']} 条（勾选的按所选，未勾选的按启动那一刻的档案快照）；"
                       "只改本地正文，未自动上传。"),
        })


async def _api_archive_batch_state(plugin, *, jsonify):
    return jsonify(plugin._archive_batch_state())


async def _api_archive_batch_cancel(plugin, *, asyncio, jsonify, logger, time):
    """停掉本实例正在跑的一键整理：队列就地作废，正在跑的那条不落库。"""
    job = getattr(plugin, "_archive_batch_job", None)
    task = getattr(plugin, "_archive_batch_task", None)
    if not isinstance(job, dict) or job.get("status") != "running":
        return jsonify({"status":"ok", "running":False, "message":"当前没有正在进行的整理"})
    job["cancel"] = True
    job["stopped"] = "已停止"
    if task is not None and not task.done():
        task.cancel()
        try:
            await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), timeout=10)
        except Exception as exc:  # noqa: BLE001 - 等不到就直接回报，任务已发取消
            logger.warning(f"[memewiki] 停止一键整理时等待收工失败: {exc}")
    # 后台任务若还没轮到执行就被取消，它的 finally 不会跑，状态会一直挂在 running，
    # 面板会误报「上一轮还没结束」，之后的点击全被 409 挡住。这里兜底收尾。
    if job.get("status") == "running":
        job["status"] = "cancelled"
        job["current"] = ""
        job["finished_at"] = time.time()
    job["message"] = plugin._archive_batch_message(job)
    return jsonify({"status":"ok", "running":False,
                    "message":"已停止整理；正在跑的那条不会落库，旧档案保留"})


async def _api_contrib_status(plugin, *, asyncio, jsonify, request, valid_scope):
    scope = valid_scope(str(request.args.get("scope") or ""))
    state = await asyncio.to_thread(plugin._credential_state)
    pending = await asyncio.to_thread(plugin._alias_pending)
    used = await asyncio.to_thread(plugin._quota_count, 24)
    counts = await asyncio.to_thread(plugin._contrib_counts)
    return jsonify(
        {
            "status": "ok",
            "scope": scope,
            "contribute_on": plugin._contribute_on(scope),
            "credential": state,
            "counts": counts,
            "quota": {"used": used, "limit": 100},
            "alias_pending": sum(len(items) for items in pending.values()),
            "alias_targets": len(pending),
        }
    )


async def _api_contrib_submissions(plugin, *, asyncio, jsonify, request):
    try:
        limit = int(request.args.get("limit") or 20)
    except (TypeError, ValueError):
        limit = 20
    limit = max(1, min(limit, 200))
    wanted = str(request.args.get("status") or "").strip()
    items = await asyncio.to_thread(plugin._submission_recent, 200)
    if wanted:
        items = [item for item in items if str(item.get("status") or "") == wanted]
    items = items[:limit]
    for item in items:
        status_value = str(item.get("status") or "")
        item["status_label"] = plugin._status_label(status_value)
        item["short_id"] = plugin._short_id(str(item.get("request_id") or ""))
    return jsonify({"status": "ok", "items": items})


async def _api_contrib_request(
    plugin,
    *,
    asyncio,
    integration_request_path,
    jsonify,
    request,
    time,
):
    request_id = str(request.args.get("request_id") or "").strip()
    if not request_id:
        return jsonify({"status": "error", "message": "缺 request_id"}), 400
    rows = await asyncio.to_thread(plugin._submission_by_prefix, request_id)
    if not rows:
        return jsonify({"status": "error", "message": "本地没有这条投稿记录"}), 404
    if len(rows) > 1:
        return jsonify({"status": "error", "message": "编号不唯一，请写长一点"}), 400
    row = rows[0]
    rid = str(row.get("request_id") or "")
    checked = float(row.get("checked_at") or 0)
    if checked and time.time() - checked < 10:
        return jsonify({"status": "busy", "message": "10 秒内只查一次，稍等"}), 409
    token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
    if not token:
        return jsonify({"status": "error", "message": "缺投稿凭证"}), 400
    code, data = await plugin._wiki_request(
        "GET", integration_request_path + rid, token=token, timeout=10.0
    )
    if code in (401, 403):
        if token:
            await asyncio.to_thread(plugin._mark_token_invalid, token)
        return jsonify({"status": "error", "message": "投稿凭证失效"}), 401
    if code == 429:
        return jsonify({"status": "error", "message": "站方限流，稍后再查"}), 429
    if code != 200:
        message = str(data.get("detail") or data.get("message") or "").strip()
        return (
            jsonify({"status": "error", "message": message or f"站方返回 {code}"}),
            502 if code == 0 or code >= 500 else 400,
        )
    remote_status = str(data.get("status") or "")
    entry_slug = str(data.get("entry_slug") or "")
    review_note = str(data.get("review_note") or "").strip()[:600]
    if row.get("kind") == "video":
        review_note = plugin._video_status_note(data)
    if remote_status:
        await asyncio.to_thread(plugin._submission_update, rid, remote_status, entry_slug, review_note)
    return jsonify(
        {
            "status": "ok",
            "request_id": rid,
            "remote_status": remote_status,
            "status_label": plugin._status_label(remote_status),
            "entry_slug": entry_slug,
            "review_note": review_note,
            "duplicate": bool(data.get("duplicate")),
            "updated_at": time.time(),
        }
    )


async def _api_contrib_rotate(plugin, *, asyncio, jsonify):
    data = await asyncio.to_thread(plugin._read_credentials)
    token = str(data.get("token") or "")
    if not token:
        return jsonify({"status": "error", "message": "还没有投稿凭证"}), 400
    code, resp = await plugin._wiki_request(
        "POST", "/api/v1/integrations/credentials/rotate", {}, token=token, timeout=15.0
    )
    if code in (401, 403):
        if token:
            await asyncio.to_thread(plugin._mark_token_invalid, token)
        return jsonify({"status": "error", "message": "旧凭证已失效，需重新领取"}), 401
    if code == 429:
        return jsonify({"status": "error", "message": "站方限流（429），稍后再试"}), 429
    if code != 200:
        message = str(resp.get("detail") or resp.get("message") or "").strip()
        return (
            jsonify({"status": "error", "message": message or f"站方返回 {code}"}),
            502 if code == 0 or code >= 500 else 400,
        )
    new_token = str(resp.get("token") or "")
    if not new_token:
        return jsonify({"status": "error", "message": "站方没有返回新 token"}), 502
    data["token"] = new_token
    data["expires_at"] = str(resp.get("expires_at") or "")
    data["token_invalid"] = False
    await asyncio.to_thread(plugin._write_credentials, data)
    return jsonify(
        {
            "status": "ok",
            "credential": await asyncio.to_thread(plugin._credential_state),
            "message": "凭证已轮换，旧 token 立即作废。",
        }
    )


async def _api_contrib_connect(plugin, *, asyncio, json_body, jsonify, logger, request, time):
    data = await json_body(request)
    platform = str(data.get("platform") or "QQ").strip()[:80]
    client_id = str(data.get("client_id") or "").strip()[:120]
    name = str(data.get("name") or "").strip()[:100]
    contact = str(data.get("contact") or "").strip()[:200]
    homepage = str(data.get("homepage") or "").strip()[:300]
    if len(client_id) < 2 or len(name) < 2 or len(contact) < 2:
        return (
            jsonify(
                {
                    "status": "error",
                    "message": "出口编号（client_id）、公开署名、联系方式都要填（各至少 2 字符）；"
                    "出口编号建议字母开头，定好后别再改，改了等于换新出口。",
                }
            ),
            400,
        )
    payload = {
        "platform": platform or "QQ",
        "client_id": client_id,
        "name": name,
        "contact": contact,
        "plugin_name": "astrbot_plugin_memewiki",
        "plugin_version": "2.1.1",
        "homepage": homepage
        or "https://github.com/rein1t/astrbot_plugin_memewiki",
        "description": "AstrBot memewiki plugin (QQ groups, self-hosted)",
    }
    code, resp = await plugin._wiki_request(
        "POST", "/api/v1/integrations/clients", payload, timeout=15.0
    )
    detail = str(resp.get("detail") or resp.get("message") or "").strip()
    if code == 429:
        return (
            jsonify(
                {
                    "status": "error",
                    "message": "站方 429：领取次数已达上限，请保留并复用已有凭证；"
                    "也可在本机出口领取后把 credentials.json 放上来。",
                }
            ),
            429,
        )
    if code in (400, 422):
        return (
            jsonify({"status": "error", "message": detail or "站方说参数不对"}),
            400,
        )
    if code == 0 or code >= 500:
        return (
            jsonify(
                {"status": "error", "message": detail or f"站方暂时不可用（{code}）"}
            ),
            502,
        )
    if code != 201:
        return (
            jsonify({"status": "error", "message": detail or f"站方返回 {code}"}),
            400,
        )
    token = str(resp.get("token") or "")
    if not token:
        return jsonify({"status": "error", "message": "站方没有返回 token"}), 502
    record = {
        "token": token,
        "client_id": resp.get("client_id") or client_id,
        "expires_at": str(resp.get("expires_at") or ""),
        "platform": platform,
        "name": name,
        "contact": contact,
        "homepage": payload["homepage"],
        "plugin_name": payload["plugin_name"],
        "obtained_at": time.time(),
        "token_invalid": False,
    }
    await asyncio.to_thread(plugin._write_credentials, record)
    logger.info(
        f"[memewiki] 已领取投稿凭证 client={record['client_id']} name={name}"
    )
    return jsonify(
        {
            "status": "ok",
            "credential": await asyncio.to_thread(plugin._credential_state),
            "message": "已领取凭证，90 天内有效；旧 token 会被覆盖。",
        }
    )


async def _api_contrib_video(plugin, *, json_body, jsonify, request, valid_scope):
    data = await json_body(request)
    result, status = await plugin._submit_video(str(data.get("video") or ""), str(data.get("reason") or ""),
                                              valid_scope(str(data.get("scope") or "")), "webui", "panel")
    return jsonify(result), status


async def _api_contrib_create(plugin, *, json_body, jsonify, request, valid_scope):
    data = await json_body(request)
    title = str(data.get("title") or "").strip()
    body = str(data.get("content_md") or data.get("content") or "").strip()
    archive_term = str(data.get("archive_term") or "").strip()
    result, status = await plugin._contrib_create_core(
        title,
        body,
        valid_scope(str(data.get("scope") or "")),
        "面板补一条：群友反馈查不到这个词",
        "webui",
        "panel",
        archive_term=archive_term,
        version=data.get("version"),
        tags=data.get("tags"),
        keywords=data.get("keywords"),
    )
    if result.get("status") == "ok":
        return jsonify(result)
    return jsonify(result), status


async def _api_guess_top(plugin, *, asyncio, jsonify, request, valid_scope):
    scope = valid_scope(str(request.args.get("scope") or ""))
    period = str(request.args.get("period") or "month").strip()
    days = 30 if period in ("month", "30d") else 0
    items = await asyncio.to_thread(plugin._guess_top, scope, 10, days=days)
    for item in items:
        name = str(item.get("name") or "")
        item["display"] = name or ("玩家 " + str(item.get("uid") or "")[:4])
    return jsonify({"status": "ok", "scope": scope, "period": period, "items": items})


async def _api_alias_delete(plugin, *, json_body, jsonify, logger, request, valid_scope):
    data = await json_body(request)
    alias = str(data.get("alias") or "").strip()
    if not alias:
        return jsonify({"status": "error", "message": "缺 alias"}), 400
    scope = valid_scope(str(data.get("scope") or ""))
    deleted = await plugin._delete_saved_alias(scope, alias)
    if deleted is None:
        return jsonify({"status": "error", "message": "没有这条别名"}), 404
    target, _count = deleted
    logger.info(f"[memewiki] 面板删除别名 {alias} -> {target} scope={scope or 'global'}")
    return jsonify({"status": "ok", "alias": alias, "target": target})


async def _api_source_coverage(plugin, *, asyncio, jsonify):
    payload, status = await asyncio.to_thread(plugin._source_coverage)
    return jsonify(payload) if status == 200 else (jsonify(payload), status)


async def _api_miss(plugin, *, asyncio, jsonify, logger, request):
    try:
        limit = int(request.args.get("limit") or 50)
    except (TypeError, ValueError):
        limit = 50
    limit = max(1, min(limit, 100))
    try:
        days = int(request.args.get("days") or 7)
    except (TypeError, ValueError):
        days = 7
    try:
        min_hits = int(request.args.get("min_hits") or 1)
    except (TypeError, ValueError):
        min_hits = 1
    min_hits = max(1, min(min_hits, 1000))
    try:
        items = await asyncio.to_thread(plugin._archive_miss_items, days, min_hits, limit)
    except sqlite3.Error as exc:
        logger.warning(f"[memewiki] 读取查不到的词失败: {exc}")
        return jsonify({"status": "error", "message": "读档案失败"}), 500
    return jsonify({"status": "ok", "items": items, "days": days, "min_hits": min_hits})


async def _api_miss_ignore(plugin, *, asyncio, json_body, jsonify, logger, request, time):
    data = await json_body(request)
    term = str(data.get("term") or "").strip()
    key = await asyncio.to_thread(plugin._archive_term_key, term)
    if not key:
        return jsonify({"status": "error", "message": "缺 term"}), 400
    try:
        days = int(data.get("days", 30))
    except (TypeError, ValueError):
        days = 30
    until = 0.0 if days <= 0 else time.time() + days * 86400
    try:
        if not await asyncio.to_thread(plugin._archive_miss_ignore, key, until):
            return jsonify({"status": "error", "message": "档案里没有这个词"}), 404
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 忽略查不到的词失败: {exc}")
        return jsonify({"status": "error", "message": "写档案失败"}), 500
    return jsonify({"status": "ok", "term": key, "ignored_until": until})


async def _api_alias_pending(plugin, *, asyncio, jsonify):
    items = await asyncio.to_thread(plugin._alias_pending_items)
    return jsonify({"status": "ok", "items": items, "total": len(items)})


async def _api_alias_upload(plugin, *, asyncio, json_body, jsonify, request, valid_scope):
    data = await json_body(request)
    scope = valid_scope(str(data.get("scope") or ""))
    raw_targets = data.get("targets")
    if not isinstance(raw_targets, list):
        return jsonify({"status": "error", "message": "targets 必须是列表"}), 400
    targets = [str(item).strip() for item in raw_targets if str(item).strip()]
    pending = await asyncio.to_thread(plugin._alias_pending, targets)
    if not pending:
        return jsonify({"status": "error", "message": "没有待上传的别名"}), 400
    blocked = await asyncio.to_thread(plugin._require_contrib, scope)
    if blocked:
        return jsonify({"status": "error", "message": blocked}), 400
    used = await asyncio.to_thread(plugin._quota_count, 24)
    if used >= 100:
        return jsonify({"status": "error", "message": "今天的投稿配额用完了（100 条/天）"}), 429
    daily = int(plugin._cfg("alias_upload_daily", 5) or 0)
    if daily > 0 and len(pending) > daily:
        return (
            jsonify(
                {"status": "error", "message": f"一次最多上传 {daily} 条词条，请分批"}
            ),
            400,
        )
    remaining = 100 - used
    if len(pending) > remaining:
        return (
            jsonify(
                {"status": "error", "message": f"今天只剩 {remaining} 条配额，整批不发"}
            ),
            429,
        )
    token = str((await asyncio.to_thread(plugin._read_credentials)).get("token") or "")
    if not token:
        return jsonify({"status": "error", "message": "缺投稿凭证"}), 400
    result = await plugin._alias_upload_core(scope, "webui", pending, token)
    return jsonify({"status": "ok", "result": result})


async def _api_alias_reconcile(plugin, *, asyncio, jsonify):
    summary = plugin._state.get("alias_reconcile")
    if not isinstance(summary, dict):
        summary = {}
    pending = await asyncio.to_thread(plugin._alias_pending)
    return jsonify(
        {
            "status": "ok",
            "summary": summary,
            "pending": sum(len(items) for items in pending.values()),
        }
    )


async def _api_ranking_delete(
    plugin,
    *,
    asyncio,
    json_body,
    jsonify,
    prune_timed_cache,
    request,
    time,
    valid_scope,
):
    data = await json_body(request)
    scope = valid_scope(str(data.get("scope") or ""))
    term = str(data.get("term") or "").strip()
    if not scope or (not term and data.get("clear") is not True):
        return jsonify({"status":"error", "message":"请选择群和条目，或指定清空"}), 400
    if not term:
        key = (scope, "rank_web_clear")
        pending = plugin._pending_confirm.get(key)
        token = str(data.get("token") or "")
        if not pending or pending[0] < time.time() or not token or token != pending[1]:
            token = os.urandom(16).hex()
            now = time.time()
            plugin._pending_confirm[key] = (now + 30, token)
            if len(plugin._pending_confirm) > plugin._PENDING_CONFIRM_MAX:
                prune_timed_cache(plugin._pending_confirm, now, plugin._PENDING_CONFIRM_MAX)
            return jsonify({"status":"confirm", "token":token, "message":"再次点击确认清空本群梗榜"})
        plugin._pending_confirm.pop(key, None)
    removed = await asyncio.to_thread(plugin._ranking_delete, scope, term)
    return jsonify({"status":"ok", "removed":removed})
