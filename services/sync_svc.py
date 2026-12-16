"""词库同步：脚本调用、预算、进度摘要、只读词库选择与热重载。"""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import sys
import threading
import urllib.parse
from datetime import datetime
from pathlib import Path
from typing import Any

from . import lookup_svc


def _sync_ts(value: Any) -> float:
    """兼容时间戳和旧版「YYYY-mm-dd HH:MM:SS」字符串。"""
    if not value:
        return 0.0
    try:
        if isinstance(value, (int, float)):
            return float(value)
        text = str(value).strip()
        try:
            return float(text)
        except ValueError:
            return datetime.strptime(text[:19], "%Y-%m-%d %H:%M:%S").timestamp()
    except Exception:  # noqa: BLE001
        return 0.0


def _sync_today_count(last_sync_at: Any, last_sync_count: int, *, day_str) -> int:
    """只有今天成功同步过，才把上次的词条数算进「今日同步」。"""
    ts = _sync_ts(last_sync_at)
    if not ts or day_str(ts) != day_str():
        return 0
    return int(last_sync_count or 0)


def _sync_budget(plugin, *, sync_budget_default, sync_budget_max, sync_budget_min) -> float:
    """协作抓取预算，夹在有限上下界内；配错/负数一律回落到默认值。"""
    try:
        value = float(plugin._cfg("sync_time_budget", sync_budget_default))
    except (TypeError, ValueError):
        return sync_budget_default
    if value != value or value <= 0:  # NaN 或「不限」写法
        return sync_budget_default
    return max(sync_budget_min, min(sync_budget_max, value))


def _sync_cmd(plugin, full: bool = False, *, sync_script) -> list[str]:
    try:
        detail_limit = int(plugin._cfg("sync_detail_limit", 1000) or 0)
    except (TypeError, ValueError):
        detail_limit = 1000
    cmd = [
        sys.executable,
        str(sync_script),
        "--data-dir",
        str(plugin._data_dir),
        "--budget",
        str(int(plugin._sync_budget())),
    ]
    if detail_limit > 0:
        cmd += ["--limit", str(detail_limit)]
    if full:
        cmd += ["--full"]
    return cmd


def _sync_log_add(
    plugin,
    started: float,
    finished: float,
    trigger: str,
    rc: int,
    summary: str,
    *,
    logger,
) -> None:
    conn = None
    try:
        conn = plugin._community()
        with conn:
            conn.execute(
                "INSERT INTO sync_log(started_at, finished_at, trigger, rc, summary) "
                "VALUES(?,?,?,?,?)",
                (started, finished, trigger, int(rc), summary[:2000]),
            )
            conn.execute(
                "DELETE FROM sync_log WHERE id NOT IN "
                "(SELECT id FROM sync_log ORDER BY id DESC LIMIT 200)"
            )
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"[memewiki] 写同步日志失败: {exc}")
    finally:
        if conn is not None:
            conn.close()


def _sync_summary_from(raw: str, *, sync_summary_prefix) -> dict:
    """从脚本输出里取最后一条结构化摘要（本轮增量/尚余详情/是否完整）。

    脚本把摘要写成单独一行带前缀的 JSON；解析失败就当没有，
    面板会退回「只显示日志」，绝不让摘要问题影响同步本身。
    """
    found: dict = {}
    for line in (raw or "").splitlines():
        text = line.strip()
        if not text.startswith(sync_summary_prefix):
            continue
        try:
            data = json.loads(text[len(sync_summary_prefix):])
        except ValueError:
            continue
        if isinstance(data, dict):
            found = data
    return found


def _sync_progress_text(summary: dict) -> str:
    """把脚本摘要翻成一句能直接看懂的进度：本轮增量、尚余详情、完成边界。"""
    if not summary:
        return ""
    parts = []
    fetched = summary.get("list_fetched")
    added = summary.get("new")
    changed = summary.get("changed")
    if isinstance(fetched, int):
        bits = f"本轮列表 {fetched} 条"
        detail_bits = []
        if isinstance(added, int):
            detail_bits.append(f"新增 {added}")
        if isinstance(changed, int):
            detail_bits.append(f"变更 {changed}")
        if detail_bits:
            bits += "（" + "、".join(detail_bits) + "）"
        parts.append(bits)
    pending = summary.get("detail_pending")
    total = summary.get("detail_total")
    if isinstance(pending, int):
        if pending:
            tail = f"，共 {total} 条" if isinstance(total, int) and total else ""
            parts.append(f"详情尚余 {pending} 条待下轮续抓{tail}")
        else:
            parts.append("详情已抓全")
    pack = summary.get("pack")
    if pack == "ok":
        if summary.get("complete"):
            parts.append("本轮完整完成")
        else:
            reason = "列表未翻到底" if not summary.get("list_complete") else "详情未抓全"
            parts.append(f"本轮为部分完成（{reason}），已发布可用词库")
    elif pack in ("skipped", "timeout", "failed", "missing"):
        label = {
            "skipped": "剩余时间不足，未重建词库",
            "timeout": "重建超时，旧词库已保留",
            "failed": "重建失败，旧词库已保留",
            "missing": "找不到打包脚本，旧词库已保留",
        }[pack]
        parts.append(label)
    elif pack == "list-only":
        parts.append("只更新列表，未重建词库")
    return "；".join(parts)


async def _run_sync(
    plugin,
    trigger: str = 'manual',
    full: bool = False,
    *,
    asyncio,
    logger,
    sync_script,
    sync_summary_prefix,
    time,
) -> dict:
    """串行执行一次 sync_memes.py；手动与自动共用这把锁。"""
    if plugin._sync_lock.locked():
        return {"status": "busy"}
    async with plugin._sync_lock:
        state = plugin._sync_state
        started = time.time()
        state.update(
            {
                "running": True,
                "started_at": started,
                "trigger": trigger,
                "rc": None,
                "finished_at": 0.0,
                "error": "",
            }
        )
        state["log"].clear()
        state["summary"] = {}
        state["log"].append(f"{time.strftime('%H:%M:%S')} 开始更新（{trigger}{' / full' if full else ''}）")
        rc = -1
        raw = ""
        error = ""
        try:
            if not sync_script.exists():
                raise FileNotFoundError(f"同步脚本不存在: {sync_script}")
            cmd = plugin._sync_cmd(full)
            logger.info(f"[memewiki] 开始同步词库（{trigger}）：{' '.join(cmd)}")
            env = dict(os.environ, PYTHONIOENCODING="utf-8")
            rc, raw = await plugin._run_sync_process(cmd, env)
        except Exception as exc:  # noqa: BLE001
            error = str(exc)
            logger.warning(f"[memewiki] 同步失败（{trigger}）: {exc}")
        finally:
            finished = time.time()
            state["finished_at"] = finished
            state["running"] = False
        summary_data = plugin._sync_summary_from(raw)
        state["summary"] = summary_data
        # 结构化摘要行不再原样塞进日志，改成一句人话（面板另有字段展示细节）。
        lines = [
            ln.strip()
            for ln in (raw or "").strip().splitlines()
            if ln.strip() and not ln.strip().startswith(sync_summary_prefix)
        ]
        for line in lines[-20:]:
            state["log"].append(line[:300])
        progress_line = plugin._sync_progress_text(summary_data)
        if progress_line:
            state["log"].append(progress_line)
        state["rc"] = rc
        state["error"] = error
        summary = ""
        if rc == 0 and not error:
            try:
                await plugin._reload_db()
                for table in (plugin._cache, plugin._miss_cache, plugin._gate_cache, plugin._hit_cache):
                    table.clear()
                plugin._trie = None
                plugin._trie_ready = False
                plugin._scope_tries.clear()
                plugin._trie_building.clear()
                try:
                    rec = await plugin._reconcile_aliases_locked()
                    if rec.get("removed") or rec.get("stale"):
                        state["log"].append(
                            f"别名对账：删 {rec['removed']}，失效 {rec['stale']}"
                        )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[memewiki] 别名对账失败: {exc}")
                try:
                    pruned = await asyncio.to_thread(plugin._submission_prune_synced)
                    if pruned:
                        state["log"].append(f"投稿对账：删 {pruned} 条已收录记录")
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[memewiki] 投稿对账失败: {exc}")
                path = await asyncio.to_thread(plugin._readable_db_path)
                count = await asyncio.to_thread(plugin._db_count, path) if path else -1
                with lookup_svc._state_lock(plugin):
                    plugin._state["last_sync_at"] = time.strftime(
                        "%Y-%m-%d %H:%M:%S", time.localtime(finished)
                    )
                    plugin._state["last_sync_rc"] = 0
                    plugin._state["last_sync_count"] = count
                await plugin._persist_state()
                plugin._last_sync_day = time.strftime("%Y-%m-%d")
                summary = f"成功：{count} 条，用时 {int(finished - started)}s"
                state["log"].append(summary)
            except Exception as exc:  # noqa: BLE001
                error = f"换库失败: {exc}"
                state["error"] = error
                rc = -1
                state["rc"] = rc
                logger.warning(f"[memewiki] 同步完成但换库失败: {exc}")
                state["log"].append(error)
        if rc != 0:
            summary = f"失败 rc={rc}：{error or '见日志'}"
            with lookup_svc._state_lock(plugin):
                plugin._state["last_sync_rc"] = rc
            try:
                await plugin._persist_state()
            except Exception:  # noqa: BLE001
                pass
            state["log"].append(summary)
        await asyncio.to_thread(
            plugin._sync_log_add, started, finished, trigger, rc, summary
        )
        return {"status": "ok" if rc == 0 else "error", "rc": rc, "error": error}


async def _auto_sync_loop(plugin, *, asyncio, logger):
    while True:
        try:
            await plugin._maybe_sync()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[memewiki] 自动同步检查异常: {exc}")
        await asyncio.sleep(1500)   # 每 25 分钟检查一次


def _synced_today(plugin, hour: int, today: str, *, time) -> bool:
    """词库文件的修改时间能证明今天已经同步过（重启后 _last_sync_day 会丢）。"""
    try:
        if not plugin._db_path.exists():
            return False
        stamp = time.localtime(plugin._db_path.stat().st_mtime)
    except OSError:
        return False
    return time.strftime("%Y-%m-%d", stamp) == today and stamp.tm_hour >= hour


async def _maybe_sync(plugin, *, logger, sync_script, time):
    if not plugin._cfg("auto_sync_enable", False):
        return
    hour = int(plugin._cfg("auto_sync_hour", 4)) % 24
    now = time.localtime()
    # 1.7.3 要求「正好这一小时」才同步，04:00 之后启动的进程当天永远不补，
    # 而 25 分钟一次的轮询又几乎必然错过整点。改成「到点之后」。
    if now.tm_hour < hour:
        return
    today = time.strftime("%Y-%m-%d")
    if plugin._last_sync_day == today:
        return
    if plugin._synced_today(hour, today):
        plugin._last_sync_day = today
        logger.info(f"[memewiki] 今天（{today}）已同步过词库，跳过")
        return
    if not sync_script.exists():
        logger.warning(f"[memewiki] 同步脚本不存在: {sync_script}")
        return
    result = await plugin._run_sync(trigger="auto", full=False)
    if result.get("status") == "busy":
        logger.info("[memewiki] 已有同步在跑，自动同步本轮跳过")
        return
    if result.get("status") != "ok":
        plugin._last_sync_day = ""   # 回滚，下一轮 25 分钟后重试


def _db_warn_once(cls, msg: str, *, logger, time) -> None:
    now = time.time()
    if now - cls._db_warn_at < 600:
        return
    cls._db_warn_at = now
    logger.warning(msg)


def _ro_uri(path: Path) -> str:
    """只读 file URI。

    必须走 URI 形式才能带 `?mode=ro`；而 Windows 上盘符反斜杠、空格、
    `#`、`?`、中文目录都会让手拼的 `file:C:\\...` 失效。`Path.as_uri()`
    会做百分号编码，sqlite 自己会解码，两边都稳。
    """
    try:
        return path.as_uri() + "?mode=ro"
    except ValueError:  # 相对路径等极端情况：先绝对化再编码
        try:
            return Path(os.path.abspath(str(path))).as_uri() + "?mode=ro"
        except Exception:  # noqa: BLE001
            quoted = urllib.parse.quote(Path(path).as_posix(), safe="/:")
            return f"file:{quoted}?mode=ro"


def _db_count(path: Path) -> int:
    """读取词库条数；损坏或结构不完整时按 -1 处理。"""
    try:
        conn = sqlite3.connect(
            _ro_uri(path), uri=True, check_same_thread=False
        )
        try:
            row = conn.execute("SELECT COUNT(*) FROM memes").fetchone()
            return int(row[0]) if row else -1
        finally:
            conn.close()
    except Exception:
        return -1


def _db_body_rows(path: Path) -> int:
    """数一下「有正文」的行数：usage/origin/other/summary 任一非空。

    只用来在同条数的两个库之间做取舍——条数一样时，正文更全的那个才是真词库，
    否则一次「详情还没抓到」的增量重建就会让查询退化成只剩列表摘要。
    读不出来返回 -1，调用方退回旧规则。
    """
    try:
        conn = sqlite3.connect(
            _ro_uri(path), uri=True, check_same_thread=False
        )
        try:
            cols = {
                str(row[1])
                for row in conn.execute("PRAGMA table_info(memes)").fetchall()
            }
            keys = [c for c in ("usage", "origin", "other", "summary") if c in cols]
            if not keys:
                return 0
            where = " OR ".join(f"COALESCE({c}, '') != ''" for c in keys)
            row = conn.execute(f"SELECT COUNT(*) FROM memes WHERE {where}").fetchone()
            return int(row[0]) if row else 0
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return -1


def _db_full_list_verified(plugin, path: Path) -> bool:
    """只认打包阶段记录的完整全量标记，老库或缺损库仍走默认护栏。"""
    try:
        with contextlib.closing(sqlite3.connect(plugin._ro_uri(path), uri=True)) as conn:
            return conn.execute("SELECT value FROM meta WHERE key='full_list_verified'").fetchone() == ("1",)
    except sqlite3.Error:
        return False


def _db_signature(plugin) -> tuple:
    """两个候选库的 (路径, mtime_ns, size)，用来判断选库缓存是否还有效。"""
    sig = []
    for path in (plugin._db_path, plugin._bundled_db_path):
        try:
            st = path.stat()
            sig.append((str(path), st.st_mtime_ns, st.st_size))
        except OSError:
            sig.append((str(path), None, None))
    return tuple(sig)


def _readable_db_path(plugin):
    """默认选条目更多的词库；确认完整的全量同步允许小幅下架。

    结果按「文件签名」缓存：1.7.3 每条消息都要对两个库各跑一次 COUNT(*)
    （单条消息里 _title_exists/_local_match/_prefix_index 会调十几次）。
    """
    sig = plugin._db_signature()
    cached = plugin._db_pick_cache
    if cached is not None and cached[0] == sig:
        return cached[1]
    chosen = plugin._pick_readable_db_path()
    plugin._db_pick_cache = (sig, chosen)
    return chosen


def _pick_readable_db_path(plugin, *, logger):
    candidates = [
        path for path in (plugin._db_path, plugin._bundled_db_path) if path.exists()
    ]
    if not candidates:
        plugin._db_warn_once(
            "[memewiki] 找不到词库文件，本地查询会全部落空。期望其一存在："
            f"\n  - 运行库 {plugin._db_path}"
            f"\n  - 随包库 {plugin._bundled_db_path}"
            "\n（随包库缺失通常是安装时没解压 data/；运行库缺失是还没同步过。"
            "两者都在时默认取条数更多的那个。）"
        )
        return None
    counted = [(plugin._db_count(path), path) for path in candidates]
    best_count, best_path = max(counted, key=lambda item: item[0])
    # 条数默认优先，防止未确认完整的旧库或冷启动截断库遮住随包库。
    # 条数打平才看正文，避免同样条数的增量重建退化成只剩列表摘要。
    if best_count > 0:
        tied = [path for count, path in counted if count == best_count]
        if len(tied) > 1:
            weighed = [(plugin._db_body_rows(path), path) for path in tied]
            best_body, pick = max(weighed, key=lambda item: item[0])
            if pick != best_path:
                logger.warning(
                    "[memewiki] 条数相同（"
                    f"{best_count} 条）但正文更全：{pick} 有 {best_body} 条正文，"
                    f"原候选 {best_path} 只有 "
                    f"{next((b for b, p in weighed if p == best_path), -1)} 条；"
                    "本次使用正文更全的词库"
                )
                best_path = pick
    if best_count <= 0:   # 0 条的空库同样不可用（1.7.3 只判了 < 0）
        detail = "；".join(
            f"{path} -> {'损坏/无 memes 表' if count < 0 else count}"
            for count, path in counted
        )
        plugin._db_warn_once(
            "[memewiki] 词库文件存在但读不出条目，本地查询会全部落空："
            f"\n  {detail}"
            "\n（若是同步中断写坏，删掉 plugin_data 下那个 memes.db 即可回退到随包库。）"
        )
        return None
    if len(counted) > 1 and best_path == plugin._bundled_db_path:
        runtime_count = next(
            (count for count, path in counted if path == plugin._db_path), -1
        )
        loss = best_count - runtime_count
        # 沿用打包的双阈值。完整全量的小幅下架不能因随包快照而被复活。
        if (runtime_count > 0 and 0 < loss <= 200 and loss * 100 <= best_count * 5
                and plugin._db_full_list_verified(plugin._db_path)):
            return plugin._db_path
        if runtime_count >= 0 and runtime_count < best_count:
            logger.warning(
                "[memewiki] plugin_data 词库仅 "
                f"{runtime_count} 条，少于随包词库 {best_count} 条；本次使用随包词库"
            )
    return best_path


def _db(plugin):
    """开一个只读连接，**调用方用完必须 close()**。

    故意不缓存连接：Windows 上常驻句柄会锁住 memes.db，而 AstrBot 更新插件是
    「先删旧目录、再解压覆盖」，此时插件还活着——句柄没放就会 WinError 32。
    """
    db_path = plugin._readable_db_path()
    if db_path is None:
        return None
    try:
        return sqlite3.connect(
            plugin._ro_uri(Path(db_path)), uri=True, check_same_thread=False
        )
    except Exception as exc:  # noqa: BLE001
        plugin._db_warn_once(
            f"[memewiki] 打开词库失败（{db_path}）：{exc}。"
            "只读连接打不开时本地查询会全部落空；"
            "Windows 上请确认路径没有奇怪的权限或占用。"
        )
        return None


async def _reload_db(plugin, *, aliases_io) -> None:
    """同步完换库；重读两张别名表时与别名修改使用同一把锁。"""
    def reload_indexes():
        # 防止回收读取在换库过程中根据只加载了一半的标题/别名建图。
        lock = plugin.__dict__.setdefault("_recycle_index_lock", threading.RLock())
        with lock:
            try:
                plugin._load_local_index()
            finally:
                plugin._invalidate_recycle_index()

    async with plugin._aliases_lock:
        try:
            await aliases_io(reload_indexes)
        finally:
            # 词库换了，梗榜匹配树也要在下一条消息重建。
            plugin._trie = None
            plugin._trie_ready = False
            plugin._scope_tries.clear()
            plugin._trie_building.clear()
