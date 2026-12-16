"""Offline regression tests for real memewiki functions (no AstrBot import).

Run from the plugin directory with:
    python -m unittest discover -s tests -v
Only standard-library dependencies are used; generated files live in system TEMP.
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import hashlib
import html as htmllib
import importlib.util
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import time
import threading
import unicodedata
import unittest
import urllib.parse
from collections import deque
from datetime import datetime
from email.utils import parsedate_to_datetime
from functools import lru_cache
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
MAIN_PATH = ROOT / "main.py"
SYNC_PATH = ROOT / "scripts" / "sync_memes.py"


def _load_main_probes():
    """Compile selected production functions/constants from main.py's AST."""
    tree = ast.parse(MAIN_PATH.read_text(encoding="utf-8"), filename=str(MAIN_PATH))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "MemeWiki")
    wanted_methods = {
        "_fs_path", "_replace_with_retry", "_write_text", "_ro_uri",
        "_strip_mentions", "_clean_text", "_extract_meme_query", "_asked_term",
        "_prefix_index", "_prefix_candidates", "_local_term_block", "_lookup_fast",
        "_all_titles", "_title_lower_set",
        "_alias_target", "_scoped_load", "_scoped_payload", "_valid_scope",
        "_scope_of", "_ensure_v1_backup", "_cache_get", "_cache_put",
        "_community", "_is_blocked",
        "_truthy", "_group_settings", "_group_setting", "_setting", "_flat_config", "_cfg", "_set_setting", "_migrate_flat_config",
        "_set_group_setting", "_manage_only", "_may_manage", "_refuse_manage",
        "_actor_label", "_actor_suffix",
        "_ranking_on", "_note_group_seen", "_trie_terms_for",
        "_trie_snapshot", "_buffer_ranking", "_metric", "_flush_stats_blocking",
        "_cleanup_community", "_ranking_rows", "_day_str",
        "_terms_bucket",
        "_style_of", "_fit_hint", "_budget_hint", "_guidance_text",
        "_miss_hint", "_dict_hint", "_entry_text", "_clip", "_source_video_line",
        "_html_to_text",
        "_md_inline_runs", "_md_wrap", "_md_paragraphs",
        "_font_serif", "_paper_image", "_paper_decor", "_dashed_line", "_is_bold_face",
        "_is_single_digit", "_is_single_alnum",
        "_scope_label", "_annual_data", "_annual_summary", "_archive_conn",
        "_spec_to_text", "_render_doc", "_render_doc_columns", "_help_spec", "_rich", "_want_image",
        "_archive_page", "_archive_search_summary", "_summarize_search", "_summary_prompt",
        "_tag_catalog", "_tag_catalog_path", "_archive_hint_usable", "_catalog_prompt_block",
        "_summary_format_rules", "_submit_video", "_api_contrib_video", "_video_status_note", "contribute_video_cmd", "contribute_status_cmd",
        "_schedule_search_summary", "_find", "_local_lookup", "_search_online",
        "_pick_gate_providers", "_pick_gate_provider", "_group_label", "_set_group_label", "_scope_overview",
        "_archive_tags_value", "_archive_effective_tags", "_catalog_complete", "_catalog_state",
        "_worth_search", "_archive_resolve", "_archive_commit", "_archive_preview", "_archive_correction_prompt",
        "_archive_batch_state", "_api_archive_batch_state", "_api_archive_batch_cancel",
        "_archive_batch_message",
        "_api_archive_summarize", "_api_archive_summarize_batch", "_archive_batch_run",
        "_archive_pending_count", "_archive_pending_terms", "_archive_batch_targets",
        "_api_archive_detail", "_api_contrib_create", "_api_contrib_request", "_api_contrib_rotate", "_api_contrib_connect", "_api_terms_save", "_api_terms_delete", "_summary_hint_usable",
        "_contrib_create_core",
        "_sync_today_count",
        "_sync_ts",
        "_extras_enabled", "_source_of", "_hit_exact",
        "_source_from_item", "_age_label",
        "_alias_entry", "_aliases_bucket", "_effective_aliases",
        "_load_aliases", "_save_aliases", "_reconcile_aliases",
        "_reconcile_aliases_locked", "_render_card",
        "_parse_expires", "_read_credentials", "_write_credentials",
        "_mark_token_invalid", "_credential_state", "_contribute_on",
        "feedback_cmd", "_feedback_split", "_feedback_take", "_feedback_keep",
        "_feedback_drop", "_entry_row", "_feedback_propose", "_feedback_send_core", "_feedback_content_md", "_html_to_md", "_md_replace",
        "_feedback_submit", "_feedback_on_message", "feedback_watch",
        "_contribute_admin", "_require_contrib", "_wiki_request",
        "_public_lookup", "_submissions_conn", "_submission_find_idem",
        "_submission_by_prefix", "_submission_add", "_submission_update",
        "_submission_recent", "_submission_prune_synced", "_quota_add", "_quota_count",
        "_contrib_quota_block", "_parse_upload", "_validate_contribution",
        "_merge_list", "_split_keywords", "_status_label", "_short_id",
        "_alias_pending", "_slug_of", "alias_cmd", "_alias_upload_core", "_alias_upload_flow", "_alias_upload_execute", "_api_alias_upload",
        "_archive_put", "_archive_get", "_archive_enabled", "_normalize_query",
        "_contrib_counts",
        "_build_term_indexes", "_local_exact", "_pick_candidates",
        "_pending_pick_put", "_pending_pick_get", "_pick_data", "_entry_reply",
        "meme_cmd", "_sender_identity",
        "_keyword_pick_list", "_pick_list_reply",
        "_db_row_data", "_user_term_data",
        "_guess_on", "_guess_seconds", "_guess_hash", "_parse_scores",
        "_judge_by_keywords", "_guess_ranking", "_guess_hint", "_guess_quiz_spec",
        "_guess_result_spec", "_guess_names", "_guess_top", "_guess_score_save",
        "_guess_entry", "_pick_judge_provider", "_guess_on_message",
        "_quiz_prompt", "_judge_round", "_guess_finish", "_guess_send", "guess_cmd", "_is_self",
        "prefetch_meme", "_watch_group_message", "_message_text", "_ranking_message_text", "_ranking_term_allowed",
        "_ranking_lock", "_ranking_delete", "_flush_stats_locked", "rank_cmd", "_api_ranking_delete",
        "_recycle_key", "_recycle_keys", "_recycled", "_external_for_term", "_archive_delete",
        "_archive_material", "_archive_summary_commit", "_archive_rewrite", "_archive_save_material",
        "_api_archive", "_api_archive_delete", "_api_archive_save", "_archive_clear", "archive_cmd",
        "_archive_ttl", "_archive_miss_ttl", "_archive_days", "_split_sections",
        "_detail_file", "_write_detail_cache", "_term_permit", "_detail_cached", "_cand_online_fill", "_astrbot_search_status", "_astrbot_search", "_gate_llm", "_gate_mode", "_gate_timeout", "_network_stage",
        "_search_mode", "_allow_plugin_search", "_allow_model_hint", "_no_search_hint", "_remember_hit",
        "lookup", "_local_detail", "_humanize_search", "_json_pairs", "_one_line", "_search_hint",
        "_pick_readable_db_path", "_db_count", "_db_body_rows", "_db_full_list_verified", "_db_signature",
        "_readable_db_path", "_db_warn_once",
        "_sync_budget", "_sync_cmd", "_sync_summary_from", "_sync_progress_text",
        "_store_conn", "_sqlite_file_stamp", "_init_archive_schema", "_init_community_schema", "_init_submissions_schema",
        "_recycle_tombstones", "_recycled_async", "_build_recycle_index", "_invalidate_recycle_index", "_cancel_recycled_requests",
        "_archive_term_key", "_archive_item", "_live_archive_material", "_archive_touch", "_archive_miss_top",
        "_metrics_snapshot", "_metrics_trend", "_ranking_db_lock", "_source_coverage", "_archive_miss_items",
        "_api_source_coverage", "_api_miss", "_api_miss_ignore", "_archive_miss_ignore", "_guess_score_delete", "_alias_pending_items",
        "_api_stats", "_archive_stats", "_api_alias_pending", "_api_alias_reconcile", "_api_guess_top", "_search_fallback_status", "_search_fallback",
        "_wake_words", "slang_cmd", "contribute_upload_cmd", "contribute_keyword_cmd", "_terms_recycled",
        "_video_prepare", "_video_drop_unissued", "_video_record_receipt",
        "_json_body", "_aliases_io", "_prune_timed_cache", "_persist_aliases", "_delete_saved_alias",
        "_report_cache_seconds", "_api_aliases_save", "_api_aliases_delete", "_api_alias_delete", "_api_report",
        "_reload_db", "_save_state", "_persist_state", "_cache_sweep", "_invalidate_term_cache",
    }
    wanted_constants = {
        "_EDGE_CHARS", "_AT_MENTION", "_WAKE_WORDS", "_ASK_PATTERN",
        "_BARE_PATTERN", "_BARE_STRIP", "_ASK_ABOUT", "_TERM_MISS",
        "_STOP_WORDS", "_PREFIX_SKIP", "_CHAT_EXACT", "_CHAT_PHRASES",
        "_SENTQ_PATTERN", "_DEREF_PATTERN", "_SCOPE_RE", "_GATE_PROMPT", "_SEARCH_MODES", "_MISS_TTL", "_HIT_TTL",
        "CACHE_TTL", "CACHE_MAX", "API_BASE", "UA",
        "_RANKING_SKIP_TERMS", "_MD_BOLD_RE",
        "_PAPER_BG", "_PAPER_GRID", "_PAPER_EDGE", "_INK", "_INK_TITLE",
        "_INK_SOFT", "_INK_FAINT", "_ACCENT", "_LINE", "_NOTE",
        "_FONT_CANDIDATES_SERIF", "_FONT_CANDIDATES_SERIF_BOLD",
        "_FONT_CANDIDATES_REG", "_FONT_CANDIDATES_BOLD", "_FONT_DIR",
        "_FONT_BUNDLED_REG", "_FONT_BUNDLED_BOLD", "_RENDER_THEME", "_load_font",
        "_CJK_RUN", "_ASCII_RUN", "_CANDIDATE_STOP", "_CANDIDATE_REPEAT",
        "_CANDIDATE_PUNCT",
        "_STYLE_LABELS", "_HELP_SECTIONS", "_LEGACY_CONFIG", "_LEGACY_MISSING",
        "_SOCIAL_PHRASES", "_ARCHIVE_JUNK", "_SUBMIT_LABELS", "SEARCH_CLIP",
        "WIKI_ORIGIN", "INTEGRATION_ENTRY_PATH", "INTEGRATION_REQUEST_PATH", "INTEGRATION_VIDEO_PATH",
        "ARCHIVE_REFRESH_DIRECTION", "ARCHIVE_BATCH_CHUNK", "ARCHIVE_BATCH_BUDGET", "ARCHIVE_BATCH_MIN_ROOM",
        "PUBLIC_MEMES_PATH", "_QUIZ_PROMPT",
        "PLUGIN_DIR", "SYNC_SCRIPT", "SYNC_HARD_TIMEOUT", "SYNC_TIMEOUT_MSG",
        "SYNC_BUDGET_DEFAULT", "SYNC_BUDGET_MIN", "SYNC_BUDGET_MAX", "SYNC_SUMMARY_PREFIX",
        "CATALOG_PROMPT_NAMES", "CATALOG_PROMPT_CHARS",
        "_CAND_ONLINE_MAX", "_FEEDBACK_TTL", "_FEEDBACK_PENDING_MAX", "_CONTRIB_CONFIRM_MAX", "_PENDING_CONFIRM_MAX", "_REPORT_CACHE_MAX",
        "MISS_SENTINEL", "FAST_TIMEOUT", "TIMEOUT", "MAX_CHARS",
    }
    module_funcs = {
        "_aliases_io", "_day_str", "_fs_path", "_json_body", "_prune_timed_cache",
        "_retry_after", "_scoped_load", "_scoped_payload", "_source_video_line",
        "_valid_scope", "_write_text", "font_source", "_replace_with_retry",
    }
    helpers = [
        n for n in tree.body
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
        and (n.name in wanted_methods or n.name in module_funcs)
    ]
    module_classes = [
        n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "_TermTrie"
    ]
    module_consts = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            names = {t.id for t in node.targets if isinstance(t, ast.Name)}
            if names & wanted_constants:
                module_consts.append(node)
    body = []
    def _is_filter_decorator(node):
        target = node.func if isinstance(node, ast.Call) else node
        return (
            isinstance(target, ast.Attribute)
            and isinstance(target.value, ast.Name)
            and target.value.id == "filter"
        )

    for node in cls.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted_methods:
            # 命令方法带 @filter.command 装饰器；Probe 里没有 AstrBot 的 filter，
            # 只去掉它，保留 @staticmethod 之类的语义。
            node.decorator_list = [
                deco for deco in node.decorator_list if not _is_filter_decorator(deco)
            ]
            body.append(node)
        elif isinstance(node, ast.Assign):
            names = {t.id for t in node.targets if isinstance(t, ast.Name)}
            if names & wanted_constants:
                body.append(node)
    probe = ast.ClassDef(name="Probe", bases=[], keywords=[], body=body, decorator_list=[])
    ast.fix_missing_locations(probe)
    from PIL import Image, ImageDraw, ImageFont
    guard_spec = importlib.util.spec_from_file_location("mw_recycle_guard_test", ROOT / "recycle_guard.py")
    guard = importlib.util.module_from_spec(guard_spec)
    guard_spec.loader.exec_module(guard)
    source_spec = importlib.util.spec_from_file_location("mw_correction_source_test", ROOT / "correction_source.py")
    source = importlib.util.module_from_spec(source_spec)
    source_spec.loader.exec_module(source)
    import sys
    package = type(sys)("mw_archive_draft_test")
    package.__path__ = [str(ROOT)]
    sys.modules[package.__name__] = package
    # 服务模块走 from ..recycle_guard / ..correction_source 相对导入；这里把已按独立
    # 模块名加载的同两份文件登记到包路径下，保证 SourceReadError 等类型全仓只有一份。
    sys.modules[package.__name__ + ".recycle_guard"] = guard
    sys.modules[package.__name__ + ".correction_source"] = source
    draft = importlib.import_module(package.__name__ + ".archive_draft")
    catalog = importlib.import_module(package.__name__ + ".tag_catalog")
    gate = importlib.import_module(package.__name__ + ".gate")
    render_svc = importlib.import_module(package.__name__ + ".services.render_svc")
    quiz_svc = importlib.import_module(package.__name__ + ".services.quiz_svc")
    sync_svc = importlib.import_module(package.__name__ + ".services.sync_svc")
    community_svc = importlib.import_module(package.__name__ + ".services.community_svc")
    archive_svc = importlib.import_module(package.__name__ + ".services.archive_svc")
    contrib_svc = importlib.import_module(package.__name__ + ".services.contrib_svc")
    lookup_svc = importlib.import_module(package.__name__ + ".services.lookup_svc")
    webui_svc = importlib.import_module(package.__name__ + ".services.webui_svc")
    ns = {"__file__": str(MAIN_PATH), "sys": sys, "parse_summary":draft.parse_summary, "tag_catalog": catalog, "gate": gate, "metadata_values":draft.metadata_values, "SourceReadError":source.SourceReadError, "correction_urls":source.correction_urls, "fetch_correction_sources":source.fetch_correction_sources,"recycle_key": guard.recycle_key, "recycle_lock": guard.recycle_lock, "os": os, "Path": Path, "contextlib": contextlib, "time": time,
          "re": re, "urllib": urllib, "threading": threading, "unicodedata": unicodedata, "sqlite3": sqlite3, "asyncio": asyncio, "json": json,
          "hashlib": hashlib, "datetime": datetime, "deque": deque, "logger": mock.Mock(),
          "htmllib": htmllib, "lru_cache": lru_cache, "tempfile": tempfile,
          "read_tombstones": guard.read_tombstones,
          "parsedate_to_datetime": parsedate_to_datetime,
          "Image": Image, "ImageDraw": ImageDraw, "ImageFont": ImageFont,
          "render_svc": render_svc, "quiz_svc": quiz_svc,
          "sync_svc": sync_svc, "community_svc": community_svc,
          "archive_svc": archive_svc, "contrib_svc": contrib_svc,
          "lookup_svc": lookup_svc, "webui_svc": webui_svc}
    exec(compile(ast.Module(body=module_consts + helpers + module_classes + [probe], type_ignores=[]), str(MAIN_PATH), "exec"), ns)
    ns["MemeWiki"] = ns["Probe"]
    for helper in helpers:
        setattr(ns["Probe"], helper.name, staticmethod(ns[helper.name]))
    ns["Probe"]._load_font = staticmethod(ns["_load_font"])
    ns["Probe"]._prefix_cache = None
    ns["Probe"]._titles_cache = None
    ns["Probe"]._titles_lower_cache = None
    if "_TermTrie" in ns:
        ns["Probe"]._TermTrie = ns["_TermTrie"]
    return ns["Probe"]


Probe = _load_main_probes()


def _service_module(name):
    """拿真正的服务模块对象；服务内部自绑的名字（read_tombstones 等）要 patch 它。"""
    import sys
    return sys.modules["mw_archive_draft_test.services." + name]


archive_svc = _service_module("archive_svc")
contrib_svc = _service_module("contrib_svc")
lookup_svc = _service_module("lookup_svc")
webui_svc = _service_module("webui_svc")


def load_sync_module():
    spec = importlib.util.spec_from_file_location("memewiki_sync_test", SYNC_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class MainQueryTests(unittest.TestCase):
    def test_extracts_real_query_functions_and_common_forms(self):
        p = Probe()
        p._titles = {}
        p._title_exists = lambda value: value in {"阿一古", "已取餐"}
        p._WAKE_WORDS = ("ds",)
        self.assertEqual(p._clean_text("@小明 ds阿一古"), "阿一古")
        self.assertEqual(p._clean_text("dssq"), "dssq")
        self.assertEqual(p._extract_meme_query("阿一古是什么意思"), "阿一古")
        self.assertEqual(p._asked_term("阿一古是什么意思"), "阿一古")
        self.assertIsNone(p._extract_meme_query("哈哈"))

    def test_prefix_single_and_multiple_candidates(self):
        p = Probe()
        p._titles = {"杂鱼健身": "one", "杂鱼文学": "two", "猫猫": "three"}
        p._db = lambda: None
        p._is_blocked = lambda term, scope="": False
        self.assertEqual(p._prefix_candidates("杂鱼"), ["杂鱼健身", "杂鱼文学"])
        self.assertEqual(p._prefix_candidates("猫"), [])
        p._titles = {"杂鱼健身": "one"}
        p._prefix_cache = None
        self.assertEqual(p._prefix_candidates("杂鱼"), ["杂鱼健身"])

    def test_lookup_fast_only_guesses_unique_prefix(self):
        p = Probe()
        p._lookup_slang = lambda query, scope="": None
        p._find_user_term = lambda query, scope="": None
        p._slang = {}
        p._user_terms = {}
        p._aliases = {}
        p._aliases_groups = {}
        p._titles = {"杂鱼健身": "one", "杂鱼文学": "two"}
        p._db = lambda: None
        p._is_blocked = lambda term, scope="": False
        async def local_lookup(title, strict=False, scope=""):
            return {"title": title} if title in p._titles else None
        p._local_lookup = local_lookup
        p._entry_text = lambda data, for_llm=True, lite=False: "ENTRY:" + data["title"]
        self.assertEqual(asyncio.run(p._lookup_fast("杂鱼")), "")
        p._titles = {"杂鱼健身": "one"}
        p._prefix_cache = None
        self.assertIn("ENTRY:杂鱼健身", asyncio.run(p._lookup_fast("杂鱼")))

    def test_local_term_block_preserves_user_slang_fallback(self):
        p = Probe()
        p._find_user_term = lambda text, scope="": ("猛攻区", {"meaning": "群里自定义术语"}) if text == "猛攻区" else None
        p._lookup_slang = lambda text, scope="": "群内解释" if text == "群梗" else ""
        self.assertIn("【群内黑话】猛攻区", p._local_term_block("猛攻区"))
        self.assertIn("【群内梗】群梗", p._local_term_block("群梗"))
        self.assertEqual(p._local_term_block("无匹配"), "")


class MainPersistenceTests(unittest.TestCase):
    def test_write_text_writes_utf8_lf_without_bom(self):
        with tempfile.TemporaryDirectory(prefix="memewiki-write-") as tmp:
            path = Path(tmp) / "nested" / "terms.json"
            Probe._write_text(path, "中文\r\nsecond\n")
            raw = path.read_bytes()
            self.assertFalse(raw.startswith(b"\xef\xbb\xbf"))
            self.assertEqual(raw, "中文\r\nsecond\n".encode("utf-8"))

    def test_write_failure_preserves_old_file_and_cleans_temp(self):
        with tempfile.TemporaryDirectory(prefix="memewiki-fail-") as tmp:
            path = Path(tmp) / "terms.json"
            path.write_bytes(b"old content")
            with mock.patch("os.replace", side_effect=OSError("simulated replace failure")):
                with self.assertRaisesRegex(OSError, "simulated replace failure"):
                    Probe._write_text(path, "new content")
            self.assertEqual(path.read_bytes(), b"old content")
            self.assertEqual(list(path.parent.glob("*.tmp")), [])

    def test_long_path_write_replace_and_cleanup(self):
        # Exercise actual open/replace, not a mocked _fs_path. Build a long path
        # from short components so Windows does not reject a single component.
        tmp = tempfile.TemporaryDirectory(prefix="memewiki-long-")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        parent = root
        while len(str(parent / "x")) < 215:
            parent = parent / ("d" * 38)
            parent.mkdir()
        path = parent / ("file-" + "n" * 75 + ".txt")
        if os.name == "nt":
            self.assertGreater(len(str(path)), 260)
            self.assertTrue(Probe._fs_path(path).startswith("\\\\?\\"))
        Probe._write_text(path, "long path ✓\n")
        self.assertEqual(path.read_text(encoding="utf-8"), "long path ✓\n")
        self.assertFalse(path.with_name(path.name + ".tmp").exists())
        path.unlink()
        if os.name == "nt":
            # Remove the deepest directory using the same long-path helper.
            while parent != root:
                parent.rmdir()
                parent = parent.parent

    def test_read_only_uri_round_trips_unicode_space_and_hash(self):
        with tempfile.TemporaryDirectory(prefix="mw uri 中文 # ") as tmp:
            path = Path(tmp) / "词 库 #1.db"
            with sqlite3.connect(path) as conn:
                conn.execute("CREATE TABLE memes(title TEXT)")
                conn.execute("INSERT INTO memes VALUES ('梗')")
            uri = Probe._ro_uri(path)
            self.assertIn("%23", uri)
            self.assertIn("%20", uri)
            conn = sqlite3.connect(uri, uri=True)
            try:
                self.assertEqual(conn.execute("SELECT title FROM memes").fetchone()[0], "梗")
            finally:
                conn.close()


class SyncRefreshRegressionTests(unittest.TestCase):
    def test_failed_updated_detail_is_retried_on_next_incremental_run(self):
        """Regression: failed refresh must remain pending across sync executions."""
        sync = load_sync_module()
        with tempfile.TemporaryDirectory(prefix="memewiki-refresh-") as tmp:
            data = Path(tmp)
            (data / "details").mkdir()
            slug = "item"
            (data / "items.json").write_text(json.dumps({"items": [
                {"slug": slug, "title": "梗", "updated_at": "old", "summary": "old"}
            ]}), encoding="utf-8")
            detail_path = data / "details" / "item.json"
            detail_path.write_text(json.dumps({"item": {"title": "梗", "summary": "stale"}}), encoding="utf-8")
            changed = {"slug": slug, "title": "梗", "updated_at": "new", "summary": "new"}
            attempts = []
            def failed_get(url, what, **kw):
                attempts.append((url, what))
                return None
            argv = ["sync_memes.py", "--data-dir", str(data), "--sleep", "0"]
            with mock.patch.object(sync, "fetch_list", return_value=([changed], {"pages": 1})), \
                 mock.patch.object(sync, "api_get_retry", side_effect=failed_get), \
                 mock.patch.object(sync.subprocess, "run", return_value=mock.Mock(returncode=0, stdout="", stderr="")), \
                 mock.patch.object(sync.sys, "argv", argv):
                first_rc = sync.main()
            self.assertEqual(first_rc, 0)
            self.assertEqual(len(attempts), 1)
            self.assertEqual(json.loads(detail_path.read_text(encoding="utf-8"))["item"]["summary"], "stale")

            attempts.clear()
            with mock.patch.object(sync, "fetch_list", return_value=([changed], {"pages": 1})), \
                 mock.patch.object(sync, "api_get_retry", side_effect=failed_get), \
                 mock.patch.object(sync.subprocess, "run", return_value=mock.Mock(returncode=0, stdout="", stderr="")), \
                 mock.patch.object(sync.sys, "argv", argv):
                second_rc = sync.main()
            self.assertEqual(second_rc, 0)
            self.assertGreater(len(attempts), 0, "updated detail should be retried on the next run")


if __name__ == "__main__":
    unittest.main()
