# -*- coding: utf-8 -*-
"""Topic Silence Guard unit tests (no host, no real messages)."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLUGIN_ROOT))
import plugin as tsg  # noqa: E402


PNG_BYTES = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32
JPEG_BYTES = b"\xff\xd8\xff\xe0" + b"\x00" * 32
GIF_BYTES = b"GIF89a" + b"\x00" * 32


class FakeSend:
    def __init__(self, results=None, hybrid_results=None):
        self.results = list(results or [])
        self.hybrid_results = list(hybrid_results or [])
        self.calls = []
        self.hybrid_calls = []

    async def text(self, text, stream_id):
        self.calls.append((text, stream_id))
        if self.results:
            result = self.results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result
        return True

    async def hybrid(self, segments, stream_id):
        self.hybrid_calls.append((segments, stream_id))
        if self.hybrid_results:
            result = self.hybrid_results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result
        return True


class FakeConfig:
    def __init__(self, values=None):
        self.values = dict(values or {})

    async def get(self, key, default=None):
        return self.values.get(key, default)


class FakeContext:
    def __init__(self, data_dir: Path, send: FakeSend, config: FakeConfig):
        self.paths = SimpleNamespace(data_dir=data_dir)
        self.send = send
        self.config = config
        self.logger = logging.getLogger("topic_silence_guard.test")


def make_message(text="这是测试话题", user_id="1001", message_id="m1", session_id="s1", group_id="g1", platform="qq", account_id="2000000001"):
    return {
        "message_id": message_id,
        "platform": platform,
        "account_id": account_id,
        "session_id": session_id,
        "is_notify": False,
        "message_info": {
            "user_info": {"user_id": user_id, "user_nickname": "测试用户"},
            "group_info": {"group_id": group_id, "group_name": "测试群"},
        },
        "raw_message": [{"type": "text", "data": text}],
    }


def make_config(enabled=True, scope="session", rules=None, retries=2, fallback="", permission=None):
    if rules is None:
        rules = [
            {
                "id": "r1",
                "name": "测试规则",
                "enabled": True,
                "keywords": ["测试话题"],
                "regexes": [],
                "case_sensitive": False,
                "reply_text": "这个话题先停一下。",
                "silence_seconds": 600,
            }
        ]
    cfg = {
        "plugin": {"enabled": enabled, "config_version": "0.1.0"},
        "settings": {
            "silence_scope": scope,
            "send_retries": retries,
            "send_retry_delay_seconds": 0.0,
            "send_timeout_seconds": 1.0,
            "fallback_reply_text": fallback,
            "dedupe_ttl_seconds": 86400,
        },
        "rules": rules,
    }
    return tsg.TopicSilenceConfig.model_validate(cfg)


class TopicSilenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.media_dir = self.root / "media"
        self.media_dir.mkdir(parents=True)
        self._media_patch = patch.object(tsg, "MEDIA_DIR", self.media_dir)
        self._media_patch.start()
        self.addCleanup(self._media_patch.stop)
        self.data_dir = self.root / "data" / "plugins" / "local.topic-silence-guard"
        self.send = FakeSend()
        self.ctx = FakeContext(self.data_dir, self.send, FakeConfig())
        self.plugin = tsg.TopicSilenceGuard()
        self.plugin._set_context(self.ctx)
        self.plugin.set_plugin_config(make_config().model_dump())
        await self.plugin.on_load()

    async def asyncTearDown(self):
        self.tmp.cleanup()

    async def test_dry_run_reports_match_and_is_read_only(self):
        before = self.plugin._state_path.read_bytes() if self.plugin._state_path.exists() else None
        snapshot = (
            dict(self.plugin._handled_events),
            list(self.plugin._audit_events),
            list(self.plugin._trigger_times),
            dict(self.plugin._silences),
            dict(self.plugin._quiet_users),
            set(self.plugin._operators),
            self.plugin._operators_refreshed_at,
        )
        with patch("plugin.random.random", return_value=0.0) as roll:
            result = await self.plugin.webui_dry_run("这个是测试话题", "1001", "群聊", "g1", "qq")
        self.assertTrue(result["triggered"])
        self.assertEqual(result["rule_id"], "r1")
        self.assertEqual(result["rule_name"], "测试规则")
        self.assertIn("测试话题", result["matched"][0])
        self.assertEqual(result["probability_percent"], 100)
        self.assertEqual(result["silence_seconds"], 600)
        self.assertTrue(result["will_send_reply"])
        self.assertIn("仅当前会话", result["silence_scope_label"])
        self.assertIn("将触发规则", result["summary"])
        self.assertEqual(roll.call_count, 1)
        self.assertEqual(self.send.calls, [])
        self.assertEqual(
            snapshot,
            (
                dict(self.plugin._handled_events),
                list(self.plugin._audit_events),
                list(self.plugin._trigger_times),
                dict(self.plugin._silences),
                dict(self.plugin._quiet_users),
                set(self.plugin._operators),
                self.plugin._operators_refreshed_at,
            ),
        )
        self.assertEqual(
            before,
            self.plugin._state_path.read_bytes() if self.plugin._state_path.exists() else None,
        )
        last = await self.plugin.webui_dry_run_result()
        self.assertEqual(last["rule_id"], "r1")
        self.assertIn("试运行", last["summary"])
        fresh = await tsg.TopicSilenceGuard().webui_dry_run_result()
        self.assertEqual(fresh["steps"], [])
        self.assertIn("试运行", fresh["summary"])

    async def test_dry_run_reports_regex_match(self):
        cfg = make_config(
            rules=[
                {
                    "id": "rx",
                    "name": "正则规则",
                    "enabled": True,
                    "keywords": [],
                    "regexes": ["^正则.*"],
                    "reply_text": "正则回复",
                    "trigger_probability_percent": 100,
                }
            ]
        )
        self.plugin.set_plugin_config(cfg.model_dump())
        await self.plugin.on_load()
        with patch("plugin.random.random", return_value=0.0):
            result = await self.plugin.webui_dry_run("正则测试", "1007", "私聊", "", "qq")
        self.assertTrue(result["triggered"])
        self.assertEqual(result["rule_id"], "rx")
        self.assertIn("正则", result["matched"][0])
        self.assertIn("^正则.*", result["matched"][0])
        self.assertEqual(self.send.calls, [])

    async def test_dry_run_probability_miss_stops_or_continues(self):
        cfg = make_config(
            rules=[
                {
                    "id": "a",
                    "name": "A",
                    "enabled": True,
                    "keywords": ["x"],
                    "regexes": [],
                    "reply_text": "A 的回复",
                    "trigger_probability_percent": 0,
                    "continue_on_probability_miss": False,
                },
                {
                    "id": "b",
                    "name": "B",
                    "enabled": True,
                    "keywords": ["x"],
                    "regexes": [],
                    "reply_text": "B 的回复",
                    "trigger_probability_percent": 100,
                },
            ]
        )
        self.plugin.set_plugin_config(cfg.model_dump())
        await self.plugin.on_load()
        with patch("plugin.random.random", side_effect=[0.5]) as roll:
            stopped = await self.plugin.webui_dry_run("x")
        self.assertFalse(stopped["triggered"])
        self.assertEqual(len(stopped["steps"]), 1)
        self.assertFalse(stopped["steps"][0]["probability_hit"])
        self.assertIn("停止后续匹配", stopped["steps"][0]["outcome"])
        self.assertIn("停止匹配", stopped["reason"])
        self.assertEqual(roll.call_count, 1)
        self.assertEqual(self.send.calls, [])
        cfg.rules[0].continue_on_probability_miss = True
        self.plugin.set_plugin_config(cfg.model_dump())
        await self.plugin.on_load()
        with patch("plugin.random.random", side_effect=[0.5, 0.0]) as roll:
            continued = await self.plugin.webui_dry_run("x")
        self.assertTrue(continued["triggered"])
        self.assertEqual(continued["rule_id"], "b")
        self.assertEqual(len(continued["steps"]), 2)
        self.assertTrue(continued["steps"][0]["continue_on_probability_miss"])
        self.assertEqual(roll.call_count, 2)
        self.assertEqual(self.send.calls, [])

    async def test_dry_run_filters_operator_quiet_and_disabled(self):
        self.ctx.config.values["plugin.permission"] = ["qq:1001"]
        self.plugin._operators = set()
        self.plugin._operators_refreshed_at = 123.0
        bypassed = await self.plugin.webui_dry_run("测试话题", "1001", "群聊", "", "qq")
        self.assertFalse(bypassed["triggered"])
        self.assertTrue(bypassed.get("bypassed"))
        self.assertEqual(bypassed["steps"], [])
        self.assertEqual(self.plugin._operators, set())
        self.assertEqual(self.plugin._operators_refreshed_at, 123.0)
        self.plugin._quiet_users["1002"] = None
        quieted = await self.plugin.webui_dry_run("测试话题", "1002", "群聊", "", "qq")
        self.assertFalse(quieted["triggered"])
        self.assertIn("完全静默", quieted["reason"])
        self.plugin._silences["global|qq|1003"] = {
            "user_id": "1003",
            "platform": "qq",
            "scope": "global",
            "until": time.time() + 600,
        }
        silenced = await self.plugin.webui_dry_run("测试话题", "1003", "群聊", "", "qq")
        self.assertFalse(silenced["triggered"])
        self.assertIn("话题静默", silenced["reason"])
        self.plugin.set_plugin_config(make_config(enabled=False).model_dump())
        await self.plugin.on_load()
        disabled = await self.plugin.webui_dry_run("测试话题", "1004", "群聊", "", "qq")
        self.assertFalse(disabled["triggered"])
        self.assertIn("未启用", disabled["reason"])
        self.assertEqual(self.send.calls, [])

    async def test_dry_run_without_session_reports_no_reply(self):
        with patch("plugin.random.random", return_value=0.0):
            result = await self.plugin.webui_dry_run("这是测试话题")
        self.assertTrue(result["triggered"])
        self.assertFalse(result["will_send_reply"])
        self.assertIn("不会发送固定回复", result["reason"])
        self.assertIn("不会发送", result["summary"])
        self.assertEqual(self.send.calls, [])

    async def test_dry_run_input_validation_and_session_silence(self):
        empty = await self.plugin.webui_dry_run("   ", "1001", "群聊", "", "qq")
        self.assertFalse(empty["triggered"])
        self.assertIn("消息为空", empty["reason"])
        bad_sender = await self.plugin.webui_dry_run("测试话题", "abc", "群聊", "", "qq")
        self.assertIn("数字", bad_sender["reason"])
        bad_type = await self.plugin.webui_dry_run("测试话题", "1001", "频道", "", "qq")
        self.assertIn("会话类型", bad_type["reason"])
        key = self.plugin._silence_key("session", "qq", "g9", "g9", "1005")
        self.plugin._silences[key] = {
            "user_id": "1005",
            "platform": "qq",
            "scope": "session",
            "until": time.time() + 600,
        }
        silent = await self.plugin.webui_dry_run("测试话题", "1005", "群聊", "g9", "qq")
        self.assertIn("话题静默", silent["reason"])
        self.assertFalse(silent["triggered"])
        with patch("plugin.random.random", return_value=0.0):
            not_silent = await self.plugin.webui_dry_run("测试话题", "1005", "群聊", "", "qq")
        self.assertTrue(not_silent["triggered"])
        cfg = make_config(
            rules=[
                {
                    "id": "p",
                    "name": "仅私聊",
                    "enabled": True,
                    "keywords": ["词"],
                    "regexes": [],
                    "reply_text": "私聊回复",
                    "trigger_probability_percent": 100,
                    "scope_chat_types": ["私聊"],
                }
            ]
        )
        self.plugin.set_plugin_config(cfg.model_dump())
        await self.plugin.on_load()
        with patch("plugin.random.random", return_value=0.0):
            skipped = await self.plugin.webui_dry_run("词", "1006", "群聊", "", "qq")
            hit = await self.plugin.webui_dry_run("词", "1006", "私聊", "", "qq")
        self.assertFalse(skipped["triggered"])
        self.assertEqual(skipped["steps"], [])
        self.assertTrue(hit["triggered"])
        self.assertEqual(self.send.calls, [])
    def test_dry_run_page_declaration(self):
        declaration = json.loads((PLUGIN_ROOT / "webui.json").read_text(encoding="utf-8"))
        page = next(item for item in declaration["pages"] if item["id"] == "dry-run")
        self.assertEqual(page["mode"], "declarative")
        self.assertEqual(page["queries"]["result"]["api"], "webui_dry_run_result")
        run = page["actions"]["run"]
        self.assertEqual(run["api"], "webui_dry_run")
        self.assertNotIn("arguments", run)
        self.assertEqual(set(run["parameters"]), {"text", "sender_id", "chat_type", "session_id", "platform"})
        input_names = set()
        stack = list(page["content"])
        while stack:
            node = stack.pop()
            if node.get("type") in {"input", "select"}:
                input_names.add(node["name"])
            stack.extend(node.get("children", []))
        self.assertEqual(input_names, set(run["parameters"]))
    def _write_image(self, name="图片.png", data=PNG_BYTES):
        path = self.media_dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return str(Path(name).as_posix())

    async def test_keyword_hit_aborts_sends_once_and_silences(self):
        result = await self.plugin.filter_message(make_message())
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls, [("这个话题先停一下。", "s1")])
        self.assertEqual(len(self.plugin._silences), 1)
        entry = next(iter(self.plugin._silences.values()))
        self.assertEqual(entry["user_id"], "1001")
        self.assertEqual(entry["scope"], "session")
        self.assertGreater(entry["until"], time.time() + 500)

    async def test_no_match_continues(self):
        result = await self.plugin.filter_message(make_message(text="普通聊天"))
        self.assertIsNone(result)
        self.assertEqual(self.send.calls, [])
        self.assertEqual(self.plugin._silences, {})

    async def test_regex_hit(self):
        cfg = make_config(rules=[{
            "id": "regex-rule", "name": "正则", "enabled": True,
            "keywords": [], "regexes": [r"bug\s+\d+"], "case_sensitive": False,
            "reply_text": "正则命中回复", "silence_seconds": 60,
        }])
        self.plugin.set_plugin_config(cfg.model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="发现 BUG 42 了"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls[0][0], "正则命中回复")

    async def test_first_enabled_rule_wins_and_disabled_rule_skipped(self):
        rules = [
            {"id": "off", "enabled": False, "keywords": ["测试话题"], "reply_text": "off", "silence_seconds": 1},
            {"id": "first", "enabled": True, "keywords": ["测试话题"], "reply_text": "first", "silence_seconds": 60},
            {"id": "second", "enabled": True, "keywords": ["测试话题"], "reply_text": "second", "silence_seconds": 60},
        ]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        await self.plugin.filter_message(make_message())
        self.assertEqual(self.send.calls, [("first", "s1")])

    async def test_chat_type_scope_limits_rule_to_group_or_private(self):
        rules = [
            {"id": "group-only", "enabled": True, "scope_chat_types": ["群聊"], "keywords": ["测试话题"], "reply_text": "群聊限定", "silence_seconds": 60},
            {"id": "private-only", "enabled": True, "scope_chat_types": ["私聊"], "keywords": ["测试话题"], "reply_text": "私聊限定", "silence_seconds": 60},
        ]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        group_result = await self.plugin.filter_message(make_message(text="测试话题", message_id="g-scope-1", user_id="1001", session_id="s1", group_id="g1"))
        self.assertEqual(group_result["action"], "abort")
        self.assertEqual(self.send.calls, [("群聊限定", "s1")])
        private_result = await self.plugin.filter_message(make_message(text="测试话题", message_id="p-scope-1", user_id="1002", session_id="s2", group_id=None))
        self.assertEqual(private_result["action"], "abort")
        self.assertEqual(self.send.calls[-1], ("私聊限定", "s2"))

    async def test_chat_type_scope_unspecified_matches_group_and_private(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="g-default-1", session_id="s1"))
        self.assertEqual(self.send.calls[-1], ("这个话题先停一下。", "s1"))
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="p-default-1", user_id="1002", session_id="s2", group_id=None))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls[-1], ("这个话题先停一下。", "s2"))

    async def test_chat_type_scope_skips_out_of_scope_rule_and_tries_next(self):
        rules = [
            {"id": "private-first", "enabled": True, "scope_chat_types": ["私聊"], "keywords": ["测试话题"], "reply_text": "私聊优先", "silence_seconds": 60},
            {"id": "all", "enabled": True, "keywords": ["测试话题"], "reply_text": "通用兜底", "silence_seconds": 60},
        ]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="g-fallback-1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls, [("通用兜底", "s1")])

    async def test_chat_type_scope_schema_choices_and_invalid_value(self):
        schema = tsg.TopicSilenceGuard().get_webui_config_schema(plugin_id="local.topic-silence-guard")
        field = schema["sections"]["general"]["fields"]["rules"]["item_fields"]["scope_chat_types"]
        self.assertEqual(field["choices"], ["群聊", "私聊"])
        self.assertTrue(field.get("multiple"))
        self.assertEqual(field["default"], [])
        with self.assertRaises(Exception):
            make_config(rules=[{"id": "bad-scope", "enabled": True, "scope_chat_types": ["频道"], "keywords": ["测试话题"], "reply_text": "bad"}])

    async def test_active_silence_blocks_without_reply_and_only_same_session(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="m1", session_id="s1"))
        self.send.calls.clear()
        blocked = await self.plugin.filter_message(make_message(text="随便说", message_id="m2", session_id="s1"))
        self.assertEqual(blocked["action"], "abort")
        self.assertEqual(self.send.calls, [])
        allowed = await self.plugin.filter_message(make_message(text="另一个群", message_id="m3", session_id="s2"))
        self.assertIsNone(allowed)

    async def test_global_scope_blocks_other_session(self):
        self.plugin.set_plugin_config(make_config(scope="global").model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        await self.plugin.filter_message(make_message(text="测试话题", message_id="m1", session_id="s1"))
        self.send.calls.clear()
        blocked = await self.plugin.filter_message(make_message(text="另一会话", message_id="m2", session_id="s2"))
        self.assertEqual(blocked["action"], "abort")
        self.assertEqual(self.send.calls, [])

    async def test_silence_expires_and_is_cleaned(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="m1"))
        key = next(iter(self.plugin._silences))
        self.plugin._silences[key]["until"] = time.time() - 1
        result = await self.plugin.filter_message(make_message(text="普通消息", message_id="m2"))
        self.assertIsNone(result)
        self.assertEqual(self.plugin._silences, {})

    async def test_duplicate_event_sends_only_once(self):
        msg = make_message(text="测试话题", message_id="same")
        await asyncio.gather(self.plugin.filter_message(msg), self.plugin.filter_message(msg))
        self.assertEqual(len(self.send.calls), 1)

    async def test_handled_event_survives_restart(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="persist-event"))
        self.assertEqual(len(self.send.calls), 1)
        second = tsg.TopicSilenceGuard()
        send2 = FakeSend()
        ctx2 = FakeContext(self.data_dir, send2, FakeConfig())
        second._set_context(ctx2)
        second.set_plugin_config(make_config().model_dump())
        await second.on_load()
        result = await second.filter_message(make_message(text="测试话题", message_id="persist-event"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(send2.calls, [])

    async def test_silence_survives_restart(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="m1"))
        second = tsg.TopicSilenceGuard()
        send2 = FakeSend()
        ctx2 = FakeContext(self.data_dir, send2, FakeConfig())
        second._set_context(ctx2)
        second.set_plugin_config(make_config().model_dump())
        await second.on_load()
        result = await second.filter_message(make_message(text="普通聊天", message_id="m2"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(send2.calls, [])

    async def test_operator_is_fully_exempt(self):
        self.ctx.config.values["plugin.permission"] = ["qq:9000"]
        await self.plugin._refresh_operators()
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="op1", user_id="9000"))
        self.assertIsNone(result)
        self.assertEqual(self.send.calls, [])
        self.assertEqual(self.plugin._silences, {})
        allowed = await self.plugin.filter_message(make_message(text="普通聊天", message_id="op2", user_id="9000"))
        self.assertIsNone(allowed)

    async def _quiet(self, args):
        await self.plugin.handle_tsg_command(stream_id="s1", text=f"/tsg quiet {args}")
        return self.send.calls[-1][0]

    def _state(self):
        return json.loads((self.data_dir / "state.json").read_text(encoding="utf-8"))

    async def test_quiet_commands(self):
        self.assertIn("为空", await self._quiet("list"))
        self.assertIn("永久", await self._quiet("add 1001"))
        self.assertIn("5 分钟", await self._quiet("add 2002 5"))
        listing = await self._quiet("list")
        self.assertIn("1001 | 永久", listing)
        self.assertIn("2002 | 剩余约 5 分钟", listing)
        self.assertIn("移出", await self._quiet("del 1001"))
        self.assertIn("不在", await self._quiet("del 1001"))
        self.assertIn("移出", await self._quiet("remove 2002"))
        self.assertEqual(self._state()["quiet_users"], {})
        await self._quiet("add 1001 1")
        await self._quiet("add 1001")
        await self._quiet("add 2002")
        self.assertIn("2 人", await self._quiet("clear"))
        self.assertEqual(self._state()["quiet_users"], {})

    async def test_quiet_help_and_validation(self):
        await self.plugin.handle_tsg_command(stream_id="s1", matched_groups={"tsg_command": "/tsg help"})
        help_text = self.send.calls[-1][0]
        self.assertIn("/tsg quiet", help_text)
        self.assertIn("remove", help_text)
        self.assertIn("help", help_text)
        for args in ("add", "add abc", "add 1 2 3", "del", "del abc", "unknown"):
            self.assertIn("用法", await self._quiet(args))
        self.assertIn("用法", await self._quiet("help"))
        self.assertIn("用法", await self._quiet(""))
        for minutes in ("0", "-1", "1.5", "xyz"):
            self.assertIn("正整数", await self._quiet(f"add 1001 {minutes}"))
        self.assertIn("完全静默名单为空", await self._quiet("list"))

    async def test_quiet_save_failure_is_reported(self):
        with patch.object(self.plugin, "_write_state_sync", side_effect=OSError("disk full")):
            reply = await self._quiet("add 3003")
        self.assertIn("完全静默名单", reply)
        self.assertIn("保存失败", reply)
        self.assertIn("3003", self.plugin._quiet_users)

    async def test_quiet_expiry_saved_by_hook_and_list(self):
        now = time.time()
        with patch.object(tsg.time, "time", return_value=now) as clock:
            await self._quiet("add 1001 1")
            await self._quiet("add 2002 2")
            clock.return_value = now + 59
            result = await self.plugin.filter_message(make_message(text="普通消息"))
            self.assertEqual(result["action"], "abort")
            clock.return_value = now + 60
            self.assertIsNone(await self.plugin.filter_message(make_message(text="普通消息")))
            self.assertEqual(self._state()["quiet_users"], {"2002": now + 120})
            clock.return_value = now + 120
            self.assertIn("为空", await self._quiet("list"))
            self.assertEqual(self._state()["quiet_users"], {})

    async def test_quiet_restart_and_topic_priority(self):
        await self.plugin.filter_message(make_message(user_id="3003"))
        before = self._state()
        await self._quiet("add 1001")
        await self._quiet("add 2002 5")
        state = self._state()
        for key in ("silences", "handled_events", "audit", "trigger_times"):
            self.assertEqual(before[key], state[key])
        self.assertIsNone(state["quiet_users"]["1001"])
        restarted = tsg.TopicSilenceGuard()
        restarted._set_context(self.ctx)
        restarted.set_plugin_config(make_config().model_dump())
        await restarted.on_load()
        self.send.calls.clear()
        with patch.object(restarted, "_match_rules") as match:
            for uid in ("1001", "2002"):
                result = await restarted.filter_message(make_message(user_id=uid))
                self.assertEqual(result["action"], "abort")
                self.assertEqual(result["custom_result"]["reason"], "quiet_users_active")
            match.assert_not_called()
        self.assertEqual(self.send.calls, [])

    async def test_quiet_invalid_entries_are_skipped(self):
        users = {"1001": None, "bad": None, "2": True, "3": {}, "4": "oops", "5": 10**400}
        (self.data_dir / "state.json").write_text(json.dumps({"quiet_users": users}), encoding="utf-8")
        self.plugin._load_state()
        self.assertEqual(self.plugin._quiet_users, {"1001": None})

    async def test_quiet_exemptions_and_disabled_hook(self):
        await self._quiet("add 1001")
        self.send.calls.clear()
        self.ctx.config.values["plugin.permission"] = ["qq:1001"]
        await self.plugin._refresh_operators()
        self.assertIsNone(await self.plugin.filter_message(make_message()))
        self.assertIsNone(await self.plugin.filter_message(make_message(platform="bot_console")))
        self.ctx.config.values["plugin.permission"] = []
        await self.plugin._refresh_operators()
        self.plugin.set_plugin_config(make_config(enabled=False).model_dump())
        self.assertIsNone(await self.plugin.filter_message(make_message()))
        self.assertEqual(self.send.calls, [])

    async def test_quiet_users_state_is_read_only(self):
        qdir = self.root / "data" / "plugins" / "local.quiet-users"
        qdir.mkdir(parents=True)
        qfile = qdir / "quiet_users.json"
        qfile.write_text(json.dumps({"version": 1, "users": {"2002": None}}), encoding="utf-8")
        before = qfile.read_bytes()
        modified = qfile.stat().st_mtime_ns
        await self._quiet("add 2002 5")
        await self._quiet("clear")
        self.assertIn("为空", await self._quiet("list"))
        self.send.calls.clear()
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="q1", user_id="2002"))
        self.assertEqual(result["custom_result"]["reason"], "quiet_users_active")
        self.assertEqual(qfile.stat().st_mtime_ns, modified)
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls, [])
        self.assertEqual(qfile.read_bytes(), before)
        self.assertEqual(self.plugin._silences, {})

    async def test_send_failure_retries_and_still_aborts(self):
        self.send.results = [False, False, True]
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="fail1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(len(self.send.calls), 3)
        self.assertTrue(result["custom_result"]["reply_sent"])

    async def test_send_failure_uses_fallback(self):
        self.send.results = [False, False, False, True]
        self.plugin.set_plugin_config(make_config(retries=2, fallback="备用回复").model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="fail2"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls[-1][0], "备用回复")
        self.assertTrue(result["custom_result"]["reply_sent"])

    async def test_all_send_failed_still_aborts(self):
        self.send.results = [False, False, False]
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="fail3"))
        self.assertEqual(result["action"], "abort")
        self.assertFalse(result["custom_result"]["reply_sent"])
        self.assertEqual(len(self.send.calls), 3)

    async def test_disabled_plugin_does_nothing(self):
        self.plugin.set_plugin_config(make_config(enabled=False).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="off1"))
        self.assertIsNone(result)
        self.assertEqual(self.send.calls, [])
        self.assertEqual(self.plugin._silences, {})

    async def test_unmute_command_removes_all_entries_for_user(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="m1"))
        self.send.calls.clear()
        result = await self.plugin.handle_tsg_command(stream_id="s1", matched_groups={"tsg_command": "/tsg unmute 1001"})
        self.assertTrue(result[0])
        self.assertIn("已解除", self.send.calls[-1][0])
        self.assertEqual(self.plugin._silences, {})
        allowed = await self.plugin.filter_message(make_message(text="普通聊天", message_id="m2"))
        self.assertIsNone(allowed)

    async def test_invalid_config_rejected(self):
        base = {
            "plugin": {"enabled": True, "config_version": "0.1.0"},
            "settings": {"silence_scope": "session"},
            "rules": [],
        }
        invalid_cases = [
            {**base, "rules": [{"id": "x", "enabled": True, "keywords": [], "reply_text": "ok"}]},
            {**base, "rules": [{"id": "x", "enabled": True, "keywords": ["k"], "reply_text": ""}]},
            {**base, "rules": [{"id": "x", "enabled": True, "keywords": ["k"], "regexes": ["("], "reply_text": "ok"}]},
            {**base, "rules": [{"id": "x", "enabled": True, "keywords": ["k"], "reply_text": "ok", "silence_seconds": 0}]},
            {**base, "rules": [
                {"id": "dup", "enabled": True, "keywords": ["a"], "reply_text": "ok"},
                {"id": "dup", "enabled": True, "keywords": ["b"], "reply_text": "ok"},
            ]},
        ]
        for item in invalid_cases:
            with self.assertRaises(Exception):
                tsg.TopicSilenceConfig.model_validate(item)

    async def test_config_schema_has_array_object_rules(self):
        with patch.object(tsg, "_dashboard_supports_field_hints", return_value=True):
            schema = tsg.TopicSilenceGuard().get_webui_config_schema(plugin_id="local.topic-silence-guard")
        rules = schema["sections"]["general"]["fields"]["rules"]
        self.assertEqual(rules["type"], "array")
        self.assertEqual(rules["item_type"], "object")
        fields = rules["item_fields"]
        self.assertIn("reply_text", fields)
        self.assertIn("reply_image_files", fields)
        self.assertNotIn("reply_image_paths", fields)
        self.assertEqual(fields["reply_image_files"]["label"], "固定回复图片文件")
        self.assertIn("media", fields["reply_image_files"]["hint"])
        self.assertEqual(fields["reply_image_files"]["copy_text"], str(tsg.MEDIA_DIR.resolve()))
        self.assertEqual(fields["reply_image_files"]["copy_label"], "复制 media 路径")
        self.assertEqual(fields["reply_image_files"]["hint_display"], "popover")
        expected_short_labels = {
            "id": "规则 ID",
            "name": "规则名称",
            "enabled": "启用这条规则",
            "scope_chat_types": "生效会话类型",
            "keywords": "关键词",
            "regexes": "正则表达式",
            "case_sensitive": "区分大小写",
            "reply_text": "固定回复文本",
            "reply_image_files": "固定回复图片文件",
            "reply_image_base64": "图片 Base64",
            "trigger_probability_percent": "触发概率（%）",
            "continue_on_probability_miss": "概率未命中后继续匹配后续规则",
            "silence_seconds": "静默时长（秒）",
        }
        for field_name, label in expected_short_labels.items():
            self.assertEqual(fields[field_name]["label"], label)
            self.assertEqual(fields[field_name].get("hint_display"), "popover")
        switch = fields["continue_on_probability_miss"]
        self.assertIs(switch["default"], False)
        self.assertTrue(switch["hint"])
        for numeric_field in ("trigger_probability_percent", "silence_seconds"):
            self.assertNotIn("min", fields[numeric_field])
            self.assertNotIn("max", fields[numeric_field])
        self.assertEqual(schema["sections"]["plugin"]["fields"]["config_version"]["disabled"], True)

        self.assertEqual(fields["trigger_probability_percent"]["type"], "integer")
        self.assertEqual(fields["silence_seconds"]["type"], "integer")
        self.assertEqual(schema["sections"]["settings"]["fields"]["silence_scope"]["choices"], ["session", "global"])

        self.assertEqual(schema["sections"]["general"]["fields"]["rules"]["item_fields"]["scope_chat_types"]["choices"], ["群聊", "私聊"])


    async def test_legacy_dashboard_schema_keeps_descriptive_labels(self):
        with patch.object(tsg, "_dashboard_supports_field_hints", return_value=False):
            schema = tsg.TopicSilenceGuard().get_webui_config_schema(plugin_id="local.topic-silence-guard")
        fields = schema["sections"]["general"]["fields"]["rules"]["item_fields"]
        self.assertEqual(fields["id"]["label"], "规则 ID（唯一标识，不重复）")
        self.assertEqual(fields["scope_chat_types"]["label"], "生效会话类型（只在这些类型里匹配，不选=全部）")
        self.assertIn("media", fields["reply_image_files"]["label"])
        self.assertEqual(fields["reply_image_files"]["media_dir"], str(tsg.MEDIA_DIR.resolve()))
        self.assertNotIn("hint_display", fields["id"])

    async def test_new_rule_defaults_prefill_sample_and_avoid_used_id(self):
        self.plugin.set_plugin_config(make_config(rules=[{"id": "rule-1", "name": "新规则 1", "enabled": False}]).model_dump())
        with patch.object(tsg, "_dashboard_supports_field_hints", return_value=True):
            schema = self.plugin.get_webui_config_schema(plugin_id="local.topic-silence-guard")
        fields = schema["sections"]["general"]["fields"]["rules"]["item_fields"]
        self.assertEqual(fields["id"]["default"], "rule-2")
        self.assertEqual(fields["name"]["default"], "新规则 2")
        self.assertEqual(fields["keywords"]["default"], ["示例关键词"])
        self.assertEqual(fields["reply_text"]["default"], "这个话题先停一下。")
        self.assertEqual(fields["reply_image_files"]["default"], ["不太喵.jpg"])

    async def test_probability_zero_never_triggers_and_does_not_try_later_rule(self):
        rules = [
            {"id": "zero", "enabled": True, "keywords": ["测试话题"], "reply_text": "zero", "silence_seconds": 60, "trigger_probability_percent": 0},
            {"id": "hundred", "enabled": True, "keywords": ["测试话题"], "reply_text": "hundred", "silence_seconds": 60, "trigger_probability_percent": 100},
        ]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        with patch("plugin.random.random", return_value=0.0):
            result = await self.plugin.filter_message(make_message(text="测试话题", message_id="p0"))
        self.assertIsNone(result)
        self.assertEqual(self.send.calls, [])
        self.assertEqual(self.plugin._silences, {})

    def test_old_rule_defaults_to_stop_on_probability_miss(self):
        self.assertIs(make_config().rules[0].continue_on_probability_miss, False)

    async def test_match_rule_returns_first_match_or_none(self):
        rules = [
            {"id": "first", "enabled": True, "keywords": ["测试"], "reply_text": "一"},
            {"id": "second", "enabled": True, "keywords": ["话题"], "reply_text": "二"},
        ]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        self.assertEqual(self.plugin._match_rule("测试话题", "群聊").rule.id, "first")
        self.assertIsNone(self.plugin._match_rule("普通聊天", "群聊"))
        self.assertIsNone(self.plugin._match_rule("", "群聊"))

    async def test_quiet_user_skips_probability_roll(self):
        await self._quiet("add 2002 5")
        with patch("plugin.random.random") as roll:
            result = await self.plugin.filter_message(make_message(text="测试话题", user_id="2002"))
        self.assertEqual(result["custom_result"]["reason"], "quiet_users_active")
        roll.assert_not_called()

    async def _check_probability_chain(self, overrides, draws, winner=None):
        rules = [
            {
                "id": f"r{i}", "enabled": True, "keywords": ["测试话题"],
                "reply_text": f"回复{i}", "silence_seconds": 60 * i,
                **options,
            }
            for i, options in enumerate(overrides, 1)
        ]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        with patch("plugin.random.random", side_effect=draws) as roll:
            result = await self.plugin.filter_message(make_message())
        self.assertEqual(roll.call_count, len(draws))
        if winner is None:
            self.assertIsNone(result)
            self.assertEqual(self.send.calls, [])
            self.assertEqual(self.plugin._silences, {})
            self.assertEqual(self.plugin._handled_events, {})
            self.assertEqual(self.plugin._audit_events, [])
            self.assertEqual(self.plugin._trigger_times, [])
            return
        self.assertEqual(result["action"], "abort")
        self.assertEqual([call[0] for call in self.send.calls], [f"回复{winner}"])
        self.assertEqual(len(self.plugin._handled_events), 1)
        entry, = self.plugin._silences.values()
        self.assertEqual(entry["rule_id"], f"r{winner}")
        self.assertAlmostEqual(entry["until"] - time.time(), 60 * winner, delta=5)

    async def test_probability_continue_stops_at_first_trigger(self):
        await self._check_probability_chain([
            {"trigger_probability_percent": 0, "continue_on_probability_miss": True},
            {"trigger_probability_percent": 100, "continue_on_probability_miss": True},
            {},
        ], [0.0, 0.999], winner=2)

    async def test_probability_continue_skips_ineligible_rules(self):
        await self._check_probability_chain([
            {"trigger_probability_percent": 0, "continue_on_probability_miss": True},
            {"keywords": ["别的话题"]},
            {"enabled": False},
            {"scope_chat_types": ["私聊"]},
            {"keywords": [], "regexes": ["测试.*题"]},
        ], [0.1, 0.2], winner=5)

    async def test_probability_continue_no_later_match(self):
        await self._check_probability_chain([
            {"trigger_probability_percent": 0, "continue_on_probability_miss": True},
            {"keywords": ["别的话题"]},
        ], [0.1])

    async def test_probability_continue_stops_at_later_closed_switch(self):
        await self._check_probability_chain([
            {"trigger_probability_percent": 0, "continue_on_probability_miss": True},
            {"trigger_probability_percent": 50, "continue_on_probability_miss": False},
            {},
        ], [0.1, 0.5])

    async def test_probability_continue_all_miss_once(self):
        await self._check_probability_chain([
            {"trigger_probability_percent": 50, "continue_on_probability_miss": True, "regexes": ["测试"]},
            {"trigger_probability_percent": 75, "continue_on_probability_miss": True},
        ], [0.5, 0.75])

    async def test_probability_100_triggers(self):
        with patch("plugin.random.random", return_value=0.999):
            result = await self.plugin.filter_message(make_message(text="测试话题", message_id="p100"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(len(self.send.calls), 1)

    async def test_probability_middle_triggers_or_continues_main_chain(self):
        rules = [{"id": "half", "enabled": True, "keywords": ["测试话题"], "reply_text": "half", "silence_seconds": 60, "trigger_probability_percent": 50}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        with patch("plugin.random.random", return_value=0.5):
            missed = await self.plugin.filter_message(make_message(text="测试话题", message_id="p50-miss"))
        self.assertIsNone(missed)
        self.assertEqual(self.send.calls, [])
        self.assertEqual(self.plugin._silences, {})
        with patch("plugin.random.random", return_value=0.499):
            hit = await self.plugin.filter_message(make_message(text="测试话题", message_id="p50-hit"))
        self.assertEqual(hit["action"], "abort")
        self.assertEqual(len(self.send.calls), 1)

    async def test_text_and_multiple_images_use_one_hybrid(self):
        png = self._write_image("one.png", PNG_BYTES)
        gif = self._write_image("two.gif", GIF_BYTES)
        rules = [{"id": "img", "enabled": True, "keywords": ["测试话题"], "reply_text": "看图", "reply_image_files": [png, gif], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="img1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls, [])
        self.assertEqual(len(self.send.hybrid_calls), 1)
        segments, stream = self.send.hybrid_calls[0]
        self.assertEqual(stream, "s1")
        self.assertEqual([s["type"] for s in segments], ["text", "image", "image"])
        self.assertEqual(segments[0]["content"], "看图")
        self.assertEqual(base64.b64decode(segments[1]["content"]), PNG_BYTES)
        self.assertEqual(base64.b64decode(segments[2]["content"]), GIF_BYTES)

    async def test_image_only_without_text(self):
        png = self._write_image("only.png", PNG_BYTES)
        rules = [{"id": "only", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": [png], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="img-only"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.calls, [])
        segments = self.send.hybrid_calls[0][0]
        self.assertEqual([s["type"] for s in segments], ["image"])

    async def test_data_url_and_bare_base64_images(self):
        png = self._write_image("path.png", PNG_BYTES)
        gif_url = "data:image/gif;base64," + base64.b64encode(GIF_BYTES).decode("ascii")
        jpeg_bare = base64.b64encode(JPEG_BYTES).decode("ascii")
        rules = [{"id": "b64", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": [png], "reply_image_base64": [gif_url, jpeg_bare], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="b64-1"))
        self.assertEqual(result["action"], "abort")
        segments = self.send.hybrid_calls[0][0]
        self.assertEqual([s["type"] for s in segments], ["image", "image", "image"])
        self.assertEqual(base64.b64decode(segments[1]["content"]), GIF_BYTES)
        self.assertEqual(base64.b64decode(segments[2]["content"]), JPEG_BYTES)

    async def test_relative_image_and_subdirectory_success(self):
        nested = self._write_image("memes/sub/happy.gif", GIF_BYTES)
        rules = [{"id": "subdir", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": [nested], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="subdir-1"))
        self.assertEqual(result["action"], "abort")
        segments = self.send.hybrid_calls[0][0]
        self.assertEqual(len(segments), 1)
        self.assertEqual(base64.b64decode(segments[0]["content"]), GIF_BYTES)

    async def test_absolute_image_file_rejected(self):
        png = self._write_image("absolute-check.png", PNG_BYTES)
        for value in [str(self.media_dir / png), "C:\\\\Windows\\\\win.ini", "C:relative.png"]:
            rule = {"id": "abs", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": [value]}
            with self.assertRaises(Exception):
                tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())

    async def test_traversal_image_file_rejected(self):
        outside = self.root / "outside.png"
        outside.write_bytes(PNG_BYTES)
        for value in ["../outside.png", "sub/../../outside.png", "..\\\\outside.png"]:
            rule = {"id": "trav", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": [value]}
            with self.assertRaises(Exception):
                tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())

    async def test_invalid_image_paths_rejected(self):
        png = self._write_image("good.png", PNG_BYTES)
        bad_content = self._write_image("bad.png", JPEG_BYTES)
        self._write_image("good.webp", PNG_BYTES)
        self._write_image("big.png", PNG_BYTES + b"\\x00" * tsg.MAX_IMAGE_BYTES)
        variants = [
            "missing.png",
            "good.webp",
            bad_content,
            "big.png",
        ]
        for path in variants:
            rule = {"id": "bad", "enabled": True, "keywords": ["测试话题"], "reply_text": "ok", "reply_image_files": [path]}
            with self.assertRaises(Exception):
                tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())
        self.assertTrue((self.media_dir / png).exists())

    async def test_gif_png_jpeg_headers_validation(self):
        files = [
            self._write_image("h.png", PNG_BYTES),
            self._write_image("h.jpg", JPEG_BYTES),
            self._write_image("h.jpeg", JPEG_BYTES),
            self._write_image("h.gif", GIF_BYTES),
        ]
        rule = {"id": "headers", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": files}
        cfg = tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())
        self.assertEqual(cfg.rules[0].reply_image_files, files)

    async def test_legacy_reply_image_paths_rejected(self):
        png = self._write_image("legacy.png", PNG_BYTES)
        rule = {"id": "legacy", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_paths": [png]}
        with self.assertRaises(Exception):
            tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())

    async def test_symlink_escape_rejected(self):
        outside_dir = self.root / "outside-dir"
        outside_dir.mkdir()
        (outside_dir / "outside.png").write_bytes(PNG_BYTES)
        link_dir = self.media_dir / "escape-dir"
        created = False
        try:
            link_dir.symlink_to(outside_dir, target_is_directory=True)
            created = True
        except (OSError, NotImplementedError):
            try:
                result = subprocess.run(
                    ["cmd", "/c", "mklink", "/J", str(link_dir), str(outside_dir)],
                    capture_output=True, text=True,
                )
                created = result.returncode == 0
            except Exception:
                created = False
        if not created:
            self.skipTest("无法创建符号链接或目录联接")
        rule = {"id": "symlink", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": ["escape-dir/outside.png"]}
        with self.assertRaises(Exception):
            tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())
        try:
            if link_dir.is_junction():
                os.rmdir(link_dir)
            else:
                link_dir.unlink()
        except OSError:
            pass

    async def test_invalid_image_base64_rejected(self):
        variants = [
            "not base64!!!",
            "data:image/webp;base64,AAAA",
            base64.b64encode(b"not an image").decode("ascii"),
        ]
        for value in variants:
            rule = {"id": "badb64", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_base64": [value]}
            with self.assertRaises(Exception):
                tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())

    async def test_hybrid_send_failure_retries_same_bundle(self):
        png = self._write_image("retry.png", PNG_BYTES)
        self.send.hybrid_results = [False, True]
        rules = [{"id": "img-retry", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": [png], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="img-retry-1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(len(self.send.hybrid_calls), 2)
        self.assertTrue(result["custom_result"]["reply_sent"])

    async def test_hybrid_failure_uses_fallback_text(self):
        png = self._write_image("fallback.png", PNG_BYTES)
        self.send.hybrid_results = [False, False, False]
        rules = [{"id": "img-fallback", "enabled": True, "keywords": ["测试话题"], "reply_text": "主文本", "reply_image_files": [png], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules, fallback="备用文本").model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="img-fb-1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(len(self.send.hybrid_calls), 3)
        self.assertEqual(self.send.calls, [("备用文本", "s1")])
        self.assertTrue(result["custom_result"]["reply_sent"])

    async def test_missing_image_at_send_falls_back_to_text(self):
        png = self._write_image("gone.png", PNG_BYTES)
        rules = [{"id": "img-gone", "enabled": True, "keywords": ["测试话题"], "reply_text": "文本兜底", "reply_image_files": [png], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        (self.media_dir / png).unlink()
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="img-gone-1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.hybrid_calls, [])
        self.assertEqual(self.send.calls, [("文本兜底", "s1")])

    async def test_missing_image_without_text_aborts_without_send(self):
        png = self._write_image("gone-only.png", PNG_BYTES)
        rules = [{"id": "img-gone-only", "enabled": True, "keywords": ["测试话题"], "reply_text": "", "reply_image_files": [png], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules).model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        (self.media_dir / png).unlink()
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="img-gone-only-1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(self.send.hybrid_calls, [])
        self.assertEqual(self.send.calls, [])
        self.assertFalse(result["custom_result"]["reply_sent"])

    async def test_probability_out_of_range_rejected(self):
        for value in (-1, 101):
            rule = {"id": "badprob", "enabled": True, "keywords": ["测试话题"], "reply_text": "ok", "trigger_probability_percent": value}
            with self.assertRaises(Exception):
                tsg.TopicSilenceConfig.model_validate(make_config(rules=[rule]).model_dump())

    async def test_send_timeout_does_not_retry_or_send_fallback(self):
        png = self._write_image("timeout.png", PNG_BYTES)
        self.send.hybrid_results = [asyncio.TimeoutError()]
        rules = [{"id": "img-timeout", "enabled": True, "keywords": ["测试话题"], "reply_text": "主文本", "reply_image_files": [png], "silence_seconds": 60}]
        self.plugin.set_plugin_config(make_config(rules=rules, fallback="不再发送").model_dump())
        await self.plugin.on_config_update("self", {}, "0.1.0")
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="img-timeout-1"))
        self.assertEqual(result["action"], "abort")
        self.assertEqual(len(self.send.hybrid_calls), 1)
        self.assertEqual(self.send.calls, [])
        self.assertFalse(result["custom_result"]["reply_sent"])

    def test_hook_and_command_component_names_do_not_collide(self):
        components = tsg.TopicSilenceGuard().get_components()
        hooks = [c for c in components if str(c.get("type", "")).upper() == "HOOK_HANDLER"]
        names = [str(c.get("name", "")) for c in components]
        self.assertEqual(len(hooks), 1)
        self.assertEqual(hooks[0]["name"], "topic_silence_guard_hook")
        self.assertEqual(hooks[0]["metadata"].get("hook"), "chat.receive.before_process")
        self.assertEqual(hooks[0]["metadata"].get("handler_name"), "filter_message")
        self.assertEqual(len(names), len(set(names)), "同一插件的组件名必须互不覆盖")

    async def test_webui_silence_list_returns_active_rows(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="wl-1", user_id="1001"))
        await self.plugin.filter_message(make_message(text="测试话题", message_id="wl-2", user_id="1002"))
        by_user = {entry["user_id"]: key for key, entry in self.plugin._silences.items()}
        self.plugin._silences[by_user["1001"]]["until"] = time.time() - 1
        self.plugin._silences[by_user["1002"]]["until"] = time.time() + 42
        result = await self.plugin.webui_silence_list()
        self.assertEqual(result["count"], 1)
        row = result["silences"][0]
        self.assertEqual(row["user_id"], "1002")
        self.assertEqual(row["rule_id"], "r1")
        self.assertEqual(row["rule_name"], "测试规则")
        self.assertEqual(row["scope"], "session")
        self.assertEqual(row["scope_label"], "仅当前会话")
        self.assertEqual(row["chat_label"], "群 g1")
        self.assertGreater(row["remaining_seconds"], 0)
        self.assertLessEqual(row["remaining_seconds"], 42)
        self.assertIn("秒", row["remaining_text"])
        self.assertIn("还剩", row["expiry_text"])
        self.assertEqual(result["soon_count"], 1)
        self.assertIn("（r1）", row["rule_text"])
        self.assertNotIn(by_user["1001"], self.plugin._silences)

    async def test_webui_silence_unmute_removes_entry_and_writes_audit(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="wu-1"))
        row = (await self.plugin.webui_silence_list())["silences"][0]
        result = await self.plugin.webui_silence_unmute(row["key"])
        self.assertTrue(result["removed"])
        self.assertEqual(result["user_id"], "1001")
        self.assertEqual(self.plugin._silences, {})
        audit = await self.plugin.webui_silence_audit()
        self.assertEqual(audit["count"], 2)
        self.assertEqual(audit["entries"][0]["type"], "unmute")
        self.assertEqual(audit["entries"][0]["via"], "webui")
        self.assertEqual(audit["entries"][0]["event_text"], "解除")
        self.assertEqual(audit["entries"][0]["detail_text"], "WebUI解除")
        self.assertEqual(audit["entries"][0]["result_text"], "已解除")
        self.assertEqual(audit["entries"][0]["rule_id"], "r1")
        again = await self.plugin.webui_silence_unmute(row["key"])
        self.assertFalse(again["removed"])
        payload = json.loads(self.plugin._state_path.read_text(encoding="utf-8"))
        self.assertEqual(payload["silences"], [])
        self.assertEqual(payload["audit"][-1]["type"], "unmute")

    async def test_trigger_audit_records_source_scope_and_result(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="wa-1"))
        audit = await self.plugin.webui_silence_audit()
        self.assertEqual(audit["count"], 1)
        self.assertEqual(audit["triggers_24h"], 1)
        entry = audit["entries"][0]
        self.assertEqual(entry["type"], "trigger")
        self.assertEqual(entry["event_text"], "触发")
        self.assertEqual(entry["result_text"], "回复已发送")
        self.assertIn("范围 仅当前会话", entry["detail_text"])
        self.assertIn("10 分 0 秒", entry["detail_text"])
        self.assertRegex(entry["time_text"], r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")
        self.assertEqual(entry["event_key"], "qq:wa-1")
        self.assertEqual(entry["rule_id"], "r1")
        self.assertEqual(entry["rule_name"], "测试规则")
        self.assertEqual(entry["scope"], "session")
        self.assertEqual(entry["platform"], "qq")
        self.assertEqual(entry["user_id"], "1001")
        self.assertEqual(entry["silence_seconds"], 600)
        self.assertTrue(entry["sent"])
        self.assertGreater(entry["until"], time.time() + 500)
        second = tsg.TopicSilenceGuard()
        second._set_context(FakeContext(self.data_dir, FakeSend(), FakeConfig()))
        second.set_plugin_config(make_config().model_dump())
        await second.on_load()
        reloaded = await second.webui_silence_audit()
        self.assertEqual(reloaded["entries"][0]["rule_id"], "r1")

    async def test_trigger_time_survives_restart_from_real_trigger(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="tt-restart-1"))
        self.assertEqual(len(self.plugin._trigger_times), 1)
        second = tsg.TopicSilenceGuard()
        second._set_context(FakeContext(self.data_dir, FakeSend(), FakeConfig()))
        second.set_plugin_config(make_config().model_dump())
        await second.on_load()
        audit = await second.webui_silence_audit()
        self.assertEqual(audit["triggers_24h"], 1)

    async def test_trigger_audit_records_failed_send(self):
        self.send.results = [False, False, False]
        await self.plugin.filter_message(make_message(text="测试话题", message_id="waf-1"))
        entry = (await self.plugin.webui_silence_audit())["entries"][0]
        self.assertEqual(entry["type"], "trigger")
        self.assertEqual(entry["result_text"], "回复发送失败")
        self.assertFalse(entry["sent"])

    async def test_webui_silence_audit_24h_count_is_independent_of_retention(self):
        now = time.time()
        self.plugin._audit_events = [
            {"type": "trigger", "time": now - 10, "user_id": str(1000 + i), "rule_id": "r1"}
            for i in range(55)
        ] + [{"type": "trigger", "time": now - 90000, "user_id": "9999", "rule_id": "old"}]
        self.plugin._trigger_times = [now - 10] * 205 + [now - 90000]
        audit = await self.plugin.webui_silence_audit()
        self.assertEqual(audit["count"], 50)
        self.assertEqual(audit["triggers_24h"], 205)

    async def test_tsg_unmute_command_writes_unmute_audit(self):
        await self.plugin.filter_message(make_message(text="测试话题", message_id="tsg-audit-1"))
        await self.plugin.handle_tsg_command(matched_groups={"tsg_command": "/tsg unmute 1001"})
        self.assertEqual(self.plugin._silences, {})
        audit = await self.plugin.webui_silence_audit()
        self.assertEqual(audit["entries"][0]["type"], "unmute")
        self.assertEqual(audit["entries"][0]["via"], "command")
        self.assertEqual(audit["entries"][0]["event_text"], "解除")
        self.assertEqual(audit["entries"][0]["detail_text"], "聊天指令解除")

    async def test_trigger_times_survive_restart_and_are_pruned(self):
        now = time.time()
        self.plugin._trigger_times = [now - 20, now - 90000]
        payload = self.plugin._serialize_state(now)
        self.assertEqual(payload["trigger_times"], [now - 20])
        self.plugin._state_path.write_text(json.dumps(payload), encoding="utf-8")
        second = tsg.TopicSilenceGuard()
        second._set_context(FakeContext(self.data_dir, FakeSend(), FakeConfig()))
        second.set_plugin_config(make_config().model_dump())
        await second.on_load()
        self.assertEqual(second._trigger_times, [now - 20])

    async def test_config_schema_has_silence_list_section(self):
        empty_schema = tsg.TopicSilenceGuard().get_webui_config_schema(plugin_id="local.topic-silence-guard")
        section = empty_schema["sections"]["silence_list"]
        self.assertEqual(section["title"], "静默名单")
        self.assertEqual(section["order"], 3)
        field = section["fields"]["silence_list_snapshot"]
        self.assertTrue(field["disabled"])
        self.assertEqual(field["ui_type"], "textarea")
        self.assertIn("当前没有被静默的用户", field["default"])

        now = time.time()
        self.plugin._silences["demo"] = {
            "user_id": "2245855218",
            "platform": "qq",
            "scope": "session",
            "session_id": "qq:123",
            "group_id": "953126414",
            "rule_id": "rule-1",
            "until": now + 90,
        }
        schema = self.plugin.get_webui_config_schema(plugin_id="local.topic-silence-guard")
        text = schema["sections"]["silence_list"]["fields"]["silence_list_snapshot"]["default"]
        self.assertIn("当前静默 1 条", text)
        self.assertIn("一次解除该用户的全部静默", field["hint"])
        self.assertNotIn("插件页面", text)
        self.assertIn("2245855218", text)
        self.assertIn("仅当前会话", text)
        self.assertIn("群 953126414", text)
        self.assertIn("rule-1", text)
        self.assertIn("还剩", text)

    def test_webui_declaration_is_native_declarative(self):
        declaration = json.loads((PLUGIN_ROOT / "webui.json").read_text(encoding="utf-8"))
        page = declaration["pages"][0]
        self.assertEqual(declaration["schema_version"], 2)
        self.assertEqual(declaration["required_capabilities"], ["declarative_basic"])
        self.assertEqual(page["mode"], "declarative")
        self.assertEqual(page["queries"]["list"]["api"], "webui_silence_list")
        self.assertEqual(page["queries"]["audit"]["api"], "webui_silence_audit")
        self.assertEqual(page["actions"]["unmute"]["api"], "webui_silence_unmute")
        self.assertEqual(page["content"][2]["children"][0]["children"][1]["columns"][0]["label"], "用户")
        self.assertEqual(page["content"][2]["children"][0]["children"][1]["columns"][0]["field"], "user_id")
        self.assertNotIn("avatar_url", [column["field"] for column in page["content"][2]["children"][0]["children"][1]["columns"]])
        self.assertEqual(page["actions"]["unmute"]["arguments"]["key"]["scope"], "selection")
        self.assertEqual(page["actions"]["unmute"]["arguments"]["key"]["field"], "key")
        self.assertIsNotNone(page["actions"]["unmute"].get("confirmation"))
        types = []
        stack = list(page["content"])
        while stack:
            node = stack.pop()
            types.append(node["type"])
            stack.extend(node.get("children", []))
        for needed in ("stat", "tabs", "table", "dialog", "button"):
            self.assertIn(needed, types)
        self.assertNotIn("image", types)
        components = tsg.TopicSilenceGuard().get_components()
        apis = {str(item.get("name")) for item in components if str(item.get("type", "")).upper() == "API"}
        self.assertEqual(
            apis,
            {
                "webui_silence_list",
                "webui_silence_audit",
                "webui_silence_unmute",
                "webui_dry_run",
                "webui_dry_run_result",
            },
        )
        manifest = json.loads((PLUGIN_ROOT / "_manifest.json").read_text(encoding="utf-8"))
        self.assertNotIn("chat.get_avatar", manifest["capabilities"])


if __name__ == "__main__":
    unittest.main()
