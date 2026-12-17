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

    async def test_quiet_users_state_is_read_only(self):
        qdir = self.root / "data" / "plugins" / "local.quiet-users"
        qdir.mkdir(parents=True)
        qfile = qdir / "quiet_users.json"
        qfile.write_text(json.dumps({"version": 1, "users": {"2002": None}}), encoding="utf-8")
        before = qfile.read_bytes()
        result = await self.plugin.filter_message(make_message(text="测试话题", message_id="q1", user_id="2002"))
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
            "silence_seconds": "静默时长（秒）",
        }
        for field_name, label in expected_short_labels.items():
            self.assertEqual(fields[field_name]["label"], label)
            self.assertEqual(fields[field_name].get("hint_display"), "popover")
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

if __name__ == "__main__":
    unittest.main()
