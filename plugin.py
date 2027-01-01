"""话题触发静默插件（Topic Silence Guard）。

命中配置的话题规则时，插件在 chat.receive.before_process Hook 中返回 abort，
阻止当前入站消息进入主链；发送一条固定回复；把触发者按会话/全局静默一段时间。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import math
import os
import random
import re
import time
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Awaitable, Callable, Dict, Iterator, List, Literal, Optional, Pattern, Tuple

from packaging.version import InvalidVersion, Version

from pydantic import field_validator, model_validator

from maibot_sdk import API, Command, Field, HookHandler, MaiBotPlugin, PluginConfigBase
from maibot_sdk.types import ErrorPolicy, HookMode, HookOrder


STATE_VERSION = 2
STATE_FILE_NAME = "state.json"
MAX_AUDIT_EVENTS = 200


ALLOWED_IMAGE_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif"}
MAX_IMAGE_BYTES = 10 * 1024 * 1024
MAX_IMAGES_PER_RULE = 8
DASHBOARD_FIELD_HINT_MIN_VERSION = "1.10.12.dev20261217659"


def _sniff_image_format(data: bytes) -> Optional[str]:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if data.startswith(b"\xff\xd8\xff"):
        return "jpeg"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    return None


def _format_duration_seconds(total_seconds: int) -> str:
    total = max(0, int(total_seconds))
    days, rest = divmod(total, 86400)
    hours, rest = divmod(rest, 3600)
    minutes, seconds = divmod(rest, 60)
    if days:
        return f"{days} 天 {hours} 小时"
    if hours:
        return f"{hours} 小时 {minutes} 分"
    if minutes:
        return f"{minutes} 分 {seconds} 秒"
    return f"{seconds} 秒"


def _decode_image_base64(value: str) -> bytes:
    text = value.strip()
    if text.lower().startswith("base64://"):
        text = text[len("base64://"):]
    elif text.lower().startswith("data:"):
        header, sep, payload = text.partition(",")
        if not sep:
            raise ValueError("data URL 缺少逗号分隔的 base64 payload")
        if not re.match(r"^data:image/(png|jpeg|jpg|gif);base64$", header.strip(), re.IGNORECASE):
            raise ValueError("data URL 只支持 data:image/png|jpeg|jpg|gif;base64")
        text = payload
    compact = re.sub(r"\s+", "", text)
    if not compact:
        raise ValueError("图片 base64 为空")
    try:
        return base64.b64decode(compact, validate=True)
    except Exception as exc:
        raise ValueError(f"图片 base64 不合法: {exc}") from exc


MEDIA_DIR = Path(__file__).resolve().parent / "media"

_LEGACY_RULE_LABELS = {
    "id": "规则 ID（唯一标识，不重复）",
    "name": "规则名称（只给自己看）",
    "scope_chat_types": "生效会话类型（只在这些类型里匹配，不选=全部）",
    "keywords": "关键词（消息包含任一即命中）",
    "regexes": "正则表达式（高级，不会可留空）",
    "case_sensitive": "区分大小写（一般关闭）",
    "reply_text": "固定回复文本（只发图片可留空）",
    "reply_image_base64": "图片 Base64（高级，通常用 media 文件即可）",
    "trigger_probability_percent": "触发概率 %（0–100，每次命中后随机）",
    "continue_on_probability_miss": "概率未命中后继续匹配后续规则",
    "silence_seconds": "静默时长 秒（1 秒–30 天，如 600=10 分钟）",
}


def _dashboard_supports_field_hints() -> bool:
    from importlib.metadata import PackageNotFoundError, version as package_version

    try:
        return Version(package_version("maibot-dashboard")) >= Version(DASHBOARD_FIELD_HINT_MIN_VERSION)
    except (InvalidVersion, PackageNotFoundError):
        return False



def _is_link_path(path: Path) -> bool:
    try:
        if path.is_symlink():
            return True
    except OSError:
        return True
    try:
        if path.is_junction():
            return True
    except (AttributeError, OSError):
        pass
    return False


def _resolve_media_image_file(value: str) -> Path:
    """把 reply_image_files 的相对文件名解析为 media 目录内的真实文件。"""
    text = str(value).strip()
    if not text:
        raise ValueError("图片文件名不能为空")
    if "\x00" in text:
        raise ValueError("图片文件名包含非法 NUL 字符")
    candidate = Path(text)
    if (
        candidate.is_absolute()
        or candidate.drive
        or PurePosixPath(text).is_absolute()
        or PureWindowsPath(text).drive
    ):
        raise ValueError("图片文件名必须是 media 目录下的相对路径，不能是绝对路径/盘符")
    parts = candidate.parts
    if not parts or any(part in {"", ".", ".."} for part in parts):
        raise ValueError("图片相对路径不允许 .、.. 或路径穿越")
    root = MEDIA_DIR.resolve()
    if not root.is_dir():
        raise ValueError(f"插件 media 目录不存在: {root}")
    current = root
    for part in parts:
        current = current / part
        if _is_link_path(current):
            raise ValueError(f"图片路径不允许经过符号链接/联接: {text}")
    try:
        resolved = current.resolve(strict=True)
    except FileNotFoundError as exc:
        raise ValueError(f"图片文件不存在: {text}") from exc
    try:
        resolved.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"图片路径超出 media 目录: {text}") from exc
    if not resolved.is_file():
        raise ValueError(f"图片不是 media 目录内的真实文件: {text}")
    suffix = candidate.suffix.lower()
    if suffix not in ALLOWED_IMAGE_SUFFIXES:
        raise ValueError(f"图片格式只支持 PNG/JPG/JPEG/GIF: {text}")
    size = resolved.stat().st_size
    if size <= 0 or size > MAX_IMAGE_BYTES:
        raise ValueError(f"图片大小必须为 1..{MAX_IMAGE_BYTES} 字节: {text}")
    try:
        with resolved.open("rb") as handle:
            head = handle.read(16)
    except OSError as exc:
        raise ValueError(f"无法读取图片: {text}: {exc}") from exc
    detected = _sniff_image_format(head)
    expected = "jpeg" if suffix in {".jpg", ".jpeg"} else suffix[1:]
    if detected != expected:
        raise ValueError(f"图片内容与扩展名不一致: {text}")
    return resolved


def _validate_image_path(value: str) -> str:
    """兼容内部命名：校验并返回规范化的相对文件名（posix 风格）。"""
    resolved = _resolve_media_image_file(value)
    return resolved.relative_to(MEDIA_DIR.resolve()).as_posix()


def _read_validated_image_file(path_text: str) -> bytes:
    path = _resolve_media_image_file(path_text)
    data = path.read_bytes()
    if len(data) > MAX_IMAGE_BYTES:
        raise ValueError(f"图片过大: {path_text}")
    if _sniff_image_format(data[:16]) is None:
        raise ValueError(f"图片格式不合法: {path_text}")
    return data


QUIET_USERS_PLUGIN_DIR = "local.quiet-users"
QUIET_USERS_STATE_NAME = "quiet_users.json"
LOCAL_CONSOLE_PLATFORM = "bot_console"
OPERATOR_REFRESH_INTERVAL_SECONDS = 60.0
MAX_RULES = 50
MAX_SILENCE_SECONDS = 30 * 24 * 3600


class PluginSection(PluginConfigBase):
    """总开关：关闭后所有话题规则都不再生效"""

    __ui_label__ = "插件开关"
    __ui_icon__ = "toggle-right"
    __ui_order__ = 0

    enabled: bool = Field(
        default=False,
        description="是否启用话题触发静默。默认关闭，安装后请确认规则再开启。",
        json_schema_extra={'label': '启用话题触发静默', 'hint': '总开关。关闭后所有规则暂停；开启后还需要启用具体规则。'},
    )
    config_version: str = Field(
        default="0.1.0",
        description="插件配置版本，由插件使用。",
        json_schema_extra={'label': '配置版本', 'hint': '插件内部使用的配置结构版本，仅供查看，不能修改。', 'disabled': True, 'order': 99},
    )


class SettingsSection(PluginConfigBase):
    """控制静默范围、发送失败处理和重复消息防重，通常保持默认即可~"""

    __ui_label__ = "行为设置"
    __ui_icon__ = "sliders-horizontal"
    __ui_order__ = 1

    silence_scope: Literal["session", "global"] = Field(
        default="session",
        description="默认 session：只静默当前会话中的该用户；global：该平台的该用户全局静默。",
        json_schema_extra={'label': '静默范围', 'hint': '仅当前会话：只忽略这个群/私聊里的该用户；该用户的所有会话：同一账号在其他聊天里也忽略~', 'i18n': {'zh-CN': {'choice:session': '仅当前会话', 'choice:global': '该用户的所有会话'}}},
    )
    send_retries: int = Field(
        default=2,
        ge=0,
        le=5,
        description="固定回复发送失败后的额外重试次数（0 表示只尝试一次）。",
        json_schema_extra={'label': '发送失败重试次数', 'hint': '发送失败后最多再试几次；0 表示不重试。范围 0–5。'},
    )
    send_retry_delay_seconds: float = Field(
        default=0.4,
        ge=0.0,
        le=10.0,
        description="每次发送重试之间的等待秒数。",
        json_schema_extra={'label': '重试间隔（秒）', 'hint': '两次重试之间等待的时间，例如 0.4 秒。'},
    )
    send_timeout_seconds: float = Field(
        default=5.0,
        ge=0.5,
        le=10.0,
        description="单次 send.text 调用的超时时间（秒）。",
        json_schema_extra={'label': '单次发送超时（秒）', 'hint': '一次发送最多等待时间；超时会放弃发送，避免重复发送。（麦麦也是很懒的）'},
    )
    fallback_reply_text: str = Field(
        default="",
        description="主固定回复全部发送失败时，可选发送一次的备用文本；留空则只记录失败。",
        json_schema_extra={'label': '发送失败备用文本', 'hint': '固定回复和图片全部发送失败时，才改发这段话；留空则只记录失败~'},
    )
    dedupe_ttl_seconds: int = Field(
        default=86400,
        ge=60,
        le=604800,
        description="已处理入站事件去重记录的保留时间（秒），防止重复投递导致重复回复。",
        json_schema_extra={'label': '重复消息防重（秒）', 'hint': '同一条消息被重复投递时，在此时长内不会再次触发；默认 86400 秒（1 天）。'},
    )

    @model_validator(mode="after")
    def _validate_scope(self) -> "SettingsSection":
        if self.silence_scope not in {"session", "global"}:
            raise ValueError("silence_scope 只能是 session 或 global")
        return self


class TopicRule(PluginConfigBase):
    """一条话题规则：命中后发送固定回复并静默触发者。"""

    __ui_label__ = "话题规则"
    __ui_icon__ = "list"

    id: str = Field(
        default="",
        description="规则唯一 ID（必填，rules 中不可重复）。",
        json_schema_extra={'label': '规则 ID', 'hint': '程序用来区分规则的唯一标识；每条规则需填不同的值，可填字母、数字和短横线，例如 stop-topic。不清楚就沿用默认值，不要乱改', 'placeholder': '例如：stop-topic'},
    )
    name: str = Field(
        default="",
        description="规则显示名（可选）。",
        json_schema_extra={'label': '规则名称', 'hint': '本规则的名称，用于识别，不参与匹配'},
    )
    enabled: bool = Field(
        default=False,
        description="是否启用这条规则。",
        json_schema_extra={'label': '启用这条规则', 'hint': '关闭后该规则将不参与匹配'},
    )
    scope_chat_types: List[Literal["群聊", "私聊"]] = Field(
        default_factory=list,
        description="规则在哪些会话类型里参与匹配：群聊、私聊；留空表示全部。只影响匹配，不是静默范围。",
        json_schema_extra={'label': '生效会话类型', 'hint': '当前规则的匹配范围；可多选群聊或私聊，不选则两种都匹配'},
    )
    keywords: List[str] = Field(
        default_factory=list,
        description="关键词列表；命中任意一条即触发。",
        json_schema_extra={'label': '关键词', 'hint': '消息包含任意一个词即视为命中，可添加多个，不填则只按正则匹配', 'placeholder': '输入关键词后回车，例如：原*'},
    )
    regexes: List[str] = Field(
        default_factory=list,
        description="正则表达式列表；命中任意一条即触发。",
        json_schema_extra={'label': '正则表达式', 'hint': '不懂正则就留空；任意一条匹配即视为命中', 'placeholder': '例如：原*|崩坏*'},
    )
    case_sensitive: bool = Field(
        default=False,
        description="关键词/正则是否区分大小写。",
        json_schema_extra={'label': '区分大小写', 'hint': '只影响关键词和正则；如果是普通中文话题无需开启'},
    )
    reply_text: str = Field(
        default="",
        description="命中后发送的固定文本；仅图片时可为空。",
        json_schema_extra={'label': '固定回复文本', 'hint': '命中后发送的内容；只发图片时可以留空', 'placeholder': '例如：哒呗'},
    )
    reply_image_files: List[str] = Field(
        default_factory=list,
        description="插件 media 目录内的相对文件名或子目录相对路径（PNG/JPG/JPEG/GIF；最多 8 张，每张 ≤10MB）；禁止绝对路径、盘符、.. 或符号链接；按列表顺序发送。",
        json_schema_extra={'label': '固定回复图片文件', 'hint': '将图片/GIF 放进本插件目录的 media 文件夹，这里填文件名，例如 stop.gif 或 memes/a.png；支持 PNG/JPG/JPEG/GIF', 'placeholder': '例如：stop.gif 或 memes/happy.png'},
    )
    reply_image_base64: List[str] = Field(
        default_factory=list,
        description="可选：data:image/...;base64,... 或裸 base64 / base64://；图片格式 PNG/JPG/JPEG/GIF；按列表顺序发送。",
        json_schema_extra={'label': '图片 Base64', 'hint': '不想把图片放进 media 文件夹时才用：可填 data:image/...;base64,... 或纯 base64；但一般建议把图片放进 media 文件夹'},
    )
    trigger_probability_percent: int = Field(
        default=100,
        ge=0,
        le=100,
        description="话题命中后的触发概率（0–100%，默认 100%）。概率未命中时默认停止匹配，开启本条规则的「概率未命中后继续匹配后续规则」后才会继续。",
        json_schema_extra={'label': '触发概率（%）', 'hint': '话题命中后按这个概率决定是否触发。概率未命中时默认不再尝试后续规则，开启本条规则的继续匹配开关后才会往下试'},
    )
    continue_on_probability_miss: bool = Field(
        default=False,
        description="本条规则概率未命中时默认停止匹配。开启后只向下匹配，不回头，每条规则独立判定一次，触发即停。没有规则触发时麦麦照常回复。",
        json_schema_extra={
            'label': '概率未命中后继续匹配后续规则',
            'hint': '默认关闭，本条规则概率未命中就停。开启后只往下试，不回头，每条符合条件的规则按自己的概率判定一次。概率命中就停；概率没中，且遇到未开启此项的规则时也停',
        },
    )
    silence_seconds: int = Field(
        default=600,
        ge=1,
        le=MAX_SILENCE_SECONDS,
        description="触发者静默时长（秒），范围 1 秒到 30 天。",
        json_schema_extra={'label': '静默时长（秒）', 'hint': '命中后忽略该用户消息的时间；例如 600 秒 = 10 分钟，最长 30 天，最短 1 秒'},
    )

    @field_validator("id", "reply_text", mode="before")
    @classmethod
    def _strip_text(cls, value: Any) -> str:
        return str(value).strip() if value is not None else ""

    @field_validator("keywords", mode="before")
    @classmethod
    def _clean_keywords(cls, value: Any) -> Any:
        if not isinstance(value, list):
            return value
        return [str(item).strip() for item in value if str(item).strip()]

    @model_validator(mode="before")
    @classmethod
    def _reject_legacy_reply_image_paths(cls, data: Any) -> Any:
        if isinstance(data, dict) and "reply_image_paths" in data:
            raise ValueError(
                "reply_image_paths 已移除；请把图片放入插件 media 目录，"
                "并用 reply_image_files 填写相对文件名"
            )
        return data

    @field_validator("reply_image_files", mode="before")
    @classmethod
    def _clean_image_files(cls, value: Any) -> Any:
        if not isinstance(value, list):
            return value
        cleaned: List[str] = []
        for raw in value:
            text = str(raw).strip()
            if not text:
                continue
            _validate_image_path(text)
            cleaned.append(text)
        if len(cleaned) > MAX_IMAGES_PER_RULE:
            raise ValueError(f"每条规则最多 {MAX_IMAGES_PER_RULE} 张图片")
        return cleaned

    @field_validator("reply_image_base64", mode="before")
    @classmethod
    def _clean_image_base64(cls, value: Any) -> Any:
        if not isinstance(value, list):
            return value
        cleaned: List[str] = []
        for raw in value:
            text = str(raw).strip()
            if not text:
                continue
            data = _decode_image_base64(text)
            if not data or len(data) > MAX_IMAGE_BYTES:
                raise ValueError(f"图片 Base64 大小必须为 1..{MAX_IMAGE_BYTES} 字节")
            if _sniff_image_format(data[:16]) is None:
                raise ValueError("图片 Base64 内容不是 PNG/JPEG/GIF")
            cleaned.append(text)
        if len(cleaned) > MAX_IMAGES_PER_RULE:
            raise ValueError(f"每条规则最多 {MAX_IMAGES_PER_RULE} 张图片")
        return cleaned

    @field_validator("regexes", mode="before")
    @classmethod
    def _clean_regexes(cls, value: Any) -> Any:
        if not isinstance(value, list):
            return value
        clean_regexes: List[str] = []
        for raw in value:
            pattern = str(raw).strip()
            if not pattern:
                continue
            try:
                re.compile(pattern)
            except re.error as exc:
                raise ValueError(f"正则表达式不合法 {pattern!r}: {exc}") from exc
            clean_regexes.append(pattern)
        return clean_regexes

    @model_validator(mode="after")
    def _validate_rule(self) -> "TopicRule":
        if not self.enabled:
            return self
        if not self.id:
            raise ValueError("启用的规则 id 不能为空")
        if len(self.reply_image_files) + len(self.reply_image_base64) > MAX_IMAGES_PER_RULE:
            raise ValueError(f"每条规则最多 {MAX_IMAGES_PER_RULE} 张图片")
        if not self.reply_text and not self.reply_image_files and not self.reply_image_base64:
            raise ValueError("启用的规则至少需要 reply_text 或图片回复")
        if not self.keywords and not self.regexes:
            raise ValueError("启用的规则至少需要一个关键词或一个正则表达式")
        return self


class TopicSilenceConfig(PluginConfigBase):
    """话题触发静默插件的完整配置。"""

    __ui_label__ = "话题触发静默"
    __ui_icon__ = "message-square-off"

    plugin: PluginSection = Field(default_factory=PluginSection)
    settings: SettingsSection = Field(default_factory=SettingsSection)
    rules: List[TopicRule] = Field(
        default_factory=list,
        description="话题规则；按配置顺序，第一条触发的启用规则生效。",
        json_schema_extra={'label': '话题规则', 'hint': '从上到下匹配；启用且命中的规则各自判定概率，触发即停。概率未命中时默认停止，开启本条规则的继续匹配开关后才会往下试；操作员和本地控制台不受影响。「生效会话类型」只筛选这条规则在哪些会话里参与匹配，与「静默范围」无关；不选=群聊、私聊都匹配。下拉框的搜索只用于筛选项。', 'max_items': MAX_RULES},
    )

    @model_validator(mode="after")
    def _validate_rules(self) -> "TopicSilenceConfig":
        if len(self.rules) > MAX_RULES:
            raise ValueError(f"话题规则最多 {MAX_RULES} 条")
        ids = [rule.id for rule in self.rules if rule.id]
        if len(ids) != len(set(ids)):
            raise ValueError("话题规则 id 不能重复")
        return self


@dataclass(frozen=True)
class _CompiledRule:
    """预编译后的规则，只在配置加载/热更新时构造。"""

    rule: TopicRule
    keywords: Tuple[str, ...]
    regexes: Tuple[Pattern[str], ...]
    case_sensitive: bool


class TopicSilenceGuard(MaiBotPlugin):
    """话题触发静默插件主类。"""

    config_model = TopicSilenceConfig

    def _silence_list_snapshot_text(self, now: Optional[float] = None) -> str:
        now = time.time() if now is None else now
        rows = [
            dict(entry)
            for entry in self._silences.values()
            if float(entry.get("until", 0.0)) > now
        ]
        rows.sort(key=lambda e: (float(e.get("until", 0.0)), str(e.get("user_id") or "")))
        if not rows:
            return "当前没有被静默的用户。"
        soon_count = sum(1 for entry in rows if float(entry.get("until", 0.0)) - now <= 60)
        lines = [f"当前静默 {len(rows)} 条 · 1 分钟内到期 {soon_count} 条"]
        for index, entry in enumerate(rows, 1):
            until = float(entry.get("until", 0.0))
            user_id = str(entry.get("user_id") or "")
            platform = str(entry.get("platform") or "")
            scope = str(entry.get("scope") or "session")
            scope_label = "所有会话" if scope == "global" else "仅当前会话"
            group_id = str(entry.get("group_id") or "")
            chat_label = f"群 {group_id}" if group_id else "私聊"
            rule_id = str(entry.get("rule_id") or "")
            rule_name = self._rule_display_name(rule_id)
            rule_text = rule_name if rule_name == rule_id else f"{rule_name}（{rule_id}）"
            expires_at_text = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(until))
            remaining = max(0, int(until - now))
            who = f"{platform} {user_id}".strip()
            lines.append(
                f"{index}. {who} · {scope_label} · {chat_label} · 来源 {rule_text} · 到期 {expires_at_text}（还剩 {_format_duration_seconds(remaining)}）"
            )
        return "\n".join(lines)

    def get_webui_config_schema(self, **kwargs: Any) -> Dict[str, Any]:
        """在 SDK 自动生成的 Schema 上补充数组对象字段的 hint/media 信息。"""
        schema = super().get_webui_config_schema(**kwargs)
        item_fields = (
            schema.get("sections", {})
            .get("general", {})
            .get("fields", {})
            .get("rules", {})
            .get("item_fields", {})
        )
        supports_hints = _dashboard_supports_field_hints()
        for name, field in TopicRule.model_fields.items():
            extra = field.json_schema_extra
            if name in item_fields and isinstance(extra, dict):
                hint = extra.get("hint")
                if isinstance(hint, str) and hint:
                    item_fields[name]["hint"] = hint
                    if supports_hints:
                        item_fields[name]["hint_display"] = "popover"
        media_dir = str(MEDIA_DIR.resolve())
        if isinstance(item_fields.get("reply_image_files"), dict):
            if supports_hints:
                item_fields["reply_image_files"]["copy_text"] = media_dir
                item_fields["reply_image_files"]["copy_label"] = "复制 media 路径"
            else:
                item_fields["reply_image_files"]["media_dir"] = media_dir
                item_fields["reply_image_files"]["label"] = f"固定回复图片文件（图片放 {media_dir}，这里填文件名）"
        if not supports_hints:
            for name, legacy_label in _LEGACY_RULE_LABELS.items():
                if name in item_fields:
                    item_fields[name]["label"] = legacy_label
        try:
            current_rules = self.config.rules
        except RuntimeError:
            current_rules = []
        if isinstance(item_fields.get("id"), dict) and isinstance(item_fields.get("name"), dict):
            used_ids = {rule.id for rule in current_rules if rule.id}
            used_names = {rule.name for rule in current_rules if rule.name}
            index = 1
            while f"rule-{index}" in used_ids or f"新规则 {index}" in used_names:
                index += 1
            item_fields["id"]["default"] = f"rule-{index}"
            item_fields["name"]["default"] = f"新规则 {index}"
            item_fields["keywords"]["default"] = ["示例关键词"]
            item_fields["reply_text"]["default"] = "这个话题先停一下。"
            item_fields["reply_image_files"]["default"] = ["不太喵.jpg"]
        snapshot = self._silence_list_snapshot_text()
        settings_fields = schema.get("sections", {}).get("settings", {}).get("fields", {})
        template = settings_fields.get("fallback_reply_text") if isinstance(settings_fields, dict) else None
        if isinstance(schema.get("sections"), dict) and isinstance(template, dict):
            snapshot_field = dict(template)
            snapshot_field.update(
                {
                    "name": "silence_list_snapshot",
                    "default": snapshot,
                    "description": "当前被静默的人员名单；打开或刷新配置页时更新。",
                    "label": "当前静默名单",
                    "hint": "要一次解除该用户的全部静默，用 /tsg unmute <QQ号>。",
                    "disabled": True,
                    "ui_type": "textarea",
                    "rows": 8,
                    "order": 0,
                }
            )
            schema["sections"]["silence_list"] = {
                "name": "silence_list",
                "title": "静默名单",
                "description": "当前被静默的人员名单（打开或刷新页面时更新）",
                "icon": "list",
                "collapsed": False,
                "order": 3,
                "fields": {"silence_list_snapshot": snapshot_field},
            }
        return schema

    def __init__(self) -> None:
        super().__init__()
        self._state_path: Optional[Path] = None
        self._quiet_users: Dict[str, Optional[float]] = {}
        self._quiet_users_path: Optional[Path] = None
        self._silences: Dict[str, Dict[str, Any]] = {}
        self._handled_events: Dict[str, float] = {}
        self._audit_events: List[Dict[str, Any]] = []
        self._trigger_times: List[float] = []
        self._compiled_rules: List[_CompiledRule] = []
        self._operators: set[str] = set()
        self._operators_refreshed_at: float = 0.0
        self._state_lock = asyncio.Lock()
        self._last_dry_run: Optional[Dict[str, Any]] = None

    # ===== 生命周期 =====

    async def on_load(self) -> None:
        data_dir = Path(self.ctx.paths.data_dir)
        data_dir.mkdir(parents=True, exist_ok=True)
        self._state_path = data_dir / STATE_FILE_NAME
        self._quiet_users_path = (
            data_dir.parent / QUIET_USERS_PLUGIN_DIR / QUIET_USERS_STATE_NAME
        )
        self._load_state()
        self._rebuild_rules()
        await self._refresh_operators()
        self.ctx.logger.info(
            "话题触发静默插件已加载：enabled=%s rules=%d silences=%d",
            self.config.plugin.enabled,
            len(self._compiled_rules),
            len(self._silences),
        )

    async def on_unload(self) -> None:
        async with self._state_lock:
            await self._persist_locked(time.time())
        self.ctx.logger.info("话题触发静默插件已卸载")

    async def on_config_update(
        self, scope: str, config_data: Dict[str, Any], version: str
    ) -> None:
        del config_data, version
        if scope == "self":
            self._rebuild_rules()
            await self._refresh_operators()
            self.ctx.logger.info(
                "话题触发静默配置已热更新：enabled=%s rules=%d",
                self.config.plugin.enabled,
                len(self._compiled_rules),
            )

    # ===== 配置编译 =====

    def _rebuild_rules(self) -> None:
        compiled: List[_CompiledRule] = []
        for rule in self.config.rules:
            if not rule.enabled:
                continue
            flags = 0 if rule.case_sensitive else re.IGNORECASE
            regexes: List[Pattern[str]] = []
            for pattern in rule.regexes:
                regexes.append(re.compile(pattern, flags))
            keywords = tuple(
                keyword if rule.case_sensitive else keyword.lower()
                for keyword in rule.keywords
            )
            compiled.append(_CompiledRule(rule, keywords, tuple(regexes), rule.case_sensitive))
        self._compiled_rules = compiled

    def _match_rules(self, text: str, chat_type: str) -> Iterator[_CompiledRule]:
        if not text.strip():
            return
        for compiled in self._compiled_rules:
            allowed_chat_types = compiled.rule.scope_chat_types
            if allowed_chat_types and chat_type not in allowed_chat_types:
                continue
            haystack = text if compiled.case_sensitive else text.lower()
            if any(keyword in haystack for keyword in compiled.keywords) or any(
                pattern.search(text) for pattern in compiled.regexes
            ):
                yield compiled

    def _match_rule(self, text: str, chat_type: str) -> Optional[_CompiledRule]:
        return next(self._match_rules(text, chat_type), None)

    # ===== 状态读写 =====

    def _load_state(self) -> None:
        if self._state_path is None or not self._state_path.exists():
            return
        try:
            payload = json.loads(self._state_path.read_text(encoding="utf-8"))
        except Exception:
            self.ctx.logger.warning("读取话题静默状态失败，按空状态继续", exc_info=True)
            return
        if not isinstance(payload, dict):
            return
        raw_users = payload.get("quiet_users")
        if isinstance(raw_users, dict):
            for uid, until in raw_users.items():
                if not re.fullmatch(r"[0-9]+", uid):
                    continue
                if until is None:
                    self._quiet_users[uid] = None
                elif type(until) in (int, float):
                    try:
                        if math.isfinite(until):
                            self._quiet_users[uid] = float(until)
                    except OverflowError:
                        continue

        raw_silences = payload.get("silences")
        if isinstance(raw_silences, list):
            for item in raw_silences:
                if not isinstance(item, dict):
                    continue
                key = str(item.get("key") or "").strip()
                try:
                    until = float(item.get("until"))
                except (TypeError, ValueError):
                    continue
                if not key:
                    continue
                self._silences[key] = {
                    "scope": str(item.get("scope") or "session"),
                    "platform": str(item.get("platform") or ""),
                    "session_id": str(item.get("session_id") or ""),
                    "group_id": str(item.get("group_id") or ""),
                    "user_id": str(item.get("user_id") or ""),
                    "rule_id": str(item.get("rule_id") or ""),
                    "until": until,
                }
        raw_events = payload.get("handled_events")
        if isinstance(raw_events, dict):
            for key, raw_ts in raw_events.items():
                try:
                    self._handled_events[str(key)] = float(raw_ts)
                except (TypeError, ValueError):
                    continue

        raw_audit = payload.get("audit")
        if isinstance(raw_audit, list):
            self._audit_events = [dict(item) for item in raw_audit if isinstance(item, dict)][-MAX_AUDIT_EVENTS:]
        raw_trigger_times = payload.get("trigger_times")
        if isinstance(raw_trigger_times, list):
            for raw_time in raw_trigger_times:
                try:
                    self._trigger_times.append(float(raw_time))
                except (TypeError, ValueError):
                    continue
        else:
            self._trigger_times = [
                float(item.get("time") or 0.0)
                for item in self._audit_events
                if item.get("type") == "trigger"
            ]

    def _serialize_state(self, now: float) -> Dict[str, Any]:
        ttl = self.config.settings.dedupe_ttl_seconds
        self._handled_events = {
            key: ts for key, ts in self._handled_events.items() if now - ts <= ttl
        }
        self._trigger_times = [ts for ts in self._trigger_times if now - ts <= 86400]
        return {
            "version": STATE_VERSION,
            "quiet_users": dict(self._quiet_users),
            "silences": [dict(key=key, **entry) for key, entry in self._silences.items()],
            "handled_events": self._handled_events,
            "audit": self._audit_events[-MAX_AUDIT_EVENTS:],
            "trigger_times": self._trigger_times,
        }

    def _write_state_sync(self, payload: Dict[str, Any]) -> None:
        if self._state_path is None:
            return
        tmp = self._state_path.with_name(self._state_path.name + ".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self._state_path)

    async def _persist_locked(self, now: float) -> bool:
        try:
            payload = self._serialize_state(now)
            await asyncio.to_thread(self._write_state_sync, payload)
            return True
        except Exception:
            self.ctx.logger.warning("保存话题静默状态失败", exc_info=True)
            return False

    def _prune_expired_locked(self, now: float) -> bool:
        expired = [
            key for key, entry in self._silences.items() if float(entry.get("until", 0.0)) <= now
        ]
        for key in expired:
            self._silences.pop(key, None)
        expired_users = [
            uid for uid, until in self._quiet_users.items() if until is not None and until <= now
        ]
        for uid in expired_users:
            del self._quiet_users[uid]
        return bool(expired or expired_users)

    def _append_audit_locked(self, entry: Dict[str, Any]) -> None:
        self._audit_events.append(entry)
        if len(self._audit_events) > MAX_AUDIT_EVENTS:
            del self._audit_events[:-MAX_AUDIT_EVENTS]

    def _rule_display_name(self, rule_id: str) -> str:
        for rule in self.config.rules:
            if rule.id == rule_id:
                return str(rule.name or rule.id)
        return rule_id or "未知规则"

    def _unmute_audit_entry(self, entry: Dict[str, Any], now: float, via: str) -> Dict[str, Any]:
        rule_id = str(entry.get("rule_id") or "")
        return {
            "type": "unmute",
            "time": now,
            "via": via,
            "platform": str(entry.get("platform") or ""),
            "session_id": str(entry.get("session_id") or ""),
            "group_id": str(entry.get("group_id") or ""),
            "user_id": str(entry.get("user_id") or ""),
            "scope": str(entry.get("scope") or "session"),
            "rule_id": rule_id,
            "rule_name": self._rule_display_name(rule_id),
            "until": float(entry.get("until", 0.0)),
        }

    # ===== 操作员 =====

    async def _refresh_operators(self) -> None:
        try:
            raw = await self.ctx.config.get("plugin.permission")
        except Exception:
            self.ctx.logger.warning("读取 plugin.permission 失败", exc_info=True)
            raw = None
        operators: set[str] = set()
        if isinstance(raw, list):
            for item in raw:
                text = str(item).strip()
                if not text or ":" not in text:
                    continue
                platform, _, user_id = text.partition(":")
                if user_id.strip():
                    operators.add(f"{platform.strip().lower()}:{user_id.strip()}")
        self._operators = operators
        self._operators_refreshed_at = time.time()

    async def _is_operator(self, platform: str, user_id: str) -> bool:
        if platform.strip().lower() == LOCAL_CONSOLE_PLATFORM:
            return True
        if time.time() - self._operators_refreshed_at > OPERATOR_REFRESH_INTERVAL_SECONDS:
            await self._refresh_operators()
        return f"{platform.strip().lower()}:{user_id.strip()}" in self._operators

    # ===== quiet-users 只读兼容 =====

    def _read_quiet_users(self) -> Dict[str, Any]:
        if self._quiet_users_path is None or not self._quiet_users_path.exists():
            return {}
        try:
            payload = json.loads(self._quiet_users_path.read_text(encoding="utf-8"))
        except Exception:
            return {}
        users = payload.get("users") if isinstance(payload, dict) else None
        return users if isinstance(users, dict) else {}

    async def _is_quiet_users_active(self, user_id: str, now: float) -> bool:
        try:
            users = await asyncio.to_thread(self._read_quiet_users)
        except Exception:
            self.ctx.logger.warning("读取 quiet-users 状态失败", exc_info=True)
            return False
        if user_id not in users:
            return False
        expire_at = users[user_id]
        if expire_at is None:
            return True
        try:
            return float(expire_at) > now
        except (TypeError, ValueError):
            return False

    # ===== 静默键 =====

    @staticmethod
    def _session_identity(session_id: str, group_id: str, user_id: str) -> str:
        if session_id:
            return session_id
        if group_id:
            return f"group:{group_id}"
        return f"private:{user_id}"

    def _silence_key(
        self, scope: str, platform: str, session_id: str, group_id: str, user_id: str
    ) -> str:
        if scope == "global":
            return f"global|{platform}|{user_id}"
        session_key = self._session_identity(session_id, group_id, user_id)
        return f"session|{platform}|{session_key}|{user_id}"

    def _is_silenced_locked(
        self, platform: str, session_id: str, group_id: str, user_id: str, now: float
    ) -> bool:
        keys = [
            self._silence_key("global", platform, session_id, group_id, user_id),
            self._silence_key("session", platform, session_id, group_id, user_id),
        ]
        for key in keys:
            entry = self._silences.get(key)
            if entry is not None and float(entry.get("until", 0.0)) > now:
                return True
        return False

    def _add_silence_locked(
        self,
        *,
        platform: str,
        session_id: str,
        group_id: str,
        user_id: str,
        rule: TopicRule,
        now: float,
    ) -> float:
        scope = self.config.settings.silence_scope
        key = self._silence_key(scope, platform, session_id, group_id, user_id)
        until = now + float(rule.silence_seconds)
        existing = self._silences.get(key)
        if existing is not None:
            until = max(until, float(existing.get("until", 0.0)))
        self._silences[key] = {
            "scope": scope,
            "platform": platform,
            "session_id": session_id,
            "group_id": group_id,
            "user_id": user_id,
            "rule_id": rule.id,
            "until": until,
        }
        return until

    # ===== 消息解析 =====

    @staticmethod
    def _extract_user_id(message: Dict[str, Any]) -> str:
        message_info = message.get("message_info")
        if not isinstance(message_info, dict):
            return ""
        user_info = message_info.get("user_info")
        if not isinstance(user_info, dict):
            return ""
        return str(user_info.get("user_id") or "").strip()

    @staticmethod
    def _extract_group_id(message: Dict[str, Any]) -> str:
        message_info = message.get("message_info")
        if not isinstance(message_info, dict):
            return ""
        group_info = message_info.get("group_info")
        if not isinstance(group_info, dict):
            return ""
        return str(group_info.get("group_id") or "").strip()

    @staticmethod
    def _extract_text(message: Dict[str, Any]) -> str:
        processed = message.get("processed_plain_text")
        if isinstance(processed, str) and processed.strip():
            return processed
        raw = message.get("raw_message")
        if not isinstance(raw, list):
            return ""
        parts: List[str] = []
        for component in raw:
            if not isinstance(component, dict):
                continue
            if component.get("type") == "text":
                data = component.get("data")
                if isinstance(data, str):
                    parts.append(data)
        return " ".join(parts).strip()

    @staticmethod
    def _event_key(message: Dict[str, Any], platform: str, session_id: str, text: str) -> str:
        message_id = str(message.get("message_id") or "").strip()
        if message_id:
            return f"{platform}:{message_id}"
        received = str(message.get("received_at") or "").strip()
        digest = hashlib.sha256(f"{session_id}|{received}|{text}".encode("utf-8")).hexdigest()[:24]
        return f"{platform}:fallback:{digest}"

    # ===== 发送 =====

    @staticmethod
    def _send_ok(result: Any) -> bool:
        if isinstance(result, dict):
            return bool(result.get("sent"))
        return bool(result)

    async def _send_text_once(self, text: str, stream_id: str) -> bool:
        return await self._send_once(lambda: self.ctx.send.text(text, stream_id))

    async def _send_once(self, send_call: Callable[[], Awaitable[Any]]) -> bool:
        timeout = float(self.config.settings.send_timeout_seconds)
        result = await asyncio.wait_for(send_call(), timeout=timeout)
        return self._send_ok(result)

    async def _prepare_image_payloads(self, rule: TopicRule) -> Tuple[List[str], Optional[str]]:
        payloads: List[str] = []
        for path in rule.reply_image_files:
            try:
                data = await asyncio.to_thread(_read_validated_image_file, path)
                if not data or len(data) > MAX_IMAGE_BYTES or _sniff_image_format(data[:16]) is None:
                    raise ValueError("图片内容/大小不合法")
                payloads.append(base64.b64encode(data).decode("ascii"))
            except Exception as exc:
                return [], f"path={path}: {exc}"
        for index, raw in enumerate(rule.reply_image_base64):
            try:
                data = await asyncio.to_thread(_decode_image_base64, raw)
                if not data or len(data) > MAX_IMAGE_BYTES or _sniff_image_format(data[:16]) is None:
                    raise ValueError("图片内容/大小不合法")
                payloads.append(base64.b64encode(data).decode("ascii"))
            except Exception as exc:
                return [], f"base64[{index}]: {exc}"
        return payloads, None

    async def _send_with_retries(
        self,
        send_call: Callable[[], Awaitable[Any]],
        stream_id: str,
        event_key: str,
        kind: str,
    ) -> bool:
        attempts = 1 + int(self.config.settings.send_retries)
        delay = float(self.config.settings.send_retry_delay_seconds)
        for attempt in range(1, attempts + 1):
            try:
                if await self._send_once(send_call):
                    self.ctx.logger.info(
                        "话题触发固定回复发送成功: event=%s kind=%s attempt=%d",
                        event_key,
                        kind,
                        attempt,
                    )
                    return True
                self.ctx.logger.warning(
                    "话题触发固定回复发送返回失败: event=%s kind=%s attempt=%d",
                    event_key,
                    kind,
                    attempt,
                )
            except asyncio.TimeoutError:
                self.ctx.logger.warning(
                    "话题触发固定回复发送超时，不重试且不发备用文本以避免重复: event=%s kind=%s attempt=%d",
                    event_key,
                    kind,
                    attempt,
                )
                return False
            except Exception:
                self.ctx.logger.exception(
                    "话题触发固定回复发送异常: event=%s kind=%s attempt=%d",
                    event_key,
                    kind,
                    attempt,
                )
            if attempt < attempts and delay > 0:
                await asyncio.sleep(delay)
        fallback = str(self.config.settings.fallback_reply_text or "").strip()
        if fallback:
            try:
                if await self._send_once(lambda: self.ctx.send.text(fallback, stream_id)):
                    self.ctx.logger.warning(
                        "话题触发固定回复失败，已发送备用文本: event=%s", event_key
                    )
                    return True
            except Exception:
                self.ctx.logger.exception("话题触发备用文本发送失败: event=%s", event_key)
        self.ctx.logger.error("话题触发固定回复最终发送失败: event=%s kind=%s", event_key, kind)
        return False

    async def _send_rule_reply(self, rule: TopicRule, stream_id: str, event_key: str) -> bool:
        payloads: List[str] = []
        image_error: Optional[str] = None
        if rule.reply_image_files or rule.reply_image_base64:
            payloads, image_error = await self._prepare_image_payloads(rule)
            if image_error:
                self.ctx.logger.error(
                    "话题图片回复准备失败: rule=%s event=%s error=%s",
                    rule.id,
                    event_key,
                    image_error,
                )
                if not rule.reply_text:
                    return False
                self.ctx.logger.warning(
                    "话题图片回复准备失败，回退为仅发送 reply_text: rule=%s event=%s",
                    rule.id,
                    event_key,
                )
        if payloads:
            segments: List[Dict[str, Any]] = []
            if rule.reply_text:
                segments.append({"type": "text", "content": rule.reply_text})
            for payload in payloads:
                segments.append({"type": "image", "content": payload})
            return await self._send_with_retries(
                lambda: self.ctx.send.hybrid(segments, stream_id),
                stream_id,
                event_key,
                "hybrid",
            )
        if rule.reply_text:
            return await self._send_with_retries(
                lambda: self.ctx.send.text(rule.reply_text, stream_id),
                stream_id,
                event_key,
                "text",
            )
        return False

    # ===== Hook：主链拦截 =====

    @HookHandler(
        "chat.receive.before_process",
        name="topic_silence_guard_hook",
        description="命中话题时中止当前入站消息主链，发送固定回复并静默非操作员触发者",
        mode=HookMode.BLOCKING,
        order=HookOrder.EARLY,
        timeout_ms=15000,
        error_policy=ErrorPolicy.ABORT,
    )
    async def filter_message(
        self, message: Optional[Dict[str, Any]] = None, **kwargs: Any
    ) -> Optional[Dict[str, Any]]:
        del kwargs
        if not isinstance(message, dict) or not self.config.plugin.enabled:
            return None
        if message.get("is_notify"):
            return None
        platform = str(message.get("platform") or "").strip()
        sender_id = self._extract_user_id(message)
        if not sender_id or sender_id == str(message.get("account_id") or "").strip():
            return None
        session_id = str(message.get("session_id") or "").strip()
        group_id = self._extract_group_id(message)
        if await self._is_operator(platform, sender_id):
            self.ctx.logger.debug("操作员 %s 完全放行，不触发话题静默", sender_id)
            return None
        now = time.time()

        async with self._state_lock:
            changed = self._prune_expired_locked(now)
            silenced = self._is_silenced_locked(
                platform, session_id, group_id, sender_id, now
            )
            if changed:
                await self._persist_locked(now)
            if sender_id in self._quiet_users:
                return {"action": "abort", "custom_result": {"reason": "quiet_users_active"}}
            if silenced:
                return {"action": "abort", "custom_result": {"reason": "topic_silence_active"}}
        if await self._is_quiet_users_active(sender_id, now):
            return {"action": "abort", "custom_result": {"reason": "quiet_users_active"}}

        text = self._extract_text(message)
        chat_type = "群聊" if group_id else "私聊"
        for compiled in self._match_rules(text, chat_type):
            rule = compiled.rule
            if random.random() * 100.0 < rule.trigger_probability_percent:
                break
            self.ctx.logger.debug(
                "话题命中但概率未触发: rule=%s user=%s probability=%s%%",
                rule.id,
                sender_id,
                rule.trigger_probability_percent,
            )
            if not rule.continue_on_probability_miss:
                return None
        else:
            return None
        event_key = self._event_key(message, platform, session_id, text)
        async with self._state_lock:
            now = time.time()
            self._prune_expired_locked(now)
            if event_key in self._handled_events:
                return {"action": "abort", "custom_result": {"reason": "duplicate_event"}}
            self._handled_events[event_key] = now
            silence_until = self._add_silence_locked(
                platform=platform,
                session_id=session_id,
                group_id=group_id,
                user_id=sender_id,
                rule=rule,
                now=now,
            )
            await self._persist_locked(now)

        sent = False
        if session_id:
            sent = await self._send_rule_reply(rule, session_id, event_key)
        else:
            self.ctx.logger.error("话题命中但缺少 session_id，无法发送固定回复: event=%s", event_key)
        self.ctx.logger.info(
            "话题触发静默: rule=%s event=%s user=%s sent=%s",
            rule.id,
            event_key,
            sender_id,
            sent,
        )
        async with self._state_lock:
            self._append_audit_locked(
                {
                    "type": "trigger",
                    "time": now,
                    "event_key": event_key,
                    "platform": platform,
                    "session_id": session_id,
                    "group_id": group_id,
                    "user_id": sender_id,
                    "scope": self.config.settings.silence_scope,
                    "rule_id": rule.id,
                    "rule_name": str(rule.name or ""),
                    "silence_seconds": int(rule.silence_seconds),
                    "until": silence_until,
                    "sent": bool(sent),
                }
            )
            self._trigger_times.append(now)
            await self._persist_locked(time.time())
        return {
            "action": "abort",
            "custom_result": {
                "reason": f"topic_silence:{rule.id}",
                "reply_sent": sent,
            },
        }

    # ===== WebUI：规则试运行（只读） =====

    def _dry_run_scope_label(self) -> str:
        if self.config.settings.silence_scope == "global":
            return "该用户的所有会话"
        return "仅当前会话"

    def _dry_run_summary(self, result: Dict[str, Any]) -> str:
        lines: List[str] = ["试运行只读预览：不会发送消息，也不会写入静默名单、审计或去重记录。"]
        preview = str(result.get("text") or "")
        if len(preview) > 120:
            preview = preview[:120] + "…"
        lines.append(f"消息：{preview}")
        sender = str(result.get("sender") or "")
        if sender:
            lines.append(f"发送者：{sender} · {result.get('chat_type') or ''}")
        if result.get("triggered"):
            lines.append(
                f"结果：将触发规则「{result.get('rule_name') or result.get('rule_id')}」（{result.get('rule_id')}）"
            )
            lines.append("命中：" + "、".join(result.get("matched") or []))
            lines.append(f"概率：{result.get('probability_percent')}% → 命中（本次模拟抽签）")
            if result.get("will_send_reply") is False:
                lines.append("固定回复：不会发送（没填会话/群号；正式运行只在有会话时才发送固定回复）")
            else:
                reply_text = str(result.get("reply_text") or "")
                reply_images = [str(name) for name in (result.get("reply_images") or [])]
                reply_parts: List[str] = []
                if reply_text:
                    reply_parts.append(f"文本「{reply_text}」")
                if reply_images:
                    reply_parts.append("图片 " + "、".join(reply_images))
                if result.get("reply_has_image") and not reply_images:
                    reply_parts.append("Base64 图片")
                lines.append(
                    "固定回复：" + ("；".join(reply_parts) if reply_parts else "（没配置固定回复，正式运行将不发送内容）")
                )
            lines.append(f"静默：{result.get('silence_seconds')} 秒（{result.get('silence_scope_label')}）")
        else:
            lines.append("结果：不触发")
            lines.append("原因：" + str(result.get("reason") or ""))
        steps = result.get("steps") or []
        if steps:
            lines.append("规则检查顺序：")
            for index, step in enumerate(steps, 1):
                hit_text = "命中" if step.get("probability_hit") else "未命中"
                matches_text = "、".join(step.get("matches") or [])
                lines.append(
                    f"{index}. {step.get('rule_name')}（{step.get('rule_id')}）｜{matches_text}｜概率 {step.get('probability_percent')}% → {hit_text}｜{step.get('outcome') or ''}"
                )
        lines.append("提示：概率是这次模拟抽签的结果，正式运行时每次都会重新抽；试运行不会真的发消息。")
        summary = "\n".join(lines)
        if len(summary) > 3900:
            summary = summary[:3900] + "…"
        return summary

    def _dry_run_finish(self, result: Dict[str, Any]) -> Dict[str, Any]:
        result["summary"] = self._dry_run_summary(result)
        self._last_dry_run = result
        return result

    async def _is_operator_readonly(self, platform: str, user_id: str) -> bool:
        """只读判断是否操作员：不刷新权限缓存，也不改任何共享状态。"""
        if platform.strip().lower() == LOCAL_CONSOLE_PLATFORM:
            return True
        try:
            raw = await self.ctx.config.get("plugin.permission")
        except Exception:
            return False
        key = f"{platform.strip().lower()}:{user_id.strip()}"
        if not isinstance(raw, list):
            return False
        for item in raw:
            text = str(item).strip()
            if not text or ":" not in text:
                continue
            item_platform, _, item_user = text.partition(":")
            if item_user.strip() and f"{item_platform.strip().lower()}:{item_user.strip()}" == key:
                return True
        return False

    @API("webui_dry_run", description="试运行一条消息：只读预览规则匹配与处理结果", version="1")
    async def webui_dry_run(
        self,
        text: str,
        sender_id: str = "10001",
        chat_type: str = "群聊",
        session_id: str = "",
        platform: str = "qq",
    ) -> Dict[str, Any]:
        """只读试运行：不发送消息，不写静默名单、审计或去重记录，也不修改正式状态。"""
        text = str(text or "")
        sender_id = str(sender_id or "").strip() or "10001"
        chat_type = str(chat_type or "群聊").strip()
        session_id = str(session_id or "").strip()
        platform = str(platform or "qq").strip().lower() or "qq"
        base: Dict[str, Any] = {
            "triggered": False,
            "steps": [],
            "sender": f"{platform}:{sender_id}",
            "chat_type": chat_type,
            "text": text,
            "platform": platform,
            "session_id": session_id,
        }

        def finish(reason: str, **extra: Any) -> Dict[str, Any]:
            return self._dry_run_finish({**base, "reason": reason, **extra})

        if chat_type not in ("群聊", "私聊"):
            return finish("会话类型只能是群聊或私聊")
        if not sender_id.isdigit():
            return finish("发送者 QQ 必须是数字")
        if not self.config.plugin.enabled:
            return finish("插件当前未启用，正式运行时不会处理这条消息")
        if await self._is_operator_readonly(platform, sender_id):
            return finish("发送者是操作员或来自本地控制台：完全放行，消息照常处理", bypassed=True)
        now = time.time()
        async with self._state_lock:
            quiet_until = self._quiet_users.get(sender_id) if sender_id in self._quiet_users else None
            quiet_active = sender_id in self._quiet_users and (
                quiet_until is None or float(quiet_until) > now
            )
        if quiet_active:
            return finish("发送者在完全静默名单里：正式运行时消息会被忽略，不会进入话题匹配")
        group_id = session_id if chat_type == "群聊" else ""
        async with self._state_lock:
            silence_keys = [
                self._silence_key("global", platform, session_id, group_id, sender_id),
                self._silence_key("session", platform, session_id, group_id, sender_id),
            ]
            silenced = any(
                self._silences.get(key) is not None
                and float(self._silences[key].get("until", 0.0)) > now
                for key in silence_keys
            )
        if silenced:
            return finish("发送者当前处于话题静默中：正式运行时消息会被拦下，不再匹配话题规则")
        if await self._is_quiet_users_active(sender_id, now):
            return finish("发送者当前被完全静默：正式运行时消息会被忽略，不会进入话题匹配")
        if not text.strip():
            return finish("消息为空，不会命中任何规则")

        steps: List[Dict[str, Any]] = []
        for compiled in self._match_rules(text, chat_type):
            rule = compiled.rule
            haystack = text if rule.case_sensitive else text.lower()
            matches: List[str] = []
            for keyword in rule.keywords:
                needle = keyword if rule.case_sensitive else keyword.lower()
                if needle in haystack:
                    matches.append(f"关键词「{keyword}」")
            for pattern in compiled.regexes:
                if pattern.search(text):
                    matches.append(f"正则「{pattern.pattern}」")
            if not matches:
                continue
            probability_hit = random.random() * 100.0 < rule.trigger_probability_percent
            if probability_hit:
                outcome = "概率命中，将触发这条规则"
            elif rule.continue_on_probability_miss:
                outcome = "概率未命中，已开启继续匹配，继续检查后续规则"
            else:
                outcome = "概率未命中，未开启继续匹配，停止后续匹配"
            steps.append(
                {
                    "rule_id": rule.id,
                    "rule_name": str(rule.name or rule.id),
                    "matches": matches,
                    "probability_percent": int(rule.trigger_probability_percent),
                    "probability_hit": probability_hit,
                    "continue_on_probability_miss": bool(rule.continue_on_probability_miss),
                    "outcome": outcome,
                }
            )
            if probability_hit:
                reply_images = [str(name) for name in rule.reply_image_files]
                will_send_reply = bool(session_id)
                if will_send_reply:
                    reason = "命中规则并触发：会发送固定回复，然后静默触发者"
                else:
                    reason = "命中规则并触发：没填会话/群号，正式运行时不会发送固定回复，仍会静默触发者"
                return finish(
                    reason,
                    triggered=True,
                    steps=steps,
                    rule_id=rule.id,
                    rule_name=str(rule.name or rule.id),
                    matched=matches,
                    probability_percent=int(rule.trigger_probability_percent),
                    probability_hit=True,
                    reply_text=str(rule.reply_text or ""),
                    reply_images=reply_images,
                    reply_has_image=bool(reply_images or rule.reply_image_base64),
                    will_send_reply=will_send_reply,
                    silence_seconds=int(rule.silence_seconds),
                    silence_scope=self.config.settings.silence_scope,
                    silence_scope_label=self._dry_run_scope_label(),
                )
            if not rule.continue_on_probability_miss:
                return finish(
                    "概率未命中，本条规则没有开启「概率未命中后继续匹配后续规则」：停止匹配，消息照常放行",
                    steps=steps,
                )
        if steps:
            return finish("命中的规则概率都没中：消息照常放行", steps=steps)
        return finish("没有已启用且命中的规则：消息照常放行", steps=steps)

    @API("webui_dry_run_result", description="读取最近一次试运行结果（只读）", version="1")
    async def webui_dry_run_result(self) -> Dict[str, Any]:
        if self._last_dry_run is None:
            return {
                "triggered": False,
                "steps": [],
                "summary": "输入一条消息后点「试运行」，这里会显示命中过程与预计处理结果。试运行只读：不会发送消息，也不会写入状态。",
            }
        return dict(self._last_dry_run)

    # ===== WebUI：静默名单与触发审计 =====

    @API("webui_silence_list", description="读取当前静默名单", version="1")
    async def webui_silence_list(self) -> Dict[str, Any]:
        now = time.time()
        async with self._state_lock:
            if self._prune_expired_locked(now):
                await self._persist_locked(now)
            entries = [(key, dict(entry)) for key, entry in self._silences.items()]
        rows: List[Dict[str, Any]] = []
        for key, entry in entries:
            until = float(entry.get("until", 0.0))
            rule_id = str(entry.get("rule_id") or "")
            rule_name = self._rule_display_name(rule_id)
            scope = str(entry.get("scope") or "session")
            group_id = str(entry.get("group_id") or "")
            remaining = max(0, int(until - now))
            expires_at_text = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(until))
            rows.append(
                {
                    "key": key,
                    "user_id": str(entry.get("user_id") or ""),
                    "platform": str(entry.get("platform") or ""),
                    "scope": scope,
                    "scope_label": "所有会话" if scope == "global" else "仅当前会话",
                    "session_id": str(entry.get("session_id") or ""),
                    "group_id": group_id,
                    "chat_label": f"群 {group_id}" if group_id else "私聊",
                    "rule_id": rule_id,
                    "rule_name": rule_name,
                    "rule_text": rule_name if rule_name == rule_id else f"{rule_name}（{rule_id}）",
                    "until": until,
                    "expires_at_text": expires_at_text,
                    "remaining_seconds": remaining,
                    "remaining_text": _format_duration_seconds(remaining),
                    "expiry_text": f"{expires_at_text}（还剩 {_format_duration_seconds(remaining)}）",
                }
            )
        rows.sort(key=lambda item: (item["until"], item["user_id"]))
        soon_count = sum(1 for row in rows if 0 < row["remaining_seconds"] <= 60)
        return {"now": now, "count": len(rows), "soon_count": soon_count, "silences": rows}

    @API("webui_silence_audit", description="读取最近触发与解除审计", version="1")
    async def webui_silence_audit(self) -> Dict[str, Any]:
        now = time.time()
        async with self._state_lock:
            raw = list(self._audit_events[-50:])
        entries: List[Dict[str, Any]] = []
        for item in reversed(raw):
            entry = dict(item)
            entry.setdefault("time", 0.0)
            entry.setdefault("type", "trigger")
            event_time = float(entry.get("time") or 0.0)
            rule_id = str(entry.get("rule_id") or "")
            rule_name = str(entry.get("rule_name") or self._rule_display_name(rule_id) or "未知规则")
            entry["time_text"] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(event_time))
            entry["rule_text"] = rule_name if rule_name == rule_id else f"{rule_name}（{rule_id}）"
            if entry.get("type") == "unmute":
                via = str(entry.get("via") or "")
                via_label = "WebUI" if via == "webui" else "聊天指令" if via == "command" else (via or "手动")
                entry["event_text"] = "解除"
                entry["detail_text"] = f"{via_label}解除"
                entry["result_text"] = "已解除"
            else:
                scope = str(entry.get("scope") or "session")
                scope_label = "所有会话" if scope == "global" else "仅当前会话"
                seconds = int(entry.get("silence_seconds") or 0)
                entry["event_text"] = "触发"
                entry["detail_text"] = f"范围 {scope_label} · 静默 {_format_duration_seconds(seconds)}"
                entry["result_text"] = "回复已发送" if entry.get("sent") else "回复发送失败"
            entries.append(entry)
        cutoff = now - 86400
        triggers_24h = sum(1 for ts in self._trigger_times if ts >= cutoff)
        return {
            "now": now,
            "count": len(entries),
            "triggers_24h": triggers_24h,
            "entries": entries,
        }

    @API("webui_silence_unmute", description="解除一条当前静默", version="1")
    async def webui_silence_unmute(self, key: str) -> Dict[str, Any]:
        normalized_key = str(key or "").strip()
        if not normalized_key:
            raise ValueError("缺少静默 key")
        now = time.time()
        async with self._state_lock:
            entry = self._silences.get(normalized_key)
            if entry is None or float(entry.get("until", 0.0)) <= now:
                self._prune_expired_locked(now)
                await self._persist_locked(now)
                return {"removed": False, "message": "这条静默已经不存在或已到期"}
            self._silences.pop(normalized_key, None)
            self._append_audit_locked(self._unmute_audit_entry(entry, now, "webui"))
            await self._persist_locked(now)
        self.ctx.logger.info("WebUI 解除静默: user=%s", entry.get("user_id"))
        return {"removed": True, "user_id": str(entry.get("user_id") or ""), "message": "已解除静默"}

    # ===== 指令 =====

    async def _handle_quiet_command(self, args: List[str]) -> str:
        usage = (
            "用法：/tsg quiet add <QQ号> [分钟]（省略分钟则永久）\n"
            "/tsg quiet del <QQ号>（也可用 remove）\n"
            "/tsg quiet list 或 /tsg quiet clear"
        )
        if not args or args[0].lower() == "help":
            return usage
        action = args[0].lower()
        uid = args[1] if len(args) > 1 else ""
        if action in {"add", "del", "remove"}:
            if len(args) != 2 and not (action == "add" and len(args) == 3):
                return usage
            if not re.fullmatch(r"[0-9]+", uid):
                return "QQ 号须为纯数字。\n" + usage
        elif action not in {"list", "clear"} or len(args) != 1:
            return "未知子命令或参数有误。\n" + usage

        async with self._state_lock:
            now = time.time()
            if action == "add":
                until = None
                duration = "永久"
                if len(args) == 3:
                    if not re.fullmatch(r"[0-9]+", args[2]):
                        return "分钟必须是正整数。"
                    try:
                        minutes = int(args[2])
                        if minutes <= 0:
                            return "分钟必须是正整数。"
                        until = now + minutes * 60
                    except (ValueError, OverflowError):
                        return "分钟数过大。"
                    duration = f"{minutes} 分钟"
                self._quiet_users[uid] = until
                reply = f"已将 {uid} 加入完全静默名单（{duration}）。"

            changed = self._prune_expired_locked(now) or action == "add"
            if action in {"del", "remove"}:
                if uid in self._quiet_users:
                    del self._quiet_users[uid]
                    reply = f"已将 {uid} 移出完全静默名单。"
                    changed = True
                else:
                    reply = f"{uid} 不在完全静默名单中。"
            elif action == "clear":
                reply = f"已清空完全静默名单，共 {len(self._quiet_users)} 人。"
                self._quiet_users.clear()
                changed = True
            elif action == "list":
                lines = []
                for uid, until in sorted(self._quiet_users.items()):
                    duration = "永久" if until is None else f"剩余约 {math.ceil((until - now) / 60)} 分钟"
                    lines.append(f"{uid} | {duration}")
                reply = "完全静默名单：\n" + "\n".join(lines) if lines else "完全静默名单为空。"
            if changed and not await self._persist_locked(now):
                reply += " 保存失败，本次更改仅在内存中生效。"
            return reply

    @Command(
        "topic_silence_guard",
        description="管理话题触发静默：/tsg list、/tsg unmute <QQ号>、/tsg quiet",
        pattern=r"(?P<tsg_command>^/tsg(?:\s+.*)?$)",
        permission="operator",
    )
    async def handle_tsg_command(self, stream_id: str = "", **kwargs: Any):
        matched_groups = kwargs.get("matched_groups")
        raw_command = ""
        if isinstance(matched_groups, dict):
            raw_command = str(matched_groups.get("tsg_command") or "").strip()
        if not raw_command:
            raw_command = str(kwargs.get("text") or "").strip()
        parts = raw_command.split()
        action = parts[1].lower() if len(parts) > 1 else "help"
        if action in {"help", "/tsg"}:
            reply = (
                "话题触发静默指令：\n"
                "/tsg list              查看当前静默\n"
                "/tsg unmute <QQ号>     解除该用户全部话题静默\n"
                "/tsg quiet             管理完全静默名单（add/del/remove/list/clear/help）"
            )
        elif action == "quiet":
            reply = await self._handle_quiet_command(parts[2:])
        elif action == "unmute":
            if len(parts) < 3 or not parts[2].strip().isdigit():
                reply = "用法：/tsg unmute <QQ号>"
            else:
                user_id = parts[2].strip()
                now = time.time()
                async with self._state_lock:
                    remove_keys = [
                        key for key, entry in self._silences.items()
                        if str(entry.get("user_id")) == user_id
                    ]
                    for key in remove_keys:
                        entry = self._silences.pop(key, None)
                        if entry is not None:
                            self._append_audit_locked(self._unmute_audit_entry(entry, now, "command"))
                    await self._persist_locked(now)
                reply = f"已解除 {user_id} 的 {len(remove_keys)} 条静默。"
        elif action == "list":
            now = time.time()
            async with self._state_lock:
                self._prune_expired_locked(now)
                lines = []
                for key, entry in sorted(self._silences.items()):
                    remaining = max(0, int(float(entry.get("until", 0.0)) - now))
                    lines.append(
                        f"{entry.get('user_id')} | {entry.get('scope')} | 剩余约 {remaining} 秒"
                    )
                await self._persist_locked(now)
            reply = "当前没有静默。" if not lines else "当前静默：\n" + "\n".join(lines[:50])
        else:
            reply = "未知子命令。\n请用 /tsg help 查看用法。"
        if stream_id:
            try:
                await self.ctx.send.text(reply, stream_id)
            except Exception:
                self.ctx.logger.exception("话题静默指令回复发送失败")
        return True, "话题静默指令已处理", False


def create_plugin() -> TopicSilenceGuard:
    """SDK 约定的插件工厂函数。"""
    return TopicSilenceGuard()
