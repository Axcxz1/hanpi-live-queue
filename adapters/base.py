from __future__ import annotations

import asyncio
import inspect
import re
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Awaitable, Callable, Literal
from urllib.parse import urlsplit

MAX_MILLI = 9_000_000_000_000_000


def yuan_to_milli(value: str | int | float | Decimal) -> int:
    if isinstance(value, bool):
        raise ValueError("金额格式错误")
    text = str(value).strip()
    if not text:
        raise ValueError("金额格式错误")
    try:
        parsed = Decimal(text)
    except InvalidOperation as exc:
        raise ValueError("金额格式错误") from exc
    if not parsed.is_finite() or parsed < 0:
        raise ValueError("金额超出范围")
    _, digits, exp = parsed.as_tuple()
    if not isinstance(exp, int):
        raise ValueError("金额超出范围")
    scale = exp + 3
    if scale < 0:
        if any(digits[scale:]):
            raise ValueError("金额最多支持三位小数")
        int_digits = digits[:scale]
        milli = int("".join(str(d) for d in int_digits)) if int_digits else 0
    else:
        idx = 0
        while idx < len(digits) and digits[idx] == 0:
            idx += 1
        sig = digits[idx:]
        if not sig:
            milli = 0
        else:
            if len(sig) + scale > 16:
                raise ValueError("金额超出范围")
            milli = int("".join(str(d) for d in sig)) * (10 ** scale)
    if milli > MAX_MILLI:
        raise ValueError("金额超出范围")
    return milli


def format_yuan(milli: int) -> str:
    whole, fraction = divmod(milli, 1000)
    return f"{whole}.{fraction:03d}".rstrip("0").rstrip(".")


_NON_SERVER_SUFFIX_WORDS = (
    "舒服", "不服", "客服", "衣服", "说服", "信服", "佩服", "折服",
    "屈服", "口服", "驯服", "制服", "校服", "和服", "礼服", "军服",
    "便服", "汉服", "西服", "征服", "收服", "降服", "顺服", "心服",
    "臣服", "慑服", "敬服", "拜服", "归服", "报服", "工服", "队服",
    "正服", "泳服", "睡服", "戏服",
    "开服", "关服", "停服", "炸服", "合服", "换服", "转服", "滚服",
    "卡服", "进服", "修服",
)
_SERVER_PREFIX_RE = re.compile(
    r"排队([A-Za-z0-9\u4e00-\u9fff]{1,6}服)(?:[ \t\u3000]+(\S[\s\S]*)|[ \t\u3000]*)?"
)


def parse_queue_command(text: str) -> tuple[bool, str] | None:
    # 支持半角空格、Tab 与中文输入法全角空格(U+3000)；允许“排队”后带纯空白；
    # 对“排队*服”（如“排队b服”“排队官服 123”）做防呆，同时排除日常误触词与非队首聊天。
    if re.fullmatch(r"排队[ \t\u3000]*", text):
        return False, ""
    match = re.fullmatch(r"排队[ \t\u3000]+(\S[\s\S]*)", text)
    if match:
        return True, match.group(1).rstrip()
    server_match = _SERVER_PREFIX_RE.fullmatch(text)
    if server_match:
        prefix = server_match.group(1)
        if not any(prefix.endswith(word) for word in _NON_SERVER_SUFFIX_WORDS):
            extra = server_match.group(2).rstrip() if server_match.group(2) else ""
            note = f"{prefix} {extra}" if extra else prefix
            return True, note
    return None


def parse_cancel_command(text: str) -> bool:
    # 仅匹配独立的“取消排队 / 退队”（允许末尾空白），避免误伤“怎么退队/取消排队吗”等聊天。
    return bool(re.fullmatch(r"(?:取消排队|退队)[ \t\u3000]*", text))


def parse_mod_command(text: str) -> tuple[str, str] | None:
    """解析房管/主播弹幕控制指令（精准匹配，避免日常聊天误触发）。"""
    clean = text.strip()
    if not clean:
        return None
    if clean in ("下一位", "完成", "开始下一位"):
        return "next", ""
    if clean == "暂停排队":
        return "pause", ""
    if clean == "恢复排队":
        return "resume", ""
    if clean in ("过号", "移入保留"):
        return "hold", ""
    for prefix, op in (
        ("过号", "hold"),
        ("移入保留", "hold"),
        ("恢复", "restore"),
        ("捞", "restore"),
        ("置顶", "top"),
        ("踢出", "delete"),
        ("移除", "delete"),
    ):
        match = re.fullmatch(rf"{prefix}[ \t\u3000]+(\S[\s\S]*)", clean)
        if match:
            return op, match.group(1).strip()
    return None


@dataclass(frozen=True)
class Event:
    kind: Literal["danmaku", "gift", "guard", "super_chat"]
    source: str
    event_id: str
    uid: str
    nickname: str
    text: str = ""
    guard_level: int = 0
    paid: bool = False
    amount_milli: int = 0
    fans_medal_level: int = 0
    fans_medal_wearing: bool = False
    gift_name: str = ""
    blind_gift_name: str = ""
    blind_output_milli: int | None = None
    is_moderator: bool = False

    def __post_init__(self):
        if self.kind not in ("danmaku", "gift", "guard", "super_chat"):
            raise ValueError("未知事件类型")
        for name, limit in (("source", 256), ("event_id", 256), ("uid", 256)):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or len(value) > limit:
                raise ValueError(f"{name} 无效")
            if name == "uid":
                object.__setattr__(self, "uid", value.strip())
        if not isinstance(self.nickname, str) or len(self.nickname) > 128:
            raise ValueError("昵称最多 128 字符")
        if not isinstance(self.text, str) or len(self.text) > 4096:
            raise ValueError("弹幕最多 4096 字符")
        if type(self.amount_milli) is not int or not 0 <= self.amount_milli <= MAX_MILLI:
            raise ValueError("金额必须是有效 milli 整数")
        if type(self.paid) is not bool or type(self.guard_level) is not int:
            raise ValueError("paid/guard_level 类型错误")
        if not 0 <= self.guard_level <= 3:
            raise ValueError("guard_level 必须为 0 至 3")
        if type(self.fans_medal_level) is not int or self.fans_medal_level < 0:
            raise ValueError("fans_medal_level 必须是非负整数")
        if type(self.fans_medal_wearing) is not bool:
            raise ValueError("fans_medal_wearing 必须是布尔值")
        if type(self.is_moderator) is not bool:
            raise ValueError("is_moderator 必须是布尔值")
        for gfield in ("gift_name", "blind_gift_name"):
            gval = getattr(self, gfield)
            if not isinstance(gval, str) or len(gval) > 128:
                raise ValueError(f"{gfield} 最多 128 字符")
        if self.blind_output_milli is not None:
            if type(self.blind_output_milli) is not int or not 0 <= self.blind_output_milli <= MAX_MILLI:
                raise ValueError("blind_output_milli 必须是有效 milli 整数")


EventSink = Callable[[Event], Awaitable[dict]]
StatusSink = Callable[[dict], Awaitable[None]]


_TRUSTED_WSS_SUFFIXES = ("bilibili.com", "biligame.com", "biliapi.net", "hdslb.com")


def is_safe_wss_url(url: str) -> bool:
    """校验服务端下发的 WSS 长连接地址合法且归属受信任的 B 站域名。"""
    raw = str(url or "").strip()
    if not raw or any(ch.isspace() or ord(ch) < 32 for ch in raw):
        return False
    try:
        parts = urlsplit(raw)
        port = parts.port
    except ValueError:
        return False
    host = (parts.hostname or "").lower()
    trusted_host = bool(host) and any(
        host == suffix or host.endswith("." + suffix) for suffix in _TRUSTED_WSS_SUFFIXES
    )
    return (
        parts.scheme == "wss"
        and trusted_host
        and not parts.username
        and not parts.password
        and (port is None or 1 <= port <= 65535)
    )


def verify_wss_peer(ws, fallback_url: str) -> None:
    """在发送鉴权包前复核实际握手请求的主机头与 URI，防止重定向将凭据发往未受信任主机。"""
    if not isinstance(fallback_url, str) or not is_safe_wss_url(fallback_url):
        raise ValueError("服务端 WebSocket 目标不受信任")
    req = getattr(ws, "request", None)
    if req is not None:
        headers = getattr(req, "headers", None)
        if headers is not None:
            host_hdr = headers.get("Host")
            if host_hdr and not is_safe_wss_url(f"wss://{host_hdr}/"):
                raise ValueError("服务端 WebSocket 握手 Host 不受信任")
        req_uri = getattr(req, "uri", None)
        if req_uri is not None and (not isinstance(req_uri, str) or not is_safe_wss_url(req_uri)):
            raise ValueError("服务端 WebSocket 目标不受信任")
    legacy_headers = getattr(ws, "request_headers", None)
    if legacy_headers is not None:
        legacy_host = legacy_headers.get("Host")
        if legacy_host and not is_safe_wss_url(f"wss://{legacy_host}/"):
            raise ValueError("服务端 WebSocket 握手 Host 不受信任")
    actual_uri = getattr(ws, "uri", None)
    if actual_uri is not None and (not isinstance(actual_uri, str) or not is_safe_wss_url(actual_uri)):
        raise ValueError("服务端 WebSocket 目标不受信任")


def ws_connect_kwargs(connect_fn=None, url: str | None = None) -> dict:
    """在支持 proxy 的 websockets 上禁用系统代理；提供 url 时显式锁定 host/port 以阻断跨源重定向。"""
    if connect_fn is None:
        import websockets
        connect_fn = websockets.connect
    try:
        params = inspect.signature(connect_fn).parameters
    except (TypeError, ValueError):
        return {}
    kwargs = {}
    if "proxy" in params:
        kwargs["proxy"] = None
    if url and ("kwargs" in params or ("host" in params and "port" in params)):
        try:
            parts = urlsplit(url)
            port = parts.port or (443 if parts.scheme == "wss" else 80)
        except ValueError:
            parts = None
            port = 0
        if parts is not None and parts.hostname and 1 <= port <= 65535:
            kwargs["host"] = parts.hostname
            kwargs["port"] = port
    return kwargs


def describe_adapter_error(exc: Exception) -> str:
    """生成不含敏感凭据的接入错误摘要。"""
    status_code = getattr(getattr(exc, "response", None), "status_code", None)
    if isinstance(status_code, int):
        return f"HTTP {status_code}"
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
        return "连接或读取超时"
    if isinstance(exc, (RuntimeError, ValueError)):
        text = str(exc).strip()
        if text.startswith(("B站", "平台", "网页", "不支持")):
            return text[:120]
    return type(exc).__name__


class BaseAdapter(ABC):
    def __init__(self, sink: EventSink, on_status: StatusSink | None = None):
        self.sink = sink
        self.on_status = on_status
        self._last_state: str = "connecting"
        self._last_label: str = ""
        self._last_detail: str = ""
        self._health_note: str = ""

    async def _emit_status(self) -> None:
        if self.on_status is None:
            return
        await self.on_status({
            "state": self._last_state,
            "label": self._last_label,
            "detail": self._last_detail,
            "health_note": self._health_note,
            "updated_at": int(time.time() * 1000),
        })

    async def report_status(self, state: str, label: str, detail: str = "") -> None:
        self._last_state = str(state or "connecting")[:32]
        self._last_label = str(label or "")[:64]
        self._last_detail = str(detail or "")[:160]
        await self._emit_status()

    async def set_health(self, note: str) -> None:
        clean = str(note or "").strip()[:120]
        if clean == self._health_note:
            return
        prev = self._health_note
        self._health_note = clean
        try:
            await self._emit_status()
        except Exception:
            self._health_note = prev
            raise

    @abstractmethod
    async def run(self) -> None:
        """运行到任务取消；网络操作不能进入队列事务。"""

