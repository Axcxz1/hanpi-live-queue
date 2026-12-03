from __future__ import annotations

import asyncio
import inspect
import re
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Awaitable, Callable, Literal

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


def parse_queue_command(text: str) -> tuple[bool, str] | None:
    # 支持半角空格、Tab 与中文输入法全角空格(U+3000)；允许“排队”后带纯空白；
    # 刻意不接受无分隔符的“排队xxx”，避免“排队中 / 排队要等多久”等聊天弹幕误入队。
    if re.fullmatch(r"排队[ \t\u3000]*", text):
        return False, ""
    match = re.fullmatch(r"排队[ \t\u3000]+(\S[\s\S]*)", text)
    if match:
        return True, match.group(1).rstrip()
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


def ws_connect_kwargs(connect_fn=None) -> dict:
    """在支持 proxy 参数的 websockets 版本上显式禁用系统代理，与 httpx 保持一致。"""
    if connect_fn is None:
        import websockets
        connect_fn = websockets.connect
    try:
        params = inspect.signature(connect_fn).parameters
    except (TypeError, ValueError):
        return {}
    return {"proxy": None} if "proxy" in params else {}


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

    async def report_status(self, state: str, label: str, detail: str = "") -> None:
        if self.on_status is None:
            return
        await self.on_status({
            "state": state,
            "label": label,
            "detail": str(detail or "")[:160],
            "updated_at": int(time.time() * 1000),
        })

    @abstractmethod
    async def run(self) -> None:
        """运行到任务取消；网络操作不能进入队列事务。"""

