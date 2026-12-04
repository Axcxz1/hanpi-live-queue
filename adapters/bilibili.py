from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import struct
import time
import uuid
import zlib

import httpx
import websockets

from adapters.base import (
    BaseAdapter, Event, describe_adapter_error, is_safe_wss_url,
    parse_cancel_command, parse_mod_command, parse_queue_command,
    verify_wss_peer, ws_connect_kwargs,
)

log = logging.getLogger(__name__)
HEADER = struct.Struct(">IHHII")
MAX_PACKET = 8 * 1024 * 1024
WS_READ_TIMEOUT = 60


def packet(operation: int, body: bytes) -> bytes:
    return HEADER.pack(16 + len(body), 16, 1, operation, 1) + body


def _decompress_brotli(body: bytes, max_size: int) -> bytes:
    try:
        import brotli
    except ImportError:
        try:
            import brotlicffi as brotli
        except ImportError as exc:
            raise ValueError(
                "收到 protover=3 (brotli) 数据包，请先安装依赖：pip install brotli"
            ) from exc
    if not hasattr(brotli, "Decompressor"):
        raise ValueError("当前 brotli 依赖不支持安全流式解压，请升级：pip install 'brotli>=1.1'")
    decompressor = brotli.Decompressor()
    try:
        decoded = decompressor.process(body, max_size + 1)
    except TypeError as exc:
        raise ValueError("当前 brotli 依赖不支持输出上限保护，请升级：pip install 'brotli>=1.2'") from exc
    except Exception as exc:
        raise ValueError("平台 Brotli 压缩数据包无效") from exc
    if len(decoded) > max_size or not decompressor.is_finished():
        raise ValueError("平台 Brotli 压缩数据包无效")
    return decoded


def unpack_packets(data: bytes, depth: int = 0, allow_brotli: bool = False):
    if depth > 4 or len(data) > MAX_PACKET:
        raise ValueError("平台数据包过大或嵌套过深")
    offset = 0
    while offset < len(data):
        if len(data) - offset < 16:
            raise ValueError("平台数据包头不完整")
        size, header_size, version, operation, _ = HEADER.unpack_from(data, offset)
        if not 16 <= header_size <= size <= MAX_PACKET or offset + size > len(data):
            raise ValueError("平台数据包长度无效")
        body = data[offset + header_size:offset + size]
        offset += size
        if version == 2:
            decoder = zlib.decompressobj()
            try:
                decoded = decoder.decompress(body, MAX_PACKET + 1)
            except zlib.error as exc:
                raise ValueError("平台压缩数据包无效") from exc
            if len(decoded) > MAX_PACKET or not decoder.eof or decoder.unused_data:
                raise ValueError("平台压缩数据包无效")
            yield from unpack_packets(decoded, depth + 1, allow_brotli=allow_brotli)
        elif version == 3 and allow_brotli:
            decoded = _decompress_brotli(body, MAX_PACKET)
            yield from unpack_packets(decoded, depth + 1, allow_brotli=allow_brotli)
        elif version in (0, 1):
            yield operation, body
        else:
            # 官方开放平台当前强制 protover=2 (zlib)；网页直连通过 allow_brotli=True 启用 protover=3。
            raise ValueError(f"不支持的平台协议版本：{version}")


class BilibiliOpenLiveAdapter(BaseAdapter):
    """开放平台身份码模式。凭据只留在后端，不是网页登录 Cookie 模式。"""

    def __init__(self, sink, config: dict, on_status=None):
        super().__init__(sink, on_status=on_status)
        for key in ("app_id", "access_key_id", "access_key_secret", "identity_code"):
            if not config.get(key):
                raise ValueError(f"bilibili.{key} 未配置")
        self.config = config
        self.app_id = int(config["app_id"])
        if self.app_id <= 0:
            raise ValueError("bilibili.app_id 必须是正整数")
        # GUARD.price 按本次事件总金瓜子金额处理，不再乘 guard_num。
        # 若应用获批版本的字段定义不同，应在这里显式适配，不能猜测套餐价格。
        self.room_id = None

    async def _api(self, client, path: str, payload: dict, *, timeout: float | None = None):
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode()
        headers = {
            "x-bili-accesskeyid": str(self.config["access_key_id"]),
            "x-bili-content-md5": hashlib.md5(body).hexdigest(),
            "x-bili-signature-method": "HMAC-SHA256",
            "x-bili-signature-nonce": uuid.uuid4().hex,
            "x-bili-signature-version": "1.0",
            "x-bili-timestamp": str(int(time.time())),
        }
        canonical = "\n".join(f"{key}:{headers[key]}" for key in sorted(headers))
        headers["Authorization"] = hmac.new(
            str(self.config["access_key_secret"]).encode(), canonical.encode(), hashlib.sha256
        ).hexdigest()
        headers["Content-Type"] = "application/json"
        headers["Accept"] = "application/json"
        kwargs = {"timeout": timeout} if timeout is not None else {}
        response = await client.post(
            f"https://live-open.biliapi.com{path}", content=body, headers=headers, **kwargs
        )
        response.raise_for_status()
        result = response.json()
        if result.get("code") != 0:
            # 不记录响应正文，避免将鉴权数据或身份码写进日志。
            raise RuntimeError(f"B站 API {path} 错误码 {result.get('code')}")
        return result.get("data") or {}

    @staticmethod
    def _integer(value, name: str) -> int:
        if type(value) is not int or value < 0:
            raise ValueError(f"平台字段 {name} 必须是非负整数")
        return value

    @staticmethod
    def _guard_level(value) -> int:
        if value is None:
            return 0
        if type(value) is not int or not 0 <= value <= 3:
            raise ValueError("平台字段 guard_level 必须为 0 至 3")
        return value

    def normalize(self, message: dict) -> Event | None:
        if not isinstance(message, dict):
            raise ValueError("平台事件必须是 JSON 对象")
        command = message.get("cmd", "")
        if command not in (
            "LIVE_OPEN_PLATFORM_DM", "LIVE_OPEN_PLATFORM_SEND_GIFT",
            "LIVE_OPEN_PLATFORM_GUARD", "LIVE_OPEN_PLATFORM_SUPER_CHAT",
        ):
            return None
        data = message["data"]
        if not isinstance(data, dict):
            raise ValueError("平台事件 data 必须是对象")
        if command == "LIVE_OPEN_PLATFORM_DM":
            msg = data.get("msg", "")
            if not isinstance(msg, str):
                raise ValueError("平台字段 msg 必须是字符串")
            if (
                parse_queue_command(msg) is None
                and not parse_cancel_command(msg)
                and parse_mod_command(msg) is None
            ):
                return None
        raw_room = data["room_id"]
        if not ((type(raw_room) is int and raw_room > 0) or
                (isinstance(raw_room, str) and raw_room.isascii() and raw_room.isdigit()
                 and int(raw_room) > 0)):
            raise ValueError("平台字段 room_id 必须是正整数或数字字符串")
        room_id = str(raw_room)
        if self.room_id is not None and room_id != str(self.room_id):
            return None
        user = data["user_info"] if command == "LIVE_OPEN_PLATFORM_GUARD" else data
        if not isinstance(user, dict):
            raise ValueError("平台事件 user_info 必须是对象")
        # 当前开放平台使用 open_id；不能与旧数字 UID 随意混用。
        uid = user.get("open_id")
        event_id = data.get("msg_id")
        if not isinstance(uid, str) or not isinstance(event_id, str):
            raise ValueError("平台 open_id / msg_id 必须是字符串")
        common = dict(
            source=f"bilibili:{room_id}:{command}", event_id=event_id,
            uid=uid, nickname=user.get("uname") or uid,
        )
        if command == "LIVE_OPEN_PLATFORM_DM":
            medal_level = self._integer(data.get("fans_medal_level", 0), "fans_medal_level")
            wearing = data.get("fans_medal_wearing_status", False)
            if type(wearing) is not bool:
                raise ValueError("平台字段 fans_medal_wearing_status 必须是布尔值")
            is_mod = data.get("is_admin") in (1, True)
            return Event(
                kind="danmaku", text=data["msg"],
                guard_level=self._guard_level(data.get("guard_level", 0)),
                fans_medal_level=medal_level, fans_medal_wearing=wearing,
                is_moderator=is_mod,
                **common,
            )
        if command == "LIVE_OPEN_PLATFORM_SEND_GIFT":
            if data.get("paid") is not True:
                return None
            # r_price 为实际单价（盲盒为实付盲盒单价），单位金瓜子；缺失时拒绝猜测。
            unit_price = self._integer(data["r_price"], "r_price")
            count = self._integer(data["gift_num"], "gift_num")
            raw_gname = data.get("gift_name", "")
            gift_name = raw_gname.strip()[:128] if isinstance(raw_gname, str) else ""
            blind = data.get("blind_gift") if isinstance(data.get("blind_gift"), dict) else None
            blind_gift_name = ""
            blind_output_milli = None
            if blind and blind.get("status") is True:
                orig_name = blind.get("original_gift_name")
                if isinstance(orig_name, str):
                    blind_gift_name = orig_name.strip()[:128]
                if "price" in data and type(data["price"]) is int and data["price"] >= 0:
                    blind_output_milli = data["price"] * count
            return Event(
                kind="gift", paid=True, amount_milli=unit_price * count,
                guard_level=self._guard_level(data.get("guard_level", 0)),
                gift_name=gift_name,
                blind_gift_name=blind_gift_name,
                blind_output_milli=blind_output_milli,
                **common,
            )
        if command == "LIVE_OPEN_PLATFORM_SUPER_CHAT":
            # SC 的 rmb 单位为整数元（1 元 = 1000 milli）。
            rmb = self._integer(data["rmb"], "rmb")
            sc_text = data.get("message", "")
            if not isinstance(sc_text, str):
                raise ValueError("平台字段 message 必须是字符串")
            medal_level = self._integer(data.get("fans_medal_level", 0), "fans_medal_level")
            wearing = data.get("fans_medal_wearing_status", False)
            if type(wearing) is not bool:
                raise ValueError("平台字段 fans_medal_wearing_status 必须是布尔值")
            return Event(
                kind="super_chat", paid=True, amount_milli=rmb * 1000,
                text=sc_text, guard_level=self._guard_level(data.get("guard_level", 0)),
                fans_medal_level=medal_level, fans_medal_wearing=wearing,
                **common,
            )
        guard_level = data.get("guard_level", 3)
        if type(guard_level) is not int or not 1 <= guard_level <= 3:
            raise ValueError("平台字段 guard_level 必须为 1 至 3")
        price = self._integer(data["price"], "price")
        return Event(kind="guard", paid=True, amount_milli=price, guard_level=guard_level, **common)

    async def _read(self, ws, ready: asyncio.Event):
        consecutive_bad = 0
        while True:
            # 20 秒业务心跳之外，最多等待三个周期的入站数据。
            # 等待 recv 的超时会传播给 _websocket_loop，关闭半开连接并重连。
            frame = await asyncio.wait_for(ws.recv(), timeout=WS_READ_TIMEOUT)
            if not isinstance(frame, bytes):
                raise ValueError("平台必须发送二进制帧")
            for operation, body in unpack_packets(frame):
                if operation == 8:
                    code = json.loads(body).get("code")
                    if code != 0:
                        raise RuntimeError(f"B站长连接鉴权失败（错误码 {code}）")
                    ready.set()
                    await self.report_status("connected", "已连接（官方开放平台）")
                elif operation == 3:
                    # 心跳回包也是有效入站帧，重新开始下一轮读超时；不视为鉴权成功。
                    continue
                elif operation == 5:
                    if not ready.is_set():
                        raise RuntimeError("收到未鉴权平台事件")
                    payload = None
                    try:
                        payload = json.loads(body)
                        event = self.normalize(payload)
                    except (KeyError, TypeError, ValueError) as exc:
                        consecutive_bad += 1
                        cmd = (
                            payload.get("cmd", "<unknown>")
                            if isinstance(payload, dict) else type(payload).__name__
                        )
                        reason = str(exc)[:120]
                        log.error(
                            "跳过字段无效的平台事件（cmd=%s，错误=%s: %s，连续第 %d 条），请检查获批接口版本与金额字段",
                            cmd, type(exc).__name__, reason, consecutive_bad,
                        )
                        if consecutive_bad in (5, 20) or (
                            consecutive_bad > 20 and consecutive_bad % 50 == 0
                        ):
                            log.warning(
                                "B站平台事件已连续丢弃 %d 条，请立即核对开放平台事件字段版本",
                                consecutive_bad,
                            )
                        continue
                    consecutive_bad = 0
                    if event is not None:
                        try:
                            await self.sink(event)
                        except Exception as exc:
                            log.warning("处理B站平台事件失败（%s: %s），已跳过单条事件",
                                        type(exc).__name__, str(exc)[:120])

    async def _ws_heartbeat(self, ws, ready):
        await asyncio.wait_for(ready.wait(), timeout=15)
        while True:
            await ws.send(packet(2, b"{}"))
            await asyncio.sleep(20)

    async def _websocket_loop(self, info):
        links = [u for u in (info.get("wss_link") or []) if isinstance(u, str) and is_safe_wss_url(u)]
        if not links:
            raise ValueError("平台未返回有效 WSS 地址")
        # 开放平台长连固定请求 protover=2 (zlib)，同时解包器已兼容 protover=3 (brotli)。
        auth = info["auth_body"]
        auth = json.loads(auth) if isinstance(auth, str) else dict(auth)
        auth["protover"] = 2
        index = 0
        while True:
            tasks = []
            try:
                await self.report_status("connecting", "正在连接 B 站...")
                target_url = links[index % len(links)]
                async with websockets.connect(
                    target_url, ping_interval=None,
                    open_timeout=15, close_timeout=5, max_size=MAX_PACKET,
                    **ws_connect_kwargs(url=target_url),
                ) as ws:
                    verify_wss_peer(ws, target_url)
                    await ws.send(packet(7, json.dumps(auth).encode()))
                    ready = asyncio.Event()
                    tasks = [asyncio.create_task(self._read(ws, ready)),
                             asyncio.create_task(self._ws_heartbeat(ws, ready))]
                    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                detail = describe_adapter_error(exc)
                log.warning("B站长连接中断，将重连（%s）", detail)
                await self.report_status("reconnecting", "B站连接断开 · 重连中", detail)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            index += 1
            await asyncio.sleep(3)

    async def _game_heartbeat(self, client, game_id):
        while True:
            await asyncio.sleep(20)
            await self._api(client, "/v2/app/heartbeat", {"game_id": game_id})

    async def run(self):
        async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
            while True:
                game_id, tasks = None, []
                try:
                    await self.report_status("connecting", "正在连接 B 站...")
                    data = await self._api(client, "/v2/app/start", {
                        "code": self.config["identity_code"], "app_id": self.app_id,
                    })
                    game_id = data["game_info"]["game_id"]
                    self.room_id = data["anchor_info"]["room_id"]
                    tasks = [asyncio.create_task(self._game_heartbeat(client, game_id)),
                             asyncio.create_task(self._websocket_loop(data["websocket_info"]))]
                    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    detail = describe_adapter_error(exc)
                    if isinstance(exc, (KeyError, RuntimeError, ValueError)):
                        log.warning("B站接入会话中断，将重建（%s: %s）",
                                    type(exc).__name__, str(exc)[:120])
                    else:
                        log.warning("B站接入会话中断，将重建（%s）", type(exc).__name__)
                    await self.report_status("reconnecting", "B站连接断开 · 重连中", detail)
                finally:
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    if game_id:
                        try:
                            await self._api(client, "/v2/app/end", {
                                "app_id": self.app_id, "game_id": game_id,
                            }, timeout=3.0)
                        except Exception:
                            log.warning("B站会话结束请求失败，等待平台心跳超时回收")
                await asyncio.sleep(3)
