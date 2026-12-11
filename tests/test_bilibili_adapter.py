"""B 站协议和连接生命周期的离线回归测试，不访问外网。"""
import asyncio
import hashlib
import hmac
import json
import sys
import zlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from adapters import bilibili
from adapters.base import MAX_MILLI
from adapters.bilibili import HEADER, BilibiliOpenLiveAdapter, packet, unpack_packets

DM = "LIVE_OPEN_PLATFORM_DM"
GIFT = "LIVE_OPEN_PLATFORM_SEND_GIFT"
GUARD = "LIVE_OPEN_PLATFORM_GUARD"
SC = "LIVE_OPEN_PLATFORM_SUPER_CHAT"


@pytest.fixture
def adapter():
    return BilibiliOpenLiveAdapter(AsyncMock(return_value={}), {
        "app_id": 123, "access_key_id": "offline-key",
        "access_key_secret": "offline-secret", "identity_code": "offline-code",
    })


def message(command=DM):
    data = {"room_id": 100, "msg_id": "unique-event", "open_id": "viewer-open-id",
            "uname": "测试观众", "msg": "排队 游戏ID", "guard_level": 3,
            "fans_medal_level": 8, "fans_medal_wearing_status": True,
            "paid": True, "r_price": 2500, "gift_num": 2}
    if command == GUARD:
        data.update(user_info={"open_id": "captain-open-id", "uname": "新舰长"},
                    price=198000, guard_num=3, guard_level=3)
    elif command == SC:
        data.update(rmb=30, message="想玩一把打野", guard_level=2)
    return {"cmd": command, "data": data}


def wire(operation, body=b"", version=1):
    return HEADER.pack(16 + len(body), 16, version, operation, 1) + body


@pytest.mark.parametrize("version", [0, 1])
def test_raw_packet_roundtrip_and_concatenation(version):
    assert packet(2, b"{}") == HEADER.pack(18, 16, 1, 2, 1) + b"{}"
    frames = wire(5, b'{"cmd":"test"}', version) + wire(3, b"\0\0\0\x01", version)
    assert list(unpack_packets(frames)) == [(5, b'{"cmd":"test"}'), (3, b"\0\0\0\x01")]


def test_compressed_nested_packets():
    inner = wire(5, b"first", 0) + wire(3, b"ack", 1)
    nested = wire(5, zlib.compress(wire(5, zlib.compress(inner), 2)), 2)
    assert list(unpack_packets(nested)) == [(5, b"first"), (3, b"ack")]


@pytest.mark.parametrize("data,reason", [
    (b"\0" * 15, "包头不完整"),
    (HEADER.pack(17, 16, 1, 5, 1), "长度无效"),
    (HEADER.pack(16, 15, 1, 5, 1), "长度无效"),
    (HEADER.pack(16, 17, 1, 5, 1), "长度无效"),
    (HEADER.pack(bilibili.MAX_PACKET + 1, 16, 1, 5, 1), "长度无效"),
    (wire(5, b"not-zlib", 2), "压缩数据包无效"),
    (wire(5, zlib.compress(b"content")[:-1], 2), "压缩数据包无效"),
    (wire(5, zlib.compress(b"content") + b"trailing", 2), "压缩数据包无效"),
    (wire(5, b"unknown", 3), "协议版本"),
    (wire(5, b"unknown", 99), "协议版本"),
])
def test_malformed_packets_rejected(data, reason):
    with pytest.raises(ValueError, match=reason):
        list(unpack_packets(data))


def test_packet_size_and_decompressed_size_limits(monkeypatch):
    monkeypatch.setattr(bilibili, "MAX_PACKET", 128)
    with pytest.raises(ValueError, match="过大"):
        list(unpack_packets(b"x" * 129))
    with pytest.raises(ValueError, match="压缩数据包无效"):
        list(unpack_packets(wire(5, zlib.compress(b"x" * 129), 2)))


def test_excessive_compression_nesting_rejected():
    data = wire(5, b"leaf")
    for _ in range(5):
        data = wire(5, zlib.compress(data), 2)
    with pytest.raises(ValueError, match="嵌套过深"):
        list(unpack_packets(data))


@pytest.mark.asyncio
async def test_api_signature_headers_and_utf8_body(adapter, monkeypatch):
    monkeypatch.setattr(bilibili.time, "time", lambda: 1700000000)
    monkeypatch.setattr(bilibili.uuid, "uuid4", lambda: SimpleNamespace(hex="fixed-nonce"))
    calls = []

    def handler(request):
        calls.append(request)
        body = '{"code":"身份码","app_id":123}'.encode()
        assert request.method == "POST"
        assert str(request.url) == "https://live-open.biliapi.com/v2/app/start"
        assert request.content == body
        expected = {
            "x-bili-accesskeyid": "offline-key",
            "x-bili-content-md5": hashlib.md5(body).hexdigest(),
            "x-bili-signature-method": "HMAC-SHA256",
            "x-bili-signature-nonce": "fixed-nonce",
            "x-bili-signature-version": "1.0", "x-bili-timestamp": "1700000000",
        }
        for key, value in expected.items():
            assert request.headers[key] == value
        canonical = (
            "x-bili-accesskeyid:offline-key\n"
            f"x-bili-content-md5:{hashlib.md5(body).hexdigest()}\n"
            "x-bili-signature-method:HMAC-SHA256\n"
            "x-bili-signature-nonce:fixed-nonce\n"
            "x-bili-signature-version:1.0\n"
            "x-bili-timestamp:1700000000"
        )
        signature = hmac.new(b"offline-secret", canonical.encode(), hashlib.sha256).hexdigest()
        assert request.headers["Authorization"] == signature
        assert request.headers["Content-Type"] == "application/json"
        assert request.headers["Accept"] == "application/json"
        assert "offline-secret" not in str(request.headers)
        return httpx.Response(200, json={"code": 0, "data": {"game_id": "test-game"}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False) as client:
        result = await adapter._api(client, "/v2/app/start", {"code": "身份码", "app_id": 123})
    assert result == {"game_id": "test-game"} and len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [1, -400, 7001, "0", None])
async def test_api_error_codes_do_not_disclose_response(adapter, code):
    def handler(request):
        return httpx.Response(200, json={"code": code, "message": "private-identity-code"})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False) as client:
        with pytest.raises(RuntimeError, match="错误码") as caught:
            await adapter._api(client, "/v2/app/start", {})
    assert "private-identity-code" not in str(caught.value)


@pytest.mark.asyncio
async def test_api_http_failure(adapter):
    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(503)), trust_env=False) as client:
        with pytest.raises(httpx.HTTPStatusError):
            await adapter._api(client, "/v2/app/start", {})


def test_normalize_danmaku(adapter):
    result = adapter.normalize(message())
    assert result.kind == "danmaku" and result.uid == "viewer-open-id"
    assert result.event_id == "unique-event" and result.nickname == "测试观众"
    assert result.guard_level == 3 and result.text == "排队 游戏ID"
    assert result.source == f"bilibili:100:{DM}"
    assert result.amount_milli == 0 and not result.paid


def test_normalize_gift_and_guard_amounts(adapter):
    gift = adapter.normalize(message(GIFT))
    assert gift.kind == "gift" and gift.paid and gift.amount_milli == 5000
    guard = adapter.normalize(message(GUARD))
    assert guard.kind == "guard" and guard.paid and guard.amount_milli == 198000
    assert guard.uid == "captain-open-id"  # 不取外层用户，也不乘 guard_num=3。


@pytest.mark.parametrize("paid", [False, None, 0, 1, "true"])
def test_free_or_nonboolean_paid_gifts_ignored(adapter, paid):
    data = message(GIFT)
    data["data"]["paid"] = paid
    assert adapter.normalize(data) is None


@pytest.mark.parametrize("field", ["r_price", "gift_num"])
def test_gift_missing_actual_price_or_count_not_guessed(adapter, field):
    data = message(GIFT)
    del data["data"][field]
    data["data"]["price"] = 999999  # 不接受标价等替代字段。
    with pytest.raises(KeyError):
        adapter.normalize(data)


def test_guard_missing_total_price_not_guessed(adapter):
    data = message(GUARD)
    del data["data"]["price"]
    with pytest.raises(KeyError):
        adapter.normalize(data)


@pytest.mark.parametrize("command", [DM, GIFT, GUARD])
def test_room_filter_and_numeric_string_room_id(adapter, command):
    adapter.room_id = 100
    data = message(command)
    data["data"]["room_id"] = "100"
    assert adapter.normalize(data) is not None
    data["data"]["room_id"] = 200
    assert adapter.normalize(data) is None


@pytest.mark.parametrize("text", ["普通聊天", "排队中", "排队要等多久", " 排队", "我排队b服", "排队好舒服", "排队找客服"])
def test_chatter_and_unknown_commands_ignored(adapter, text):
    data = message()
    data["data"]["msg"] = text
    assert adapter.normalize(data) is None
    assert adapter.normalize({"cmd": "UNSUPPORTED"}) is None


@pytest.mark.parametrize("text", ["排队", "排队 ", "排队　", "排队　游戏ID", "排队b服", "排队官服 123", "取消排队", "退队", "退队　"])
def test_fullwidth_and_trailing_space_commands_accepted(adapter, text):
    data = message()
    data["data"]["msg"] = text
    result = adapter.normalize(data)
    assert result is not None and result.kind == "danmaku"
    assert result.fans_medal_level == 8 and result.fans_medal_wearing is True


def test_normalize_super_chat_and_guard_levels(adapter):
    sc = adapter.normalize(message(SC))
    assert sc.kind == "super_chat" and sc.paid and sc.amount_milli == 30000
    assert sc.text == "想玩一把打野" and sc.guard_level == 2
    assert sc.fans_medal_level == 8 and sc.fans_medal_wearing is True

    for gl in (1, 2, 3):
        raw = message(GUARD)
        raw["data"]["guard_level"] = gl
        ev = adapter.normalize(raw)
        assert ev.kind == "guard" and ev.guard_level == gl

    for bad_gl in (0, 4, True, "1"):
        raw = message(GUARD)
        raw["data"]["guard_level"] = bad_gl
        with pytest.raises((ValueError, TypeError)):
            adapter.normalize(raw)

    for field, val in (("rmb", -1), ("rmb", "30"), ("rmb", True), ("message", 123),
                       ("fans_medal_wearing_status", "true"), ("fans_medal_level", -1)):
        raw = message(SC)
        raw["data"][field] = val
        with pytest.raises((ValueError, TypeError)):
            adapter.normalize(raw)

    raw_missing_rmb = message(SC)
    del raw_missing_rmb["data"]["rmb"]
    with pytest.raises(KeyError):
        adapter.normalize(raw_missing_rmb)


@pytest.mark.parametrize("command,field,value", [
    (DM, "guard_level", True), (DM, "guard_level", -1), (DM, "guard_level", 4),
    (DM, "guard_level", "3"), (DM, "msg", 123), (DM, "uname", 123),
    (DM, "uname", "字" * 129), (DM, "msg", "排队 " + "字" * 4096),
    (DM, "open_id", ""), (DM, "open_id", None), (DM, "open_id", 123),
    (DM, "msg_id", " "), (DM, "msg_id", False), (DM, "msg_id", None),
    (DM, "room_id", True), (DM, "room_id", []), (DM, "room_id", -1),
    (DM, "room_id", 0), (DM, "room_id", "room"),
    (GIFT, "r_price", -1), (GIFT, "r_price", True), (GIFT, "r_price", "2500"),
    (GIFT, "gift_num", -1), (GIFT, "gift_num", 1.5), (GIFT, "gift_num", True),
    (GIFT, "r_price", MAX_MILLI),
    (GUARD, "price", -1), (GUARD, "price", False), (GUARD, "price", "198000"),
    (GUARD, "price", MAX_MILLI + 1), (GUARD, "user_info", []),
])
def test_normalize_invalid_fields_rejected(adapter, command, field, value):
    data = message(command)
    data["data"][field] = value
    with pytest.raises((ValueError, TypeError)):
        adapter.normalize(data)


@pytest.mark.parametrize("data", [[], {"cmd": DM}, {"cmd": DM, "data": []}])
def test_invalid_event_structure_rejected(adapter, data):
    with pytest.raises((KeyError, ValueError)):
        adapter.normalize(data)


@pytest.mark.asyncio
async def test_read_heartbeat_ack_does_not_authenticate_and_keeps_reading(adapter, monkeypatch):
    frames = iter([packet(3, b"\0\0\0\x01"), packet(8, b'{"code":0}'),
                   packet(3, b""), packet(5, json.dumps(message()).encode())])
    ready = asyncio.Event()
    count = 0
    async def receive():
        nonlocal count
        if count == 1:
            assert not ready.is_set()  # 首次 ACK 不能代替鉴权回包。
        if count >= 2:
            assert ready.is_set()
        count += 1
        try:
            return next(frames)
        except StopIteration:
            raise ConnectionError("test closed")
    ws = SimpleNamespace(recv=receive)
    real_wait = asyncio.wait_for
    deadlines = []
    async def timed_read(awaitable, timeout):
        deadlines.append(timeout)
        return await real_wait(awaitable, timeout)
    monkeypatch.setattr(bilibili.asyncio, "wait_for", timed_read)
    with pytest.raises(ConnectionError, match="test closed"):
        await adapter._read(ws, ready)
    assert count == 5 and deadlines == [60] * 5
    adapter.sink.assert_awaited_once()
    assert adapter.sink.call_args.args[0].kind == "danmaku"


@pytest.mark.asyncio
async def test_read_silent_socket_times_out_and_cancels_recv(adapter, monkeypatch):
    monkeypatch.setattr(bilibili, "WS_READ_TIMEOUT", .01)
    cancelled = asyncio.Event()
    async def receive():
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
    with pytest.raises(asyncio.TimeoutError):
        await adapter._read(SimpleNamespace(recv=receive), asyncio.Event())
    assert cancelled.is_set()
    adapter.sink.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("frame,error", [
    ("text frame", ValueError), (packet(8, b'{"code":-1}'), RuntimeError),
    (packet(5, b"{}"), RuntimeError),
])
async def test_read_protocol_and_auth_errors(adapter, frame, error):
    ws = SimpleNamespace(recv=AsyncMock(return_value=frame))
    with pytest.raises(error):
        await adapter._read(ws, asyncio.Event())
    adapter.sink.assert_not_awaited()


@pytest.mark.asyncio
async def test_read_skips_bad_events_then_delivers_valid_event(adapter, caplog):
    frames = [packet(8, b'{"code":0}'), packet(5, b"[]"),
              packet(5, b'{"cmd":"LIVE_OPEN_PLATFORM_SEND_GIFT","data":{}}'),
              packet(5, json.dumps(message(GIFT)).encode()), ConnectionError("closed")]
    with caplog.at_level("ERROR", logger="adapters.bilibili"):
        with pytest.raises(ConnectionError):
            await adapter._read(SimpleNamespace(recv=AsyncMock(side_effect=frames)), asyncio.Event())
    adapter.sink.assert_awaited_once()
    assert adapter.sink.call_args.args[0].amount_milli == 5000
    assert any("LIVE_OPEN_PLATFORM_SEND_GIFT" in r.getMessage() and "KeyError" in r.getMessage()
               for r in caplog.records)


@pytest.mark.asyncio
async def test_read_warns_on_consecutive_bad_events(adapter, caplog):
    bad = packet(5, b'{"cmd":"LIVE_OPEN_PLATFORM_SEND_GIFT","data":{"room_id":100,"paid":true}}')
    frames = [packet(8, b'{"code":0}')] + [bad] * 5 + [ConnectionError("closed")]
    with caplog.at_level("WARNING", logger="adapters.bilibili"):
        with pytest.raises(ConnectionError):
            await adapter._read(SimpleNamespace(recv=AsyncMock(side_effect=frames)), asyncio.Event())
    assert any("连续丢弃 5 条" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_read_cancellation_propagates(adapter):
    ws = SimpleNamespace(recv=AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        await adapter._read(ws, asyncio.Event())


@pytest.mark.asyncio
async def test_business_heartbeat_sends_operation_two_every_twenty_seconds(adapter, monkeypatch):
    ready = asyncio.Event()
    ready.set()
    ws = SimpleNamespace(send=AsyncMock())
    delays = []

    async def sleep(seconds):
        delays.append(seconds)
        if len(delays) == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(bilibili.asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await adapter._ws_heartbeat(ws, ready)
    assert delays == [20, 20]
    assert [list(unpack_packets(call.args[0])) for call in ws.send.await_args_list] == [
        [(2, b"{}")], [(2, b"{}")],
    ]


@pytest.mark.asyncio
async def test_timeout_reconnects_rotates_links_and_cleans_up_tasks(adapter, monkeypatch):
    monkeypatch.setattr(bilibili, "WS_READ_TIMEOUT", .01)
    connected_twice = asyncio.Event()
    connections, closed, sends, heartbeat_stops = [], [], [], []
    real_sleep = asyncio.sleep
    delays = []

    async def reconnect_delay(seconds):
        assert seconds == 3
        delays.append(seconds)
        await real_sleep(0)

    class Connection:
        async def __aenter__(self):
            if len(connections) == 2:
                connected_twice.set()
            return self
        async def __aexit__(self, *args):
            closed.append(self)
        async def send(self, data):
            sends.append(data)
        async def recv(self):
            await asyncio.Event().wait()

    def connect(url, **kwargs):
        assert kwargs["ping_interval"] is None
        assert kwargs["max_size"] == bilibili.MAX_PACKET
        connections.append(url)
        return Connection()

    original_heartbeat = adapter._ws_heartbeat
    async def heartbeat(ws, ready):
        try:
            await original_heartbeat(ws, ready)
        finally:
            heartbeat_stops.append(ws)

    monkeypatch.setattr(bilibili.websockets, "connect", connect)
    monkeypatch.setattr(bilibili.asyncio, "sleep", reconnect_delay)
    monkeypatch.setattr(adapter, "_ws_heartbeat", heartbeat)
    task = asyncio.create_task(adapter._websocket_loop({
        "wss_link": ["wss://offline.chat.bilibili.com/one", "wss://offline.chat.bilibili.com/two"],
        "auth_body": '{"key":"offline-auth"}',
    }))
    try:
        await asyncio.wait_for(connected_twice.wait(), timeout=1)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert connections[:2] == ["wss://offline.chat.bilibili.com/one", "wss://offline.chat.bilibili.com/two"]
    assert delays and len(closed) == len(connections) == len(heartbeat_stops)
    for data in sends:
        operation, body = list(unpack_packets(data))[0]
        assert operation == 7 and json.loads(body)["protover"] == 2


def test_open_live_dm_parses_is_admin_and_moderator_commands(adapter):
    admin_dm = message()
    admin_dm["data"].update({"msg": "过号", "is_admin": 1, "open_id": "mod-open-1"})
    ev = adapter.normalize(admin_dm)
    assert ev is not None and ev.kind == "danmaku"
    assert ev.is_moderator is True and ev.uid == "mod-open-1"

    normal_next = message()
    normal_next["data"].update({"msg": "下一位", "is_admin": 0, "open_id": "user-open-1"})
    ev2 = adapter.normalize(normal_next)
    assert ev2 is not None and ev2.is_moderator is False

    chat = message()
    chat["data"].update({"msg": "什么时候下一位呀", "is_admin": 1})
    assert adapter.normalize(chat) is None


def test_ws_connect_kwargs_detects_proxy_parameter():
    from adapters.base import ws_connect_kwargs

    def modern(uri, *, proxy=True):
        pass

    def legacy(uri, *, ping_interval=None):
        pass

    assert ws_connect_kwargs(modern) == {"proxy": None}
    assert ws_connect_kwargs(legacy) == {}
    assert ws_connect_kwargs() == {"proxy": None}


@pytest.mark.asyncio
async def test_open_live_ws_passes_proxy_none_and_reports_status(monkeypatch):
    statuses = []

    async def record_status(status):
        statuses.append(status)

    adapter = BilibiliOpenLiveAdapter(AsyncMock(return_value={}), {
        "app_id": 123, "access_key_id": "offline-key",
        "access_key_secret": "offline-secret", "identity_code": "secret-code-do-not-leak",
    }, on_status=record_status)

    seen_kwargs = []
    ready_seen = asyncio.Event()
    frames = iter([packet(8, b'{"code":0}'), ConnectionError("drop")])

    class FakeWS:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def send(self, data):
            pass

        async def recv(self):
            val = next(frames)
            if isinstance(val, Exception):
                raise val
            return val

    def connect(url, **kwargs):
        seen_kwargs.append(kwargs)
        return FakeWS()

    async def stop_sleep(seconds):
        ready_seen.set()
        raise asyncio.CancelledError

    async def hang_heartbeat(ws, ready):
        await asyncio.Event().wait()

    monkeypatch.setattr(adapter, "_ws_heartbeat", hang_heartbeat)
    monkeypatch.setattr(bilibili.websockets, "connect", connect)
    monkeypatch.setattr(bilibili.asyncio, "sleep", stop_sleep)
    with pytest.raises(asyncio.CancelledError):
        await adapter._websocket_loop({
            "wss_link": ["wss://offline.chat.bilibili.com/sub"],
            "auth_body": '{"key":"offline-auth"}',
        })

    assert seen_kwargs and seen_kwargs[0].get("proxy") is None
    states = [s["state"] for s in statuses]
    assert "connecting" in states
    assert "connected" in states
    assert "reconnecting" in states
    assert any("开放平台" in s["label"] for s in statuses if s["state"] == "connected")
    assert all("secret-code-do-not-leak" not in s["detail"] for s in statuses)


@pytest.mark.asyncio
async def test_open_live_run_failure_reports_reconnecting_with_sanitized_code(monkeypatch):
    statuses = []

    async def record_status(status):
        statuses.append(status)

    adapter = BilibiliOpenLiveAdapter(AsyncMock(return_value={}), {
        "app_id": 123, "access_key_id": "offline-key",
        "access_key_secret": "offline-secret", "identity_code": "secret-code-7007",
    }, on_status=record_status)

    async def fail_api(client, path, payload, *, timeout=None):
        raise RuntimeError("B站 API /v2/app/start 错误码 7007")

    async def stop_sleep(seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(adapter, "_api", fail_api)
    monkeypatch.setattr(bilibili.asyncio, "sleep", stop_sleep)
    with pytest.raises(asyncio.CancelledError):
        await adapter.run()

    reconn = [s for s in statuses if s["state"] == "reconnecting"]
    assert reconn and "7007" in reconn[-1]["detail"]
    assert "secret-code-7007" not in reconn[-1]["detail"]


@pytest.mark.parametrize("text", [
    "排队等开服", "排队炸服", "排队合服", "排队换服", "排队关服",
    "排队停服", "排队转服", "排队滚服", "排队卡服", "排队进服", "排队修服",
])
def test_parse_queue_command_ignores_gaming_server_verb_chat(text):
    from adapters.base import parse_queue_command

    assert parse_queue_command(text) is None
