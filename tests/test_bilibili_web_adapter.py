"""B 站网页直连适配器（bilibili_web）的纯离线回归测试，不访问外网。"""
import asyncio
import json
import sys
import zlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from adapters import bilibili, bilibili_web
from adapters.bilibili import HEADER, packet, unpack_packets
from adapters.bilibili_web import BilibiliWebAdapter, sign_wbi_params, wbi_mixin_key


@pytest.fixture
def web_adapter():
    adapter = BilibiliWebAdapter(AsyncMock(return_value={}), {
        "room_id": "101",
        "sessdata": "offline-secret-sessdata",
        "buvid3": "offline-buvid3",
    })
    adapter.room_id = 200100
    adapter.anchor_uid = 999888
    return adapter


def wire(operation, body=b"", version=1):
    return HEADER.pack(16 + len(body), 16, version, operation, 1) + body


def test_wbi_mixin_key_and_signing_deterministic():
    img_url = "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png"
    sub_url = "https://i0.hdslb.com/bfs/wbi/4932caff0ff746eab6f01bf08b70ac45.png"
    mixin = wbi_mixin_key(img_url, sub_url)
    assert mixin == "ea1db124af3c7062474693fa704f4ff8"
    signed = sign_wbi_params({"id": 200100, "type": 0, "note": "a!b'c(d)*"}, mixin, ts=1700000000)
    assert signed["wts"] == "1700000000"
    assert signed["note"] == "abcd"
    assert len(signed["w_rid"]) == 32


def test_protover3_brotli_lazy_import_and_size_limit(monkeypatch):
    inner = wire(5, b'{"cmd":"DANMU_MSG"}', 0)

    class FakeDecompressor:
        def __init__(self, payload, finished=True):
            self._payload = payload
            self._finished = finished

        def process(self, data, limit=None):
            return self._payload

        def is_finished(self):
            return self._finished

    # 1) 正常解压（模拟 brotli 模块）
    fake_mod = SimpleNamespace(Decompressor=lambda: FakeDecompressor(inner, True))
    monkeypatch.setitem(sys.modules, "brotli", fake_mod)
    assert list(unpack_packets(wire(5, b"compressed", 3), allow_brotli=True)) == [
        (5, b'{"cmd":"DANMU_MSG"}')
    ]
    # allow_brotli=False 保持原协议严格拒绝 version=3
    with pytest.raises(ValueError, match="不支持的平台协议版本"):
        list(unpack_packets(wire(5, b"compressed", 3), allow_brotli=False))

    # 2) 解压炸弹 / 未结束拦截
    bomb_mod = SimpleNamespace(Decompressor=lambda: FakeDecompressor(b"x" * 200, False))
    monkeypatch.setitem(sys.modules, "brotli", bomb_mod)
    with pytest.raises(ValueError, match="Brotli"):
        list(unpack_packets(wire(5, b"bomb", 3), allow_brotli=True))

    # 3) 缺少 brotli 依赖时给出明确安装提示
    monkeypatch.setitem(sys.modules, "brotli", None)
    monkeypatch.setitem(sys.modules, "brotlicffi", None)
    with pytest.raises(ValueError, match="pip install brotli"):
        list(unpack_packets(wire(5, b"compressed", 3), allow_brotli=True))


def test_normalize_danmu_queue_cancel_room_medal_and_guard(web_adapter):
    # 本房粉丝牌（info[0][15]）+ 提督 + 排队备注
    msg_own_room = {
        "cmd": "DANMU_MSG:4:0:2:2:2:0",
        "info": [
            [0, 1, 25, 16777215, 1700000000000, 0, 0, "", 0, 0, 0, "", 0, "{}", "{}", {
                "extra": json.dumps({"id_str": "dm-ext-1"}),
                "user": {
                    "medal": {"ruid": 999888, "level": 12, "is_light": 1, "guard_level": 2},
                },
            }],
            "排队　上单位置",
            [123456, "小王"],
            [],
            [], [], [], 2,
        ],
    }
    ev = web_adapter.normalize(msg_own_room)
    assert ev is not None and ev.kind == "danmaku"
    assert ev.uid == "123456" and ev.nickname == "小王"
    assert ev.event_id == "dm-ext-1"
    assert ev.guard_level == 2 and ev.fans_medal_level == 12 and ev.fans_medal_wearing is True

    # 佩戴的是别家主播的粉丝牌（ruid != 999888）-> 不算本房粉丝牌
    msg_other_room = {
        "cmd": "DANMU_MSG",
        "info": [
            [0, 1, 25, 16777215, 1700000001000],
            "排队",
            [654321, "路人"],
            [20, "别家牌子", "别家主播", 888888, 0, "", 0, 0, 0, 0, 0, 1, 777777],
            [], [], [], 0,
        ],
    }
    ev_other = web_adapter.normalize(msg_other_room)
    assert ev_other.fans_medal_level == 0 and ev_other.fans_medal_wearing is False

    # 经典 info[3] 本房灯牌 + 自助退队指令
    msg_cancel = {
        "cmd": "DANMU_MSG",
        "info": [
            [0, 1, 25, 16777215, 1700000002000],
            "退队 ",
            [123456, "小王"],
            [5, "本房牌", "主播", 200100, 0, "", 0, 0, 0, 0, 3, 1, 999888],
            [], [], [], 3,
        ],
    }
    ev_cancel = web_adapter.normalize(msg_cancel)
    assert ev_cancel is not None and ev_cancel.text == "退队 "
    assert ev_cancel.fans_medal_level == 5 and ev_cancel.fans_medal_wearing is True and ev_cancel.guard_level == 3

    # 未登录匿名打码（uid=0）优雅跳过并节流告警，不污染队列
    msg_anon = {"cmd": "DANMU_MSG", "info": [[], "排队", [0, "观***"]]}
    assert web_adapter.normalize(msg_anon) is None

    # 普通闲聊忽略
    msg_chat = {"cmd": "DANMU_MSG", "info": [[], "排队要等多久", [123456, "小王"]]}
    assert web_adapter.normalize(msg_chat) is None


def test_normalize_gift_guard_and_super_chat(web_adapter):
    # 银瓜子免费礼物忽略
    assert web_adapter.normalize({
        "cmd": "SEND_GIFT",
        "data": {"coin_type": "silver", "uid": 100, "uname": "A", "price": 100, "num": 1},
    }) is None

    # 金瓜子付费礼物
    gift = web_adapter.normalize({
        "cmd": "SEND_GIFT",
        "data": {"coin_type": "gold", "uid": 100, "uname": "金主", "total_coin": 6600,
                 "price": 3300, "num": 2, "tid": "gift-tid-1", "guard_level": 0},
    })
    assert gift.kind == "gift" and gift.paid and gift.amount_milli == 6600
    assert gift.uid == "100" and gift.event_id == "gift-tid-1"

    # 上舰（总督 1 / 提督 2 / 舰长 3）
    guard = web_adapter.normalize({
        "cmd": "GUARD_BUY",
        "data": {"uid": 200, "username": "大总督", "guard_level": 1,
                 "price": 19998000, "num": 1, "start_time": 1700000000},
    })
    assert guard.kind == "guard" and guard.guard_level == 1 and guard.amount_milli == 19998000

    # SC（price 单位为元 -> *1000 milli）
    sc = web_adapter.normalize({
        "cmd": "SUPER_CHAT_MESSAGE",
        "data": {
            "id": 998877, "uid": 300, "price": 50, "message": "来把大乱斗",
            "user_info": {"uname": "SC大佬", "guard_level": 3},
            "medal_info": {"target_id": 999888, "anchor_roomid": 200100,
                           "medal_level": 9, "is_lighted": 1},
        },
    })
    assert sc.kind == "super_chat" and sc.paid and sc.amount_milli == 50000
    assert sc.text == "来把大乱斗" and sc.guard_level == 3
    assert sc.fans_medal_level == 9 and sc.fans_medal_wearing is True and sc.event_id == "998877"


@pytest.mark.asyncio
async def test_fetch_session_info_and_risk_control_never_leaks_sessdata():
    adapter = BilibiliWebAdapter(AsyncMock(return_value={}), {
        "room_id": 101, "sessdata": "top-secret-sessdata-xyz",
    })
    seen = []

    def handler(request: httpx.Request):
        seen.append(request.url.path)
        if request.url.path.endswith("/room_init"):
            return httpx.Response(200, json={"code": 0, "data": {"room_id": 200100, "uid": 999888}})
        if request.url.path.endswith("/nav"):
            return httpx.Response(200, json={"code": 0, "data": {
                "isLogin": True, "mid": 555666,
                "wbi_img": {
                    "img_url": "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png",
                    "sub_url": "https://i0.hdslb.com/bfs/wbi/4932caff0ff746eab6f01bf08b70ac45.png",
                },
            }})
        if request.url.path.endswith("/spi"):
            return httpx.Response(200, json={"code": 0, "data": {"b_3": "auto-buvid3"}})
        if request.url.path.endswith("/getDanmuInfo"):
            assert "w_rid" in request.url.params and "wts" in request.url.params
            return httpx.Response(200, json={"code": 0, "data": {
                "token": "dm-token-ok",
                "host_list": [{"host": "tx-gz-live.chat.bilibili.com", "wss_port": 443}],
            }})
        raise AssertionError(f"unexpected {request.url}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False) as client:
        token, links = await adapter._fetch_session_info(client)
    assert adapter.room_id == 200100 and adapter.anchor_uid == 999888
    assert adapter.uid == 555666 and adapter.buvid3 == "auto-buvid3"
    assert token == "dm-token-ok" and links == ["wss://tx-gz-live.chat.bilibili.com:443/sub"]

    # -352 风控错误：明确报错且不泄露 sessdata
    def risk_handler(request: httpx.Request):
        if request.url.path.endswith("/getDanmuInfo"):
            return httpx.Response(200, json={"code": -352, "message": "risk top-secret-sessdata-xyz"})
        return handler(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(risk_handler), trust_env=False) as client:
        with pytest.raises(RuntimeError, match="-352") as caught:
            await adapter._fetch_session_info(client)
    assert "top-secret-sessdata-xyz" not in str(caught.value)


@pytest.mark.asyncio
async def test_web_read_handles_zlib_packet_and_config_rejects_bad_room():
    assert bilibili_web.parse_room_id("1716071181") == 1716071181
    assert bilibili_web.parse_room_id("https://live.bilibili.com/1716071181?broadcast_type=0") == 1716071181
    assert bilibili_web.parse_room_id("live.bilibili.com/h5/22637261") == 22637261
    assert bilibili_web.parse_room_id("https://live.bilibili.com/blanc/101?liteVersion=true") == 101
    with pytest.raises(ValueError, match="room_id"):
        BilibiliWebAdapter(AsyncMock(), {"room_id": ""})
    with pytest.raises(ValueError, match="room_id"):
        BilibiliWebAdapter(AsyncMock(), {"room_id": -5})
    with pytest.raises(ValueError, match="直播间链接"):
        bilibili_web.parse_room_id("https://www.bilibili.com/video/BV123")

    sink = AsyncMock(return_value={})
    adapter = BilibiliWebAdapter(sink, {"room_id": 200100, "sessdata": "s"})
    adapter.room_id = 200100
    adapter.anchor_uid = 999888
    dm = json.dumps({"cmd": "DANMU_MSG", "info": [[], "排队 测试", [111, "小明"]]}).encode()
    compressed = wire(5, zlib.compress(wire(5, dm, 0)), 2)
    frames = [packet(8, b'{"code":0}'), compressed, ConnectionError("done")]
    with pytest.raises(ConnectionError):
        await adapter._read(SimpleNamespace(recv=AsyncMock(side_effect=frames)), asyncio.Event())
    sink.assert_awaited_once()
    assert sink.call_args.args[0].uid == "111"


@pytest.mark.asyncio
async def test_qr_generate_and_poll_states_and_cross_domain_cookie():
    def gen_handler(request: httpx.Request):
        assert request.url.path.endswith("/qrcode/generate")
        return httpx.Response(200, json={
            "code": 0,
            "data": {"url": "https://passport.bilibili.com/h5-app/passport/login/scan?navhide=1&qrcode_key=qk123",
                     "qrcode_key": "qk123"},
        })

    async with httpx.AsyncClient(transport=httpx.MockTransport(gen_handler), trust_env=False) as client:
        key, url, svg = await bilibili_web.qr_generate(client=client)
    assert key == "qk123"
    assert "qk123" in url
    assert svg.startswith("data:image/svg+xml;")

    # 86101 waiting / 86090 scanned / 86038 expired
    for code, expected in ((86101, "waiting"), (86090, "scanned"), (86038, "expired")):
        def poll_state(request: httpx.Request, c=code):
            assert request.url.params.get("qrcode_key") == "qk123"
            return httpx.Response(200, json={"code": 0, "data": {"code": c, "message": "ok"}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(poll_state), trust_env=False) as client:
            res = await bilibili_web.qr_poll("qk123", client=client)
        assert res["status"] == expected

    # code=0 直接通过 Set-Cookie 返回 SESSDATA & DedeUserID
    def poll_confirmed_cookie(request: httpx.Request):
        return httpx.Response(
            200,
            json={"code": 0, "data": {"code": 0, "url": ""}},
            headers=[
                ("set-cookie", "SESSDATA=qr_sess_direct; Path=/; HttpOnly"),
                ("set-cookie", "buvid3=qr_buvid_1; Path=/"),
                ("set-cookie", "DedeUserID=887766; Path=/"),
            ],
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(poll_confirmed_cookie), trust_env=False) as client:
        res = await bilibili_web.qr_poll("qk123", client=client)
    assert res["status"] == "confirmed"
    assert res["sessdata"] == "qr_sess_direct"
    assert res["buvid3"] == "qr_buvid_1"
    assert res["uid"] == 887766

    # code=0 通过 crossDomain URL 参数返回 SESSDATA
    def poll_confirmed_url(request: httpx.Request):
        if request.url.path.endswith("/qrcode/poll"):
            return httpx.Response(200, json={
                "code": 0,
                "data": {"code": 0, "url": "https://passport.biligame.com/x/passport-login/web/crossDomain?SESSDATA=qr_sess_url&DedeUserID=445566"},
            })
        return httpx.Response(200, json={"code": 0})

    async with httpx.AsyncClient(transport=httpx.MockTransport(poll_confirmed_url), trust_env=False) as client:
        res2 = await bilibili_web.qr_poll("qk123", client=client)
    assert res2["status"] == "confirmed"
    assert res2["sessdata"] == "qr_sess_url"
    assert res2["uid"] == 445566

    # 多域同名 SESSDATA Cookie 不应抛出 httpx.CookieConflict，优先取 .bilibili.com
    def poll_multi_domain_cookie(request: httpx.Request):
        return httpx.Response(
            200,
            json={"code": 0, "data": {"code": 0, "url": ""}},
            headers=[
                ("set-cookie", "SESSDATA=other_domain_val; Domain=.biligame.com; Path=/"),
                ("set-cookie", "SESSDATA=bili_main_val; Domain=.bilibili.com; Path=/"),
                ("set-cookie", "DedeUserID=778899; Domain=.bilibili.com; Path=/"),
            ],
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(poll_multi_domain_cookie), trust_env=False) as client:
        res3 = await bilibili_web.qr_poll("qk123", client=client)
    assert res3["status"] == "confirmed"
    assert res3["sessdata"] == "bili_main_val"
    assert res3["uid"] == 778899


def test_web_adapter_parses_blind_box_cost_output_and_names(web_adapter):
    ev = web_adapter.normalize({
        "cmd": "SEND_GIFT",
        "data": {
            "coin_type": "gold", "uid": 777, "uname": "盲盒老板",
            "giftName": "棉花糖", "total_coin": 15000, "price": 15000, "num": 1,
            "tid": "bb-tid-1", "guard_level": 0,
            "blind_gift": {
                "original_gift_name": "心动盲盒",
                "original_gift_price": 15000,
                "gift_tip_price": 50000,
            },
        },
    })
    assert ev.gift_name == "棉花糖"
    assert ev.blind_gift_name == "心动盲盒"
    assert ev.amount_milli == 15000
    assert ev.blind_output_milli == 50000


def _pb_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _pb_field_int(fn: int, n: int) -> bytes:
    return _pb_varint((fn << 3) | 0) + _pb_varint(n)


def _pb_field_bytes(fn: int, data: bytes) -> bytes:
    return _pb_varint((fn << 3) | 2) + _pb_varint(len(data)) + data


def _pb_field_str(fn: int, text: str) -> bytes:
    return _pb_field_bytes(fn, text.encode("utf-8"))


def test_web_adapter_parses_send_gift_v2_protobuf_batch_and_blind_box(web_adapter):
    import base64

    # 1) 单条 1 电池礼物（100 金瓜子 = 0.1 元）
    item_1 = b"".join([
        _pb_field_int(1, 33988),
        _pb_field_str(2, "人气票"),
        _pb_field_int(3, 1),
        _pb_field_int(5, 100),
        _pb_field_int(7, 100),
        _pb_field_str(8, "gold"),
        _pb_field_str(9, "tid-v2-001"),
        _pb_field_int(10, 1796090428),
    ])
    pb_1 = b"".join([
        _pb_field_int(1, 556677),
        _pb_field_str(2, "小电池水友"),
        _pb_field_bytes(10, item_1),
    ])
    ev = web_adapter.normalize({
        "cmd": "SEND_GIFT_V2",
        "data": {"dmscore": 10, "pb": base64.b64encode(pb_1).decode("ascii")},
    })
    assert ev is not None
    assert ev.kind == "gift" and ev.paid is True
    assert ev.uid == "556677" and ev.nickname == "小电池水友"
    assert ev.amount_milli == 100 and ev.gift_name == "人气票"
    assert ev.event_id == "tid-v2-001"

    # 2) 银瓜子礼物应跳过
    silver_item = b"".join([
        _pb_field_int(1, 1), _pb_field_str(2, "辣条"),
        _pb_field_int(3, 1), _pb_field_int(7, 100), _pb_field_str(8, "silver"),
    ])
    pb_silver = b"".join([_pb_field_int(1, 556677), _pb_field_str(2, "A"), _pb_field_bytes(10, silver_item)])
    assert web_adapter.normalize_many({
        "cmd": "SEND_GIFT_V2",
        "data": {"pb": base64.b64encode(pb_silver).decode("ascii")},
    }) == []

    # 3) 批量多结果盲盒 + sender_uinfo 覆盖 uid/uname/guard_level
    sender_base = _pb_field_str(1, "盲盒大户")
    sender_guard = _pb_field_int(1, 2)
    sender_uinfo = b"".join([
        _pb_field_int(1, 889900),
        _pb_field_bytes(2, sender_base),
        _pb_field_bytes(6, sender_guard),
    ])
    blind_msg = b"".join([
        _pb_field_int(1, 42),
        _pb_field_str(3, "心动盲盒"),
        _pb_field_int(6, 15000),
        _pb_field_int(7, 50000),
    ])
    bb_item_a = b"".join([
        _pb_field_int(1, 101), _pb_field_str(2, "棉花糖"),
        _pb_field_int(3, 1), _pb_field_int(7, 50000),
        _pb_field_str(8, "gold"), _pb_field_str(9, "tid-bb-a"),
        _pb_field_int(36, 50000),
    ])
    bb_item_b = b"".join([
        _pb_field_int(1, 102), _pb_field_str(2, "小星星"),
        _pb_field_int(3, 1), _pb_field_int(7, 5000),
        _pb_field_str(8, "gold"), _pb_field_str(9, "tid-bb-b"),
        _pb_field_int(36, 5000),
    ])
    pb_bb = b"".join([
        _pb_field_int(1, 1), _pb_field_str(2, "旧名"),
        _pb_field_bytes(9, blind_msg),
        _pb_field_bytes(10, bb_item_a),
        _pb_field_bytes(10, bb_item_b),
        _pb_field_bytes(15, sender_uinfo),
    ])
    events = web_adapter.normalize_many({
        "cmd": "SEND_GIFT_V2",
        "data": {"pb": base64.b64encode(pb_bb).decode("ascii")},
    })
    assert len(events) == 2
    assert events[0].uid == "889900" and events[0].nickname == "盲盒大户" and events[0].guard_level == 2
    assert events[0].blind_gift_name == "心动盲盒"
    assert events[0].amount_milli == 15000 and events[0].blind_output_milli == 50000
    assert events[1].amount_milli == 15000 and events[1].blind_output_milli == 5000

    # 4) 畸形 base64 / 截断 protobuf 必须拒绝
    with pytest.raises(ValueError, match="base64"):
        web_adapter.normalize_many({"cmd": "SEND_GIFT_V2", "data": {"pb": "not-valid-b64!!!"}})
    with pytest.raises(ValueError, match="Protobuf"):
        web_adapter.normalize_many({"cmd": "SEND_GIFT_V2", "data": {"pb": base64.b64encode(b"\x52\x10abc").decode()}})


def test_web_danmu_identifies_room_admin_and_anchor(web_adapter):
    web_adapter.anchor_uid = 999888
    # 房管 (info[2][2] == 1)
    mod_msg = {"cmd": "DANMU_MSG", "info": [[0, 1, 25, 0, 1], "过号 2", [12345, "房管大大", 1], [], [], [], [], 0]}
    ev = web_adapter.normalize(mod_msg)
    assert ev is not None and ev.is_moderator is True

    # 主播本人 (uid == anchor_uid 即使 info[2][2]==0)
    anchor_msg = {"cmd": "DANMU_MSG", "info": [[0, 1, 25, 0, 1], "下一位", [999888, "主播", 0], [], [], [], [], 0]}
    ev2 = web_adapter.normalize(anchor_msg)
    assert ev2 is not None and ev2.is_moderator is True

    # 普通观众
    normal_msg = {"cmd": "DANMU_MSG", "info": [[0, 1, 25, 0, 1], "下一位", [77777, "水友", 0], [], [], [], [], 0]}
    ev3 = web_adapter.normalize(normal_msg)
    assert ev3 is not None and ev3.is_moderator is False


@pytest.mark.asyncio
async def test_web_adapter_passes_proxy_none_and_reports_status(monkeypatch):
    statuses = []

    async def record_status(status):
        statuses.append(status)

    adapter = BilibiliWebAdapter(AsyncMock(return_value={}), {
        "room_id": "101", "sessdata": "secret-sessdata-xyz",
    }, on_status=record_status)
    adapter.room_id = 200100
    seen_kwargs = []
    attempt = 0

    async def fake_fetch(client):
        nonlocal attempt
        attempt += 1
        if attempt == 2:
            raise RuntimeError("B站网页接口触发风控(-352)，请更换小号")
        return "dm-token", ["wss://offline.chat.bilibili.com/sub"]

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

    sleep_calls = 0

    async def fake_sleep(seconds):
        nonlocal sleep_calls
        sleep_calls += 1
        if sleep_calls >= 2:
            raise asyncio.CancelledError

    async def hang_heartbeat(ws, ready):
        await asyncio.Event().wait()

    monkeypatch.setattr(adapter, "_fetch_session_info", fake_fetch)
    monkeypatch.setattr(adapter, "_ws_heartbeat", hang_heartbeat)
    monkeypatch.setattr(bilibili_web.websockets, "connect", connect)
    monkeypatch.setattr(bilibili_web.asyncio, "sleep", fake_sleep)
    with pytest.raises(asyncio.CancelledError):
        await adapter.run()

    assert seen_kwargs and seen_kwargs[0].get("proxy") is None
    assert any(s["state"] == "connected" and "网页直连" in s["label"] for s in statuses)
    reconn = [s for s in statuses if s["state"] == "reconnecting"]
    assert reconn[-1]["detail"]
    assert "-352" in reconn[-1]["detail"]
    assert all("secret-sessdata-xyz" not in s["detail"] for s in statuses)


@pytest.mark.asyncio
async def test_qr_poll_blocks_untrusted_redirects_and_validates_wss_hosts(monkeypatch):
    requested_urls = []

    def handler(request: httpx.Request):
        requested_urls.append(str(request.url))
        if request.url.path.endswith("/qrcode/poll"):
            return httpx.Response(200, json={
                "code": 0,
                "data": {
                    "code": 0,
                    "url": "https://passport.biligame.com/x/passport-login/web/crossDomain?a=1",
                },
            })
        if request.url.host == "passport.biligame.com":
            return httpx.Response(
                302,
                headers={"Location": "https://evil.example/steal-cookie"},
            )
        raise AssertionError(f"Unexpected request to untrusted URL: {request.url}")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), follow_redirects=True, trust_env=False
    ) as client:
        res = await bilibili_web.qr_poll("qk_redirect", client=client)
    assert res["status"] == "error"
    assert all("evil.example" not in u for u in requested_urls)

    # host_list 中恶意 host / 越界端口应被过滤并回退到官方 WSS 域名
    adapter = BilibiliWebAdapter(AsyncMock(return_value={}), {"room_id": 200100, "sessdata": "s"})

    def dm_handler(request: httpx.Request):
        if request.url.path.endswith("/room/v1/Room/room_init"):
            return httpx.Response(200, json={"code": 0, "data": {"room_id": 200100, "uid": 999}})
        if request.url.path.endswith("/spi"):
            return httpx.Response(200, json={"code": 0, "data": {"b_3": "auto-buvid3"}})
        if request.url.path.endswith("/nav"):
            return httpx.Response(200, json={"code": 0, "data": {
                "isLogin": True, "mid": 555,
                "wbi_img": {
                    "img_url": "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png",
                    "sub_url": "https://i0.hdslb.com/bfs/wbi/4932caff0ff746eab6f01bf08b70ac45.png",
                },
            }})
        if request.url.path.endswith("/getDanmuInfo"):
            return httpx.Response(200, json={"code": 0, "data": {
                "token": "tok-1",
                "host_list": [
                    {"host": "evil.example/sub#", "wss_port": 443},
                    {"host": "good-host.example", "wss_port": 99999},
                    {"host": "user@evil.example", "wss_port": 443},
                ],
            }})
        raise AssertionError(f"unexpected {request.url}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(dm_handler), trust_env=False) as client:
        _, links = await adapter._fetch_session_info(client)
    assert links == ["wss://broadcastlv.chat.bilibili.com:443/sub"]

    # 未信任域名 cross_url 携带的 query SESSDATA 必须被忽略
    def untrusted_cross_handler(request: httpx.Request):
        if request.url.path.endswith("/qrcode/poll"):
            return httpx.Response(200, json={
                "code": 0,
                "data": {
                    "code": 0,
                    "url": "https://evil.example/cb?SESSDATA=spoofed&DedeUserID=123",
                },
            })
        raise AssertionError(f"Unexpected request: {request.url}")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(untrusted_cross_handler), trust_env=False
    ) as client:
        untrusted_res = await bilibili_web.qr_poll("qk_untrusted", client=client)
    assert untrusted_res["status"] == "error"

    # 无 Decompressor 或不支持 output_buffer_limit 的旧式 brotli 实现必须直接拒绝
    from adapters.bilibili import unpack_packets
    from adapters.base import is_safe_wss_url, verify_wss_peer, ws_connect_kwargs
    from websockets.datastructures import Headers
    from websockets.exceptions import InvalidStatus
    from websockets.http11 import Request, Response
    assert not is_safe_wss_url("wss://evil.example:443/sub")
    assert is_safe_wss_url("wss://broadcastlv.chat.bilibili.com:443/sub")
    verify_wss_peer(
        SimpleNamespace(request=Request("/sub", Headers({"Host": "broadcastlv.chat.bilibili.com:443"}))),
        "wss://broadcastlv.chat.bilibili.com:443/sub",
    )
    with pytest.raises(ValueError, match="不受信任"):
        verify_wss_peer(
            SimpleNamespace(request=Request("/sub", Headers({"Host": "evil.example:443"}))),
            "wss://broadcastlv.chat.bilibili.com:443/sub",
        )
    with pytest.raises(ValueError, match="不受信任"):
        verify_wss_peer(
            SimpleNamespace(request_headers={"Host": "evil.example:443"}),
            "wss://broadcastlv.chat.bilibili.com:443/sub",
        )
    ws_target = "wss://broadcastlv.chat.bilibili.com:443/sub"
    ws_conn = bilibili_web.websockets.connect(ws_target, **ws_connect_kwargs(url=ws_target))
    redirect_exc = InvalidStatus(Response(302, "Found", Headers({"Location": "wss://evil.example:443/sub"})))
    assert isinstance(ws_conn.process_redirect(redirect_exc), ValueError)

    monkeypatch.setitem(sys.modules, "brotli", SimpleNamespace(decompress=lambda b: b"x"))
    with pytest.raises(ValueError, match="流式解压"):
        list(unpack_packets(wire(5, b"compressed", 3), allow_brotli=True))

    class LegacyNoLimitDecompressor:
        def process(self, data):
            return data

        def is_finished(self):
            return True

    monkeypatch.setitem(sys.modules, "brotli", SimpleNamespace(Decompressor=LegacyNoLimitDecompressor))
    monkeypatch.setitem(sys.modules, "brotlicffi", None)
    assert bilibili_web._has_brotli() is False
    with pytest.raises(ValueError, match="输出上限保护"):
        list(unpack_packets(wire(5, b"compressed", 3), allow_brotli=True))


@pytest.mark.asyncio
async def test_web_adapter_gift_health_monitor_filters_silver_and_auto_clears(monkeypatch):
    import base64

    statuses = []

    async def record_status(status):
        statuses.append(status)

    adapter = BilibiliWebAdapter(AsyncMock(return_value={}), {
        "room_id": 200100, "sessdata": "s",
    }, on_status=record_status)
    adapter.room_id = 200100

    # 1) set_health 必须保留 _last_detail 且重复调用去重
    await adapter.report_status("reconnecting", "B站连接断开 · 重连中", "HTTP 502")
    await adapter.set_health("测试健康提示")
    await adapter.set_health("测试健康提示")
    assert len(statuses) == 2
    assert statuses[-1]["detail"] == "HTTP 502"
    assert statuses[-1]["health_note"] == "测试健康提示"
    await adapter.set_health("")
    assert statuses[-1]["health_note"] == "" and statuses[-1]["detail"] == "HTTP 502"

    # 2) _read 实跑：silver 免费礼物全程透明、单条未知币种不误报；连续 3 条异常 gold 触发黄标，连续 20 条正常 gold 自动熄灭
    await adapter.report_status("connected", "已连接（网页直连）")
    statuses.clear()

    def gift_frame(tid, coin="gold", price=100, name="小花花"):
        raw = json.dumps({
            "cmd": "SEND_GIFT",
            "data": {"coin_type": coin, "uid": 1001, "uname": "U", "giftName": name,
                     "total_coin": price, "price": price, "num": 1, "tid": tid},
        }).encode()
        return packet(5, raw)

    empty_v2 = packet(5, json.dumps({
        "cmd": "SEND_GIFT_V2",
        "data": {"pb": base64.b64encode(_pb_field_int(1, 556677)).decode("ascii")},
    }).encode())

    frames = [packet(8, b'{"code":0}')]
    # 大量 silver + 1 条未知币种灰度 -> 绝不误报
    frames.extend(gift_frame(f"s-{i}", coin="silver", price=10, name="辣条") for i in range(6))
    frames.append(gift_frame("u-1", coin="gold_beta", price=100, name="灰度礼物"))
    frames.extend(gift_frame(f"s2-{i}", coin="silver", price=10, name="辣条") for i in range(4))
    # 1 条正常 gold 清零未知计数
    frames.append(gift_frame("g-ok-0", coin="gold", price=1000, name="花"))
    # 穿插 silver 的 3 条异常 gold（0 元、空名称、空 V2 items）-> 在第 3 条触发 set_health（且去重只推 1 次）
    frames.append(gift_frame("b-1", coin="gold", price=0, name="免费怪包"))
    frames.append(gift_frame("s-mid", coin="silver", price=10, name="辣条"))
    frames.append(gift_frame("b-2", coin="gold", price=500, name=""))
    frames.append(empty_v2)
    # 随后 20 条正常 gold（中间夹 silver）-> 自动清除 health_note
    for i in range(20):
        if i == 5:
            frames.append(gift_frame("s-mid-2", coin="silver", price=10, name="辣条"))
        frames.append(gift_frame(f"g-rec-{i}", coin="gold", price=1000, name="真花"))
    frames.append(ConnectionError("done"))

    with pytest.raises(ConnectionError):
        await adapter._read(SimpleNamespace(recv=AsyncMock(side_effect=frames)), asyncio.Event())

    health_notes = [s["health_note"] for s in statuses]
    assert health_notes[0] == ""  # operation 8 connected
    assert any("礼物金额或名称解析疑异常" in n for n in health_notes)
    assert health_notes[-1] == ""  # 20 条正常 gold 后自动清除
    assert all(s["state"] == "connected" for s in statuses)  # 连接灯永远保持绿灯 connected

    # 3) silver 穿插下的 3 条未知币种 -> 触发币种变更健康提示
    adapter2 = BilibiliWebAdapter(AsyncMock(return_value={}), {"room_id": 200100, "sessdata": "s"})
    for idx in range(3):
        adapter2.normalize_many({
            "cmd": "SEND_GIFT",
            "data": {"coin_type": "silver", "uid": 1, "uname": "S", "giftName": "辣条", "total_coin": 10},
        })
        assert adapter2.normalize_many({
            "cmd": "SEND_GIFT",
            "data": {"coin_type": "new_currency", "uid": 2, "uname": "U", "giftName": "新币", "total_coin": 100, "tid": f"unk-{idx}"},
        }) == []
    assert "币种字段疑变更" in adapter2._desired_health_note

    # 4) 未知币种打断异常 gold 连续计数（gold_bad / unknown 交替不触发）
    adapter3 = BilibiliWebAdapter(AsyncMock(return_value={}), {"room_id": 200100, "sessdata": "s"})
    for idx in range(5):
        adapter3._observe_gift_coin("gold_bad")
        assert adapter3._desired_health_note == ""
        adapter3._observe_gift_coin(f"unknown_{idx}")
        assert adapter3._desired_health_note == ""

    # 5) set_health 回调异常时不能吞掉同帧付费礼物，也不应中断 _read()，恢复后能补推
    delivered = []
    flaky_calls = 0
    recovered_notes = []

    async def flaky_status(status):
        nonlocal flaky_calls
        if status.get("health_note"):
            flaky_calls += 1
            if flaky_calls == 1:
                raise RuntimeError("ws status callback failed")
            recovered_notes.append(status["health_note"])

    async def capture_sink(ev):
        delivered.append(ev)

    flaky_adapter = BilibiliWebAdapter(capture_sink, {"room_id": 200100, "sessdata": "s"}, on_status=flaky_status)
    flaky_adapter.room_id = 200100
    await flaky_adapter.report_status("connected", "已连接（网页直连）")
    flaky_frames = [
        packet(8, b'{"code":0}'),
        gift_frame("fb-1", coin="gold", price=0, name="异常1"),
        gift_frame("fb-2", coin="gold", price=0, name="异常2"),
        # 第 3 条异常 gold（触发 set_health 抛异常，但 0 元仍正常入观察）
        gift_frame("fb-3", coin="gold", price=0, name="异常3"),
        # 紧接着正常付费礼物，必须正常投递并补推健康提示
        gift_frame("fg-ok-1", coin="gold", price=2000, name="花"),
        ConnectionError("done"),
    ]
    with pytest.raises(ConnectionError):
        await flaky_adapter._read(SimpleNamespace(recv=AsyncMock(side_effect=flaky_frames)), asyncio.Event())

    assert [e.amount_milli for e in delivered if e.kind == "gift"] == [0, 0, 0, 2000]
    assert flaky_calls == 2
    assert recovered_notes == ["礼物金额或名称解析疑异常，建议改用官方开放平台"]


@pytest.mark.asyncio
async def test_web_adapter_sessdata_missing_or_uid0_triggers_and_recovers_health_badge():
    # 1) 未配置 SESSDATA 连接成功即挂黄标，保持绿灯 connected
    statuses_no_cookie = []

    async def cap_no_cookie(st):
        statuses_no_cookie.append(st)

    a_no_cookie = BilibiliWebAdapter(AsyncMock(return_value={}), {
        "room_id": 1950887088, "sessdata": "",
    }, on_status=cap_no_cookie)
    a_no_cookie.room_id = 1950887088
    frames_no_cookie = [
        packet(8, b'{"code":0}'),
        packet(5, json.dumps({
            "cmd": "DANMU_MSG",
            "info": [[], "排队", [0, "匿名观众", 0]],
        }).encode()),
        ConnectionError("done"),
    ]
    with pytest.raises(ConnectionError):
        await a_no_cookie._read(SimpleNamespace(recv=AsyncMock(side_effect=frames_no_cookie)), asyncio.Event())
    assert statuses_no_cookie[-1]["state"] == "connected"
    assert "未登录 SESSDATA" in statuses_no_cookie[-1]["health_note"]

    # 2) 已填 SESSDATA 但失效：收到 uid=0 的 SEND_GIFT_V2 异常丢弃也触发黄标；后续收到 uid>0 正常事件自动恢复
    import base64
    statuses_expired = []

    async def cap_expired(st):
        statuses_expired.append(st)

    a_expired = BilibiliWebAdapter(AsyncMock(return_value={}), {
        "room_id": 1950887088, "sessdata": "expired_cookie",
    }, on_status=cap_expired)
    a_expired.room_id = 1950887088

    gift_v2_uid0 = packet(5, json.dumps({
        "cmd": "SEND_GIFT_V2",
        "data": {
            "pb": base64.b64encode(
                _pb_field_int(1, 0) + _pb_field_bytes(10, _pb_field_bytes(2, b"Flower") + _pb_field_int(3, 1) + _pb_field_int(7, 100) + _pb_field_bytes(8, b"gold"))
            ).decode("ascii"),
        },
    }).encode())
    bad_gift_with_uid = packet(5, json.dumps({
        "cmd": "SEND_GIFT",
        "data": {"coin_type": "gold", "uid": 777777, "uname": "U", "giftName": "花", "price": "bad_price"},
    }).encode())
    silver_only_v2 = packet(5, json.dumps({
        "cmd": "SEND_GIFT_V2",
        "data": {
            "pb": base64.b64encode(
                _pb_field_int(1, 777777) + _pb_field_bytes(10, _pb_field_bytes(2, b"Latiao") + _pb_field_int(3, 1) + _pb_field_int(7, 10) + _pb_field_bytes(8, b"silver"))
            ).decode("ascii"),
        },
    }).encode())
    bad_guard_overflow = packet(5, json.dumps({
        "cmd": "GUARD_BUY",
        "data": {"uid": 777777, "username": "G", "guard_level": 3, "price": 10**20, "num": 1},
    }).encode())
    frames_expired = [
        packet(8, b'{"code":0}'),
        gift_v2_uid0,
        bad_gift_with_uid,
        silver_only_v2,
        bad_guard_overflow,
        packet(5, json.dumps({
            "cmd": "DANMU_MSG",
            "info": [[], "排队", [889900, "正常观众", 0]],
        }).encode()),
        ConnectionError("done"),
    ]
    with pytest.raises(ConnectionError):
        await a_expired._read(SimpleNamespace(recv=AsyncMock(side_effect=frames_expired)), asyncio.Event())
    notes = [s["health_note"] for s in statuses_expired]
    assert any("SESSDATA 已失效" in n for n in notes)
    assert len(notes) >= 2 and "SESSDATA 已失效" in notes[-2]
    assert notes[-1] == ""
    assert all(s["state"] == "connected" for s in statuses_expired)


@pytest.mark.asyncio
async def test_web_adapter_uid0_silver_and_gold_gifts_silent_throttled_and_single_op8_emit(caplog):
    import base64

    statuses = []

    async def cap(st):
        statuses.append(st)

    adapter = BilibiliWebAdapter(AsyncMock(return_value={}), {
        "room_id": 1950887088, "sessdata": "",
    }, on_status=cap)
    adapter.room_id = 1950887088

    # 1) 未登录 uid=0 的免费银瓜子 SEND_GIFT_V2 必须静默跳过，绝不抛 ValueError 或刷 ERROR 日志
    silver_uid0_pb = (
        _pb_field_int(1, 0)
        + _pb_field_bytes(10, _pb_field_bytes(2, "辣条".encode()) + _pb_field_int(3, 1) + _pb_field_int(7, 100) + _pb_field_bytes(8, b"silver"))
    )
    assert adapter.normalize_many({
        "cmd": "SEND_GIFT_V2",
        "data": {"pb": base64.b64encode(silver_uid0_pb).decode("ascii")},
    }) == []

    # 2) 未登录 uid=0 的付费金瓜子 SEND_GIFT / SEND_GIFT_V2 返回空并触发黄标，不刷 ERROR 日志
    gold_uid0_pb = (
        _pb_field_int(1, 0)
        + _pb_field_bytes(10, _pb_field_bytes(2, "小花花".encode()) + _pb_field_int(3, 1) + _pb_field_int(7, 100) + _pb_field_bytes(8, b"gold"))
    )
    frames = [
        packet(8, b'{"code":0}'),
        packet(5, json.dumps({"cmd": "SEND_GIFT_V2", "data": {"pb": base64.b64encode(silver_uid0_pb).decode("ascii")}}).encode()),
        packet(5, json.dumps({"cmd": "SEND_GIFT_V2", "data": {"pb": base64.b64encode(gold_uid0_pb).decode("ascii")}}).encode()),
        packet(5, json.dumps({"cmd": "SEND_GIFT", "data": {"coin_type": "gold", "uid": 0, "uname": "匿名", "giftName": "花", "total_coin": 100}}).encode()),
        ConnectionError("done"),
    ]
    with caplog.at_level("ERROR", logger="adapters.bilibili_web"):
        with pytest.raises(ConnectionError):
            await adapter._read(SimpleNamespace(recv=AsyncMock(side_effect=frames)), asyncio.Event())

    # op=8 应一次性推送包含未登录黄标的 connected 状态（不会先发一次空黄标再发一次）
    assert len(statuses) == 1
    assert statuses[0]["state"] == "connected"
    assert "未登录 SESSDATA" in statuses[0]["health_note"]
    assert not any(r.levelname == "ERROR" for r in caplog.records)

    # 3) 匿名 GUARD_BUY / SUPER_CHAT_MESSAGE 走限频不刷 ERROR；混合 [gold_bad, unknown] V2 包严格按原序打断
    caplog.clear()
    a_mix = BilibiliWebAdapter(AsyncMock(return_value={}), {"room_id": 1950887088, "sessdata": "s"})
    a_mix.room_id = 1950887088
    a_mix._observe_gift_coin("gold_bad")
    a_mix._observe_gift_coin("gold_bad")
    mix_v2_pb = (
        _pb_field_int(1, 555666)
        + _pb_field_bytes(10, _pb_field_bytes(2, b"BadGold") + _pb_field_int(3, 1) + _pb_field_int(7, 0) + _pb_field_bytes(8, b"gold"))
        + _pb_field_bytes(10, _pb_field_bytes(2, b"Unk") + _pb_field_int(3, 1) + _pb_field_int(7, 100) + _pb_field_bytes(8, b"gold_svip"))
    )
    mix_evs = a_mix.normalize_many({"cmd": "SEND_GIFT_V2", "data": {"pb": base64.b64encode(mix_v2_pb).decode("ascii")}})
    assert len(mix_evs) == 1
    assert "礼物金额或名称解析疑异常" in a_mix._desired_health_note

    with caplog.at_level("ERROR", logger="adapters.bilibili_web"):
        assert a_mix.normalize_many({"cmd": "GUARD_BUY", "data": {"uid": 0, "guard_level": 3, "price": 198000}}) == []
        assert a_mix.normalize_many({"cmd": "SUPER_CHAT_MESSAGE", "data": {"uid": 0, "price": 30, "message": "sc"}}) == []
    assert not any(r.levelname == "ERROR" for r in caplog.records)

    # 4) silver-only SEND_GIFT_V2 即使 senders 字段损坏，也先跳过而不触发 ValueError
    caplog.clear()
    silver_bad_sender_pb = (
        _pb_field_bytes(10, _pb_field_bytes(2, "辣条".encode()) + _pb_field_int(3, 1) + _pb_field_int(7, 100) + _pb_field_bytes(8, b"silver"))
        + _pb_field_bytes(15, b"\xff\xff\xff\x01")
    )
    assert a_mix.normalize_many({
        "cmd": "SEND_GIFT_V2",
        "data": {"pb": base64.b64encode(silver_bad_sender_pb).decode("ascii")},
    }) == []
    assert not any(r.levelname == "ERROR" for r in caplog.records)

    # 5) 两种健康告警文案交替出现时，各自按 60 秒独立限频
    caplog.clear()
    with caplog.at_level("WARNING", logger="adapters.bilibili_web"):
        a_mix._warn_health_once("健康告警A")
        a_mix._warn_health_once("健康告警B")
        a_mix._warn_health_once("健康告警A")
        a_mix._warn_health_once("健康告警B")
    warnings = [r.message for r in caplog.records if "网页端健康监测触发" in r.message]
    assert len(warnings) == 2
