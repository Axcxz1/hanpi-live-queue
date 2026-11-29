from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from urllib.parse import quote, urlencode

import httpx
import websockets

from adapters.base import BaseAdapter, Event, parse_cancel_command, parse_queue_command
from adapters.bilibili import MAX_PACKET, packet, unpack_packets

log = logging.getLogger(__name__)
WS_READ_TIMEOUT = 75
WS_HEARTBEAT_INTERVAL = 30
BACKOFF_STEPS = (5, 15, 30, 60)
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
MIXIN_KEY_ENC_TAB = (
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35,
    27, 43, 5, 49, 33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13,
    37, 48, 7, 16, 24, 55, 40, 61, 26, 17, 0, 1, 60, 51, 30, 4,
    22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11, 36, 20, 34, 44, 52,
)
_WBI_FILTER_CHARS = "!'()*"


def _has_brotli() -> bool:
    try:
        import brotli  # noqa: F401
        return True
    except ImportError:
        try:
            import brotlicffi  # noqa: F401
            return True
        except ImportError:
            return False


def wbi_mixin_key(img_url: str, sub_url: str) -> str:
    img_key = img_url.rsplit("/", 1)[-1].split(".")[0]
    sub_key = sub_url.rsplit("/", 1)[-1].split(".")[0]
    raw = img_key + sub_key
    return "".join(raw[i] for i in MIXIN_KEY_ENC_TAB if i < len(raw))[:32]


def sign_wbi_params(params: dict, mixin_key: str, ts: int | None = None) -> dict[str, str]:
    cleaned: dict[str, str] = {}
    for key, value in params.items():
        text = "".join(ch for ch in str(value) if ch not in _WBI_FILTER_CHARS)
        cleaned[str(key)] = text
    cleaned["wts"] = str(int(time.time()) if ts is None else int(ts))
    ordered = dict(sorted(cleaned.items()))
    query = urlencode(ordered, quote_via=lambda s, safe, encoding, errors: quote(s, safe=""))
    ordered["w_rid"] = hashlib.md5((query + mixin_key).encode("utf-8")).hexdigest()
    return ordered


def _extract_cookie(cookies, name: str) -> str:
    """安全遍历 cookie jar，避免多域同名 Cookie 触发 httpx.CookieConflict，优先取 .bilibili.com。"""
    jar = getattr(cookies, "jar", None)
    if jar is None:
        return ""
    fallback = ""
    for item in jar:
        if item.name != name or not item.value:
            continue
        domain = (item.domain or "").lower()
        if domain == "bilibili.com" or domain.endswith(".bilibili.com"):
            return str(item.value)
        if not fallback:
            fallback = str(item.value)
    return fallback


def _is_trusted_bili_url(url: str) -> bool:
    from urllib.parse import urlsplit
    parsed = urlsplit(url)
    host = (parsed.hostname or "").lower()
    return parsed.scheme == "https" and any(
        host == suffix or host.endswith("." + suffix)
        for suffix in ("bilibili.com", "biligame.com", "bigfun.cn", "bigfunapp.cn")
    )


async def qr_generate(client: httpx.AsyncClient | None = None) -> tuple[str, str, str]:
    """生成 B 站网页扫码登录二维码，返回 (qrcode_key, login_url, svg_data_uri)。"""
    import segno

    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://passport.bilibili.com",
        "Referer": "https://passport.bilibili.com/login",
    }
    own_client = client is None
    if own_client:
        client = httpx.AsyncClient(timeout=15, trust_env=False)
    try:
        resp = await client.get(
            "https://passport.bilibili.com/x/passport-login/web/qrcode/generate",
            headers=headers,
        )
        resp.raise_for_status()
        payload = resp.json()
        if payload.get("code") != 0:
            raise RuntimeError(f"获取 B 站登录二维码失败（错误码 {payload.get('code')}）")
        data = payload.get("data") or {}
        url = str(data.get("url") or "")
        key = str(data.get("qrcode_key") or "")
        if not url or not key:
            raise RuntimeError("B 站未返回有效的二维码链接或 key")
        svg_uri = segno.make(url).svg_data_uri(scale=6, border=2)
        return key, url, svg_uri
    finally:
        if own_client:
            await client.aclose()


async def qr_poll(qrcode_key: str, client: httpx.AsyncClient | None = None) -> dict:
    """轮询 B 站扫码登录状态；登录成功时返回 sessdata/buvid3/uid（仅限后端内部使用）。"""
    from urllib.parse import parse_qs, urlsplit

    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://passport.bilibili.com",
        "Referer": "https://passport.bilibili.com/login",
    }
    own_client = client is None
    if own_client:
        client = httpx.AsyncClient(timeout=15, follow_redirects=True, trust_env=False)
    try:
        resp = await client.get(
            "https://passport.bilibili.com/x/passport-login/web/qrcode/poll",
            params={"qrcode_key": qrcode_key}, headers=headers,
        )
        resp.raise_for_status()
        payload = resp.json()
        if payload.get("code") != 0:
            raise RuntimeError(f"查询扫码状态失败（错误码 {payload.get('code')}）")
        data = payload.get("data") or {}
        status_code = data.get("code")
        if status_code == 86101:
            return {"status": "waiting", "message": "请使用手机 B 站 App 扫码（建议小号）"}
        if status_code == 86090:
            return {"status": "scanned", "message": "已扫码，请在手机上点击确认登录"}
        if status_code == 86038:
            return {"status": "expired", "message": "二维码已过期，请点击刷新"}
        if status_code != 0:
            return {"status": "error", "message": f"扫码登录状态异常（{status_code}）"}

        sessdata = _extract_cookie(client.cookies, "SESSDATA") or _extract_cookie(resp.cookies, "SESSDATA")
        buvid3 = _extract_cookie(client.cookies, "buvid3") or _extract_cookie(resp.cookies, "buvid3")
        uid_str = _extract_cookie(client.cookies, "DedeUserID") or _extract_cookie(resp.cookies, "DedeUserID")

        cross_url = str(data.get("url") or "")
        if cross_url:
            qs = parse_qs(urlsplit(cross_url).query)
            if not sessdata and qs.get("SESSDATA"):
                sessdata = qs["SESSDATA"][0]
            if not uid_str and qs.get("DedeUserID"):
                uid_str = qs["DedeUserID"][0]
            if not sessdata and _is_trusted_bili_url(cross_url):
                r_cross = await client.get(cross_url, headers=headers)
                sessdata = _extract_cookie(client.cookies, "SESSDATA") or _extract_cookie(r_cross.cookies, "SESSDATA")
                if not buvid3:
                    buvid3 = _extract_cookie(client.cookies, "buvid3") or _extract_cookie(r_cross.cookies, "buvid3")
                if not uid_str:
                    uid_str = _extract_cookie(client.cookies, "DedeUserID") or _extract_cookie(r_cross.cookies, "DedeUserID")

        if not sessdata:
            return {"status": "error", "message": "扫码已确认，但未获取到 SESSDATA，请重试或手动粘贴"}
        uid = int(uid_str) if uid_str.isascii() and uid_str.isdigit() else 0
        return {
            "status": "confirmed",
            "message": "扫码登录成功！填好房间号后点保存即可生效",
            "sessdata": sessdata,
            "buvid3": buvid3,
            "uid": uid,
        }
    finally:
        if own_client:
            await client.aclose()


def parse_room_id(raw_room) -> int:
    """支持纯数字房间号（含短号）或 B 站直播间链接（如 live.bilibili.com/1716071181）。"""
    from urllib.parse import urlsplit

    if isinstance(raw_room, bool) or raw_room in (None, ""):
        raise ValueError("bilibili_web.room_id 未配置，请粘贴 B 站直播间链接或填写房间号")
    if isinstance(raw_room, int):
        if raw_room <= 0:
            raise ValueError("bilibili_web.room_id 必须是正整数")
        return raw_room
    if not isinstance(raw_room, str):
        raise ValueError("bilibili_web.room_id 必须是正整数或 B 站直播间链接")
    text = raw_room.strip()
    if not text:
        raise ValueError("bilibili_web.room_id 未配置，请粘贴 B 站直播间链接或填写房间号")
    if text.isascii() and text.isdigit():
        room_int = int(text)
        if room_int <= 0:
            raise ValueError("bilibili_web.room_id 必须是正整数")
        return room_int
    normalized = text if "://" in text else f"https://{text}"
    parsed = urlsplit(normalized)
    host = (parsed.hostname or "").lower()
    if host == "live.bilibili.com":
        parts = [seg for seg in parsed.path.split("/") if seg]
        if parts and parts[0].lower() in ("h5", "blanc"):
            parts = parts[1:]
        if parts and parts[0].isascii() and parts[0].isdigit():
            room_int = int(parts[0])
            if room_int > 0:
                return room_int
    raise ValueError("请输入有效的 B 站直播间链接（如 live.bilibili.com/房间号）或纯数字房间号")


class BilibiliWebAdapter(BaseAdapter):
    """免审网页端直连适配器（房间号 + 可选小号 Cookie）。

    仅用于个人快速试用/亲友体验；正式长期开播推荐使用官方开放平台 `bilibili` 适配器。
    Cookie 会持久化保存在本机 `config.json` 中用于只读连接，绝不写入日志，切勿分享 `config.json`。
    """

    def __init__(self, sink, config: dict):
        super().__init__(sink)
        self.short_room_id = parse_room_id(config.get("room_id"))
        self.room_id: int | None = None
        self.anchor_uid: int | None = None
        self.sessdata = str(config.get("sessdata") or "").strip()
        self.buvid3 = str(config.get("buvid3") or "").strip()
        raw_uid = str(config.get("uid") or "").strip()
        self.uid = int(raw_uid) if raw_uid.isascii() and raw_uid.isdigit() else 0
        self._anonymous_queue_count = 0
        self._anonymous_warning_at: float | None = None

    def _record_anonymous_queue(self) -> None:
        self._anonymous_queue_count += 1
        now = time.monotonic()
        if self._anonymous_warning_at is None or now - self._anonymous_warning_at >= 60:
            log.warning(
                "已跳过 %d 条匿名排队/退队弹幕(uid=0)，无法识别观众；请登录或刷新小号 SESSDATA"
                "（此类提示每分钟最多一次）", self._anonymous_queue_count,
            )
            self._anonymous_queue_count = 0
            self._anonymous_warning_at = now

    def _headers(self) -> dict[str, str]:
        ref_room = self.room_id or self.short_room_id
        return {
            "User-Agent": USER_AGENT,
            "Accept": "application/json, text/plain, */*",
            "Origin": "https://live.bilibili.com",
            "Referer": f"https://live.bilibili.com/{ref_room}",
        }

    def _cookies(self) -> dict[str, str]:
        cookies: dict[str, str] = {}
        if self.sessdata:
            cookies["SESSDATA"] = self.sessdata
        if self.buvid3:
            cookies["buvid3"] = self.buvid3
        return cookies

    @staticmethod
    def _integer(value, name: str) -> int:
        if type(value) is not int or value < 0:
            raise ValueError(f"网页事件字段 {name} 必须是非负整数")
        return value

    @staticmethod
    def _positive_uid(value, name: str = "uid") -> int:
        if type(value) is not int or value <= 0:
            raise ValueError(f"网页事件缺少有效数字 {name}（若未登录 SESSDATA，B站会打码匿名化）")
        return value

    @staticmethod
    def _stable_id(*parts) -> str:
        raw = "|".join(str(p) for p in parts).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:32]

    def _medal_belongs_to_room(self, ruid=None, target_id=None, medal_room_id=None) -> bool:
        if self.anchor_uid is None and self.room_id is None:
            return True
        if self.anchor_uid is not None and (ruid == self.anchor_uid or target_id == self.anchor_uid):
            return True
        if self.room_id is not None and medal_room_id == self.room_id:
            return True
        return False

    def _extract_danmu_meta(self, info: list) -> tuple[int, bool, int, str]:
        guard_level = 0
        if len(info) > 7 and type(info[7]) is int and 1 <= info[7] <= 3:
            guard_level = info[7]
        medal_level = 0
        medal_wearing = False
        event_id = ""

        meta = info[0] if info and isinstance(info[0], list) else []
        ext = meta[15] if len(meta) > 15 and isinstance(meta[15], dict) else None
        if ext:
            extra_raw = ext.get("extra")
            if isinstance(extra_raw, str) and extra_raw.startswith("{"):
                try:
                    extra_obj = json.loads(extra_raw)
                    if isinstance(extra_obj, dict) and extra_obj.get("id_str"):
                        event_id = str(extra_obj["id_str"])
                except ValueError:
                    pass
            user_ext = ext.get("user")
            if isinstance(user_ext, dict):
                medal = user_ext.get("medal")
                if isinstance(medal, dict):
                    if self._medal_belongs_to_room(
                        ruid=medal.get("ruid"),
                        target_id=medal.get("target_id"),
                    ):
                        lv = medal.get("level", 0)
                        if type(lv) is int and lv >= 0:
                            medal_level = lv
                        is_light = medal.get("is_light", medal.get("is_lighted", 0))
                        medal_wearing = bool(is_light) if medal_level > 0 else False
                        if guard_level == 0:
                            m_gl = medal.get("guard_level", 0)
                            if type(m_gl) is int and 1 <= m_gl <= 3:
                                guard_level = m_gl

        # 经典 info[3] 勋章数组回退：[level, name, up_name, room_id, ..., guard_level(10), is_lighted(11), ruid(12)]
        if medal_level == 0 and len(info) > 3 and isinstance(info[3], list) and len(info[3]) >= 4:
            m_arr = info[3]
            m_room = m_arr[3] if type(m_arr[3]) is int else None
            m_ruid = m_arr[12] if len(m_arr) > 12 and type(m_arr[12]) is int else None
            if self._medal_belongs_to_room(ruid=m_ruid, medal_room_id=m_room):
                if type(m_arr[0]) is int and m_arr[0] >= 0:
                    medal_level = m_arr[0]
                if medal_level > 0:
                    medal_wearing = bool(m_arr[11]) if len(m_arr) > 11 else True
                if guard_level == 0 and len(m_arr) > 10 and type(m_arr[10]) is int and 1 <= m_arr[10] <= 3:
                    guard_level = m_arr[10]

        return medal_level, medal_wearing, guard_level, event_id

    def normalize(self, message: dict) -> Event | None:
        if not isinstance(message, dict):
            raise ValueError("网页平台事件必须是 JSON 对象")
        cmd = message.get("cmd", "")
        if not isinstance(cmd, str):
            raise ValueError("网页平台事件 cmd 必须是字符串")
        base_cmd = cmd.split(":", 1)[0]
        room_tag = str(self.room_id or self.short_room_id)

        if base_cmd == "DANMU_MSG":
            info = message.get("info")
            if not isinstance(info, list) or len(info) < 3:
                raise ValueError("DANMU_MSG info 结构无效")
            text = info[1]
            if not isinstance(text, str):
                raise ValueError("DANMU_MSG 弹幕内容必须是字符串")
            if parse_queue_command(text) is None and not parse_cancel_command(text):
                return None
            user_arr = info[2] if isinstance(info[2], list) else []
            uid = user_arr[0] if len(user_arr) > 0 else None
            uname = user_arr[1] if len(user_arr) > 1 and isinstance(user_arr[1], str) else ""
            if type(uid) is int and uid == 0:
                self._record_anonymous_queue()
                return None
            uid_int = self._positive_uid(uid)
            medal_level, medal_wearing, guard_level, event_id = self._extract_danmu_meta(info)
            if not event_id:
                ts = info[0][4] if isinstance(info[0], list) and len(info[0]) > 4 else 0
                ct = info[9].get("ct", "") if len(info) > 9 and isinstance(info[9], dict) else ""
                event_id = self._stable_id(room_tag, "DM", uid_int, ts, ct, text)
            return Event(
                kind="danmaku",
                source=f"bilibili_web:{room_tag}:DANMU_MSG",
                event_id=event_id,
                uid=str(uid_int),
                nickname=uname or str(uid_int),
                text=text,
                guard_level=guard_level,
                fans_medal_level=medal_level,
                fans_medal_wearing=medal_wearing,
            )

        if base_cmd == "SEND_GIFT":
            data = message.get("data")
            if not isinstance(data, dict):
                raise ValueError("SEND_GIFT data 必须是对象")
            if data.get("coin_type") != "gold":
                return None
            uid_int = self._positive_uid(data.get("uid"))
            uname = data.get("uname") if isinstance(data.get("uname"), str) else ""
            if "total_coin" in data and data["total_coin"] is not None:
                amount = self._integer(data["total_coin"], "total_coin")
            else:
                unit = self._integer(data["price"], "price")
                count = self._integer(data["num"], "num")
                amount = unit * count
            raw_gname = data.get("giftName", "")
            gift_name = raw_gname.strip()[:128] if isinstance(raw_gname, str) else ""
            blind = data.get("blind_gift") if isinstance(data.get("blind_gift"), dict) else None
            blind_gift_name = ""
            blind_output_milli = None
            if blind:
                orig_name = blind.get("original_gift_name")
                if isinstance(orig_name, str):
                    blind_gift_name = orig_name.strip()[:128]
                orig_price = blind.get("original_gift_price")
                tip_price = blind.get("gift_tip_price")
                num_val = data.get("num", 1)
                if type(num_val) is int and num_val > 0:
                    if type(tip_price) is int and tip_price > 0:
                        blind_output_milli = tip_price * num_val
                    elif type(orig_price) is int and orig_price > 0:
                        blind_output_milli = amount
                    if type(orig_price) is int and orig_price > 0:
                        amount = orig_price * num_val
            gl = data.get("guard_level", 0)
            guard_level = gl if type(gl) is int and 0 <= gl <= 3 else 0
            tid = str(data.get("tid") or "").strip()
            event_id = tid or self._stable_id(
                room_tag, "GIFT", uid_int, data.get("timestamp", 0),
                data.get("giftId", 0), amount,
                data.get("rnd", ""), data.get("batch_combo_id", ""),
            )
            return Event(
                kind="gift",
                source=f"bilibili_web:{room_tag}:SEND_GIFT",
                event_id=event_id,
                uid=str(uid_int),
                nickname=uname or str(uid_int),
                paid=True,
                amount_milli=amount,
                guard_level=guard_level,
                gift_name=gift_name,
                blind_gift_name=blind_gift_name,
                blind_output_milli=blind_output_milli,
            )

        if base_cmd == "GUARD_BUY":
            data = message.get("data")
            if not isinstance(data, dict):
                raise ValueError("GUARD_BUY data 必须是对象")
            uid_int = self._positive_uid(data.get("uid"))
            uname = data.get("username") if isinstance(data.get("username"), str) else ""
            guard_level = data.get("guard_level")
            if type(guard_level) is not int or not 1 <= guard_level <= 3:
                raise ValueError("GUARD_BUY guard_level 必须为 1 至 3")
            price = self._integer(data["price"], "price")
            num = self._integer(data.get("num", 1), "num")
            if num <= 0:
                raise ValueError("GUARD_BUY num 必须为正整数")
            tid = str(data.get("tid") or "").strip()
            event_id = tid or self._stable_id(
                room_tag, "GUARD", uid_int, guard_level, data.get("start_time", 0), price, num
            )
            return Event(
                kind="guard",
                source=f"bilibili_web:{room_tag}:GUARD_BUY",
                event_id=event_id,
                uid=str(uid_int),
                nickname=uname or str(uid_int),
                paid=True,
                amount_milli=price * num,
                guard_level=guard_level,
            )

        if base_cmd == "SUPER_CHAT_MESSAGE":
            data = message.get("data")
            if not isinstance(data, dict):
                raise ValueError("SUPER_CHAT_MESSAGE data 必须是对象")
            uid_int = self._positive_uid(data.get("uid"))
            user_info = data.get("user_info") if isinstance(data.get("user_info"), dict) else {}
            uname = user_info.get("uname") if isinstance(user_info.get("uname"), str) else ""
            gl = user_info.get("guard_level", 0)
            guard_level = gl if type(gl) is int and 0 <= gl <= 3 else 0
            price_yuan = self._integer(data["price"], "price")
            sc_text = data.get("message", "")
            if not isinstance(sc_text, str):
                raise ValueError("SUPER_CHAT_MESSAGE message 必须是字符串")
            medal_level = 0
            medal_wearing = False
            medal_info = data.get("medal_info")
            if isinstance(medal_info, dict) and self._medal_belongs_to_room(
                ruid=medal_info.get("target_id"),
                medal_room_id=medal_info.get("anchor_roomid"),
            ):
                lv = medal_info.get("medal_level", 0)
                if type(lv) is int and lv >= 0:
                    medal_level = lv
                if medal_level > 0:
                    medal_wearing = bool(medal_info.get("is_lighted", 0))
            sc_id = str(data.get("id") or "").strip()
            event_id = sc_id or self._stable_id(
                room_tag, "SC", uid_int, data.get("ts", 0), price_yuan, sc_text
            )
            return Event(
                kind="super_chat",
                source=f"bilibili_web:{room_tag}:SUPER_CHAT_MESSAGE",
                event_id=event_id,
                uid=str(uid_int),
                nickname=uname or str(uid_int),
                text=sc_text,
                paid=True,
                amount_milli=price_yuan * 1000,
                guard_level=guard_level,
                fans_medal_level=medal_level,
                fans_medal_wearing=medal_wearing,
            )

        return None

    async def _fetch_session_info(self, client: httpx.AsyncClient) -> tuple[str, list[str]]:
        headers = self._headers()
        for key, value in self._cookies().items():
            client.cookies.set(key, value)

        # 1) 解析短号 -> 真实长房间号与主播 UID（用于校验本房粉丝灯牌）
        r_room = await client.get(
            "https://api.live.bilibili.com/room/v1/Room/room_init",
            params={"id": self.short_room_id}, headers=headers,
        )
        r_room.raise_for_status()
        j_room = r_room.json()
        if j_room.get("code") != 0:
            raise RuntimeError(f"B站 room_init 错误码 {j_room.get('code')}")
        room_data = j_room.get("data") or {}
        self.room_id = int(room_data["room_id"])
        self.anchor_uid = int(room_data["uid"])

        # 2) 拉取 WBI 密钥与当前登录态 UID
        headers = self._headers()
        r_nav = await client.get(
            "https://api.bilibili.com/x/web-interface/nav",
            headers=headers,
        )
        r_nav.raise_for_status()
        j_nav = r_nav.json()
        nav_data = j_nav.get("data") or {}
        wbi_img = nav_data.get("wbi_img") or {}
        img_url = wbi_img.get("img_url") or ""
        sub_url = wbi_img.get("sub_url") or ""
        if not img_url or not sub_url:
            raise RuntimeError("B站 nav 接口未返回 WBI 密钥")
        mixin_key = wbi_mixin_key(img_url, sub_url)
        if nav_data.get("isLogin") and nav_data.get("mid"):
            self.uid = int(nav_data["mid"])
        else:
            self.uid = 0
            if self.sessdata:
                log.warning("bilibili_web 的 SESSDATA 未处于有效登录态，请检查或刷新小号 Cookie")

        # 3) 补齐 buvid3（缺失时从公开 spi 接口获取）
        if not self.buvid3:
            try:
                r_spi = await client.get(
                    "https://api.bilibili.com/x/frontend/finger/spi",
                    headers=headers,
                )
                if r_spi.status_code == 200:
                    b3 = (r_spi.json().get("data") or {}).get("b_3")
                    if isinstance(b3, str) and b3:
                        self.buvid3 = b3
                        client.cookies.set("buvid3", b3)
            except Exception:
                pass

        # 4) 携带 WBI 签名请求 getDanmuInfo 获取弹幕服务器列表与 token
        signed = sign_wbi_params({"id": self.room_id, "type": 0}, mixin_key)
        r_dm = await client.get(
            "https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo",
            params=signed, headers=headers,
        )
        r_dm.raise_for_status()
        j_dm = r_dm.json()
        code = j_dm.get("code")
        if code == -352:
            raise RuntimeError(
                "B站网页接口触发风控(-352)，请更换/刷新小号 SESSDATA 或改用官方 bilibili 适配器"
            )
        if code != 0:
            raise RuntimeError(f"B站 getDanmuInfo 错误码 {code}")
        dm_data = j_dm.get("data") or {}
        token = str(dm_data.get("token") or "")
        if not token:
            raise RuntimeError("B站 getDanmuInfo 未返回弹幕 token")
        links = [
            f"wss://{item['host']}:{item.get('wss_port', 443)}/sub"
            for item in (dm_data.get("host_list") or [])
            if isinstance(item, dict) and item.get("host")
        ]
        if not links:
            links = ["wss://broadcastlv.chat.bilibili.com:443/sub"]
        return token, links

    async def _read(self, ws, ready: asyncio.Event):
        consecutive_bad = 0
        while True:
            frame = await asyncio.wait_for(ws.recv(), timeout=WS_READ_TIMEOUT)
            if not isinstance(frame, bytes):
                raise ValueError("网页弹幕服务端必须发送二进制帧")
            for operation, body in unpack_packets(frame, allow_brotli=True):
                if operation == 8:
                    if json.loads(body).get("code") != 0:
                        raise RuntimeError("B站网页长连接鉴权失败")
                    ready.set()
                elif operation == 3:
                    continue
                elif operation == 5:
                    if not ready.is_set():
                        raise RuntimeError("收到未鉴权网页弹幕事件")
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
                        log.error(
                            "跳过字段无效的网页弹幕事件（cmd=%s，错误=%s: %s，连续第 %d 条）",
                            cmd, type(exc).__name__, str(exc)[:120], consecutive_bad,
                        )
                        if consecutive_bad in (5, 20) or (
                            consecutive_bad > 20 and consecutive_bad % 50 == 0
                        ):
                            log.warning("B站网页弹幕事件已连续丢弃 %d 条，请检查 Cookie 登录态或协议变更",
                                        consecutive_bad)
                        continue
                    consecutive_bad = 0
                    if event is not None:
                        try:
                            await self.sink(event)
                        except Exception as exc:
                            log.warning("处理B站网页事件失败（%s: %s），已跳过单条事件",
                                        type(exc).__name__, str(exc)[:120])

    async def _ws_heartbeat(self, ws, ready: asyncio.Event):
        await asyncio.wait_for(ready.wait(), timeout=15)
        while True:
            await ws.send(packet(2, b"[object Object]"))
            await asyncio.sleep(WS_HEARTBEAT_INTERVAL)

    async def run(self):
        if not self.sessdata:
            log.warning(
                "bilibili_web 未配置 sessdata：B站会对未登录访客匿名打码(uid=0)，"
                "弹幕排队将无法识别观众；建议填入小号 SESSDATA 或改用官方 bilibili 适配器"
            )
        backoff_idx = 0
        host_idx = 0
        async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
            while True:
                tasks = []
                ready = asyncio.Event()
                try:
                    token, links = await self._fetch_session_info(client)
                    url = links[host_idx % len(links)]
                    protover = 3 if _has_brotli() else 2
                    auth_payload = {
                        "uid": self.uid,
                        "roomid": self.room_id,
                        "protover": protover,
                        "buvid": self.buvid3,
                        "platform": "web",
                        "type": 2,
                        "key": token,
                    }
                    async with websockets.connect(
                        url, ping_interval=None, open_timeout=15,
                        close_timeout=5, max_size=MAX_PACKET,
                        origin="https://live.bilibili.com",
                        user_agent_header=USER_AGENT,
                    ) as ws:
                        await ws.send(packet(7, json.dumps(auth_payload, separators=(",", ":")).encode()))
                        tasks = [
                            asyncio.create_task(self._read(ws, ready)),
                            asyncio.create_task(self._ws_heartbeat(ws, ready)),
                        ]
                        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                        for task in done:
                            task.result()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if isinstance(exc, (KeyError, RuntimeError, ValueError)):
                        log.warning("B站网页直连中断，将退避重连（%s: %s）",
                                    type(exc).__name__, str(exc)[:140])
                    else:
                        log.warning("B站网页直连中断，将退避重连（%s）", type(exc).__name__)
                finally:
                    for task in tasks:
                        task.cancel()
                    if tasks:
                        await asyncio.gather(*tasks, return_exceptions=True)

                if ready.is_set():
                    backoff_idx = 0
                delay = BACKOFF_STEPS[min(backoff_idx, len(BACKOFF_STEPS) - 1)]
                backoff_idx = min(backoff_idx + 1, len(BACKOFF_STEPS) - 1)
                host_idx += 1
                await asyncio.sleep(delay)
