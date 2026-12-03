import asyncio

from adapters.base import BaseAdapter, Event, yuan_to_milli


class MockAdapter(BaseAdapter):
    async def run(self) -> None:
        # 不自动制造事件，使用管理端模拟器主动提交。
        await self.report_status("connected", "离线体验")
        await asyncio.Event().wait()

    async def emit(
        self, *, request_id: str, kind: str, uid: str, nickname: str,
        text: str = "", guard_level: int = 0,
        paid: bool = False, amount: str = "0",
        fans_medal_level: int = 0, fans_medal_wearing: bool = False,
        gift_name: str = "", blind_gift_name: str = "", blind_output_amount: str = "",
        is_moderator: bool = False,
    ) -> dict:
        resolved_guard = guard_level if guard_level in (1, 2, 3) else (3 if kind == "guard" else 0)
        blind_out = yuan_to_milli(blind_output_amount) if str(blind_output_amount).strip() else None
        return await self.sink(Event(
            kind=kind, source="mock", event_id=request_id,
            uid=uid, nickname=nickname, text=text, guard_level=resolved_guard,
            paid=True if kind in ("guard", "super_chat") else paid,
            amount_milli=yuan_to_milli(amount),
            fans_medal_level=fans_medal_level,
            fans_medal_wearing=fans_medal_wearing,
            gift_name=gift_name.strip()[:128],
            blind_gift_name=blind_gift_name.strip()[:128],
            blind_output_milli=blind_out,
            is_moderator=is_moderator,
        ))
