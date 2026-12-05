"""憨批排队机 · 异常注入与压力自检

用途
    用"跑"而不是"读"来发现问题。它不做代码审查，只做三件事：
      1) 往核心链路里塞坏数据 / 极端输入，看会不会崩；
      2) 重复、重放、连击，看会不会重复入队或重复计费；
      3) 1000 人压一遍，把耗时打印出来，看有没有随规模劣化。

怎么跑
    # 推荐：用项目自带的虚拟环境（已装好 pytest）
    .venv\\Scripts\\python.exe -m pytest tests/test_hostile.py -q

    # 一条命令看全部结果 + 耗时明细（不需要 pytest）
    .venv\\Scripts\\python.exe tests/test_hostile.py

    # 跳过千人压测，只跑异常注入（约 2 秒）
    .venv\\Scripts\\python.exe tests/test_hostile.py --quick

    # 在完全没装依赖的裸 Python 上也能跑（只用到标准库 + queue_core）
    python tests/test_hostile.py

安全
    - 全部使用内存数据库（:memory:），绝不读写 queue.db
    - 不启动服务、不监听端口、不访问网络
    - 可以在直播中运行，不影响正在跑的实例

它不覆盖什么
    - HTTP / WebSocket 接口层（那些在 tests/test_concurrency.py）
    - 真实 B 站连接（需要真实凭据，这里全部离线）
    - 前端渲染（OBS 叠加层的行为要人眼看）
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import sys
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from adapters.base import (  # noqa: E402
    MAX_MILLI, Event, format_yuan, parse_cancel_command, parse_queue_command, yuan_to_milli,
)
from queue_core import QueueCore, QueueError  # noqa: E402

BASE_CONFIG = {"min_gift_price": 5, "max_note_length": 15,
               "overlay_main_limit": 12, "show_hold_queue_on_overlay": True}


# ---------------------------------------------------------------- 小工具

async def act(core, tag, action, **kw):
    """构造一个带默认值的动作，避免每个用例都写全字段。"""
    body = {
        "request_id": f"hostile-{tag}".ljust(12, "0")[:120],
        "action": action, "uid": "", "nickname": "", "note": "", "amount": "0",
        "accepting": True, "queue_requirement": "all",
        "announcement": "", "hold_title": "",
    }
    body.update(kw)
    return await core.action(body)


def danmaku(event_id, uid, nickname=None, text="排队"):
    return Event(kind="danmaku", source="hostile", event_id=event_id, uid=str(uid),
                 nickname=nickname if nickname is not None else f"水友{uid}", text=text)


def gift(event_id, uid, milli, gift_name="辣条"):
    return Event(kind="gift", source="hostile", event_id=event_id, uid=str(uid),
                 nickname=f"老板{uid}", paid=True, amount_milli=milli, gift_name=gift_name)


async def fresh(config=None):
    core = QueueCore(":memory:", dict(config or BASE_CONFIG))
    await core.open()
    return core


def expect_raises(exc_type, fn, label):
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"{label}：期望 {exc_type.__name__}，但没抛异常")


# ---------------------------------------------------------------- 1. 撤销记录损坏

async def check_undo_payloads():
    """四种损坏形态：快照必须降级而不是抛异常，坏记录要被自动清掉，服务继续可用。

    这里会命中 queue_core 里"撤销记录内部结构异常"的 warning（带 traceback）。
    那是保护逻辑正常工作，不是故障，所以在本项检查期间临时静音该 logger。
    """
    logger = logging.getLogger("queue_core")
    previous = logger.disabled
    logger.disabled = True
    broken = [
        ("坏 JSON", "{bad-json"),
        ("null", "null"),
        ("数组", "[1,2,3]"),
        ("内部形状损坏", json.dumps({"queue_entries": {}, "pending_payments": {},
                                     "state": {"removed_col": [1, 2]}})),
        ("queue_entries 不是字典", json.dumps({"queue_entries": [], "pending_payments": {},
                                               "state": {}})),
    ]
    try:
        for label, payload in broken:
            core = await fresh()
            try:
                await core.handle_event(danmaku("undo-a", 1))
                core.db.execute("INSERT OR REPLACE INTO undo_action (id, payload) VALUES (1, ?)", (payload,))
                core._undo_cache = None
                snap = await core.snapshot()
                assert snap["undo"]["available"] is False, f"{label}：损坏记录仍显示为可撤销"
                left = core.db.execute("SELECT COUNT(*) n FROM undo_action").fetchone()["n"]
                assert left == 0, f"{label}：坏记录没有被清理"
                await act(core, f"undo-{label}-add", "add", uid="ok1", nickname="恢复测试")
                snap2 = await core.snapshot()
                assert "ok1" in [r["uid"] for r in snap2["main"]], f"{label}：后续管理操作失效"
            finally:
                await core.close()
    finally:
        logger.disabled = previous


# ---------------------------------------------------------------- 2. 撤销完整性

async def check_undo_restores_exact_order():
    """300 人清空后撤销，必须连顺序一起恢复——这是撤销最值钱的地方。"""
    core = await fresh()
    try:
        for i in range(300):
            await core.handle_event(danmaku(f"ord{i}", 1000 + i))
        before = [r["uid"] for r in (await core.snapshot())["main"]]
        assert len(before) == 300

        rev = (await core.snapshot())["revision"]
        await act(core, "clear-order", "clear_main", expected_revision=rev)
        assert (await core.snapshot())["main"] == []

        await act(core, "undo-order", "undo")
        after = [r["uid"] for r in (await core.snapshot())["main"]]
        assert after == before, "撤销后顺序与原来不一致"
    finally:
        await core.close()


async def check_undo_refuses_when_stale():
    """撤销必须拒绝"相关用户已有后续变化"的情况，不能把别人的新操作一起抹掉。"""
    core = await fresh()
    try:
        await act(core, "stale-add", "add", uid="u1", nickname="甲")
        # 撤销记录此刻指向 add u1；再给 u1 制造一次新变化
        await core.handle_event(gift("stale-gift", "u1", 20000))
        try:
            await act(core, "stale-undo", "undo")
        except QueueError:
            return  # 正确：拒绝撤销
        raise AssertionError("撤销在有后续付款时仍然成功了")
    finally:
        await core.close()


# ---------------------------------------------------------------- 3. 事件边界

async def check_event_boundaries():
    """超长 / 空 / 负数 / 越界字段必须在构造 Event 时就被拒，不能流进数据库。"""
    expect_raises(ValueError, lambda: danmaku("e1", 1, nickname="名" * 129), "昵称 129 字")
    expect_raises(ValueError, lambda: danmaku("e2", 1, text="字" * 4097), "弹幕 4097 字")
    expect_raises(ValueError, lambda: danmaku("e3", "   "), "UID 全空格")
    expect_raises(ValueError, lambda: Event(kind="gift", source="h", event_id="e4",
                                            uid="1", nickname="x", paid=True, amount_milli=-1),
                  "负金额")
    expect_raises(ValueError, lambda: Event(kind="gift", source="h", event_id="e5",
                                            uid="1", nickname="x", paid=True,
                                            amount_milli=MAX_MILLI + 1), "金额越界")
    expect_raises(ValueError, lambda: Event(kind="danmaku", source="h", event_id="e6",
                                            uid="1", nickname="x", text="排队", guard_level=4),
                  "guard_level=4")
    expect_raises(ValueError, lambda: Event(kind="unknown", source="h", event_id="e7",
                                            uid="1", nickname="x"), "未知事件类型")
    # 边界内的极值必须被接受
    danmaku("e8", 1, nickname="名" * 128, text="字" * 4096)
    gift("e9", 2, MAX_MILLI)


# ---------------------------------------------------------------- 4. 金额解析

async def check_money_edges():
    """金额解析是全项目唯一直接吃用户输入的地方，边界必须精确。"""
    good = {"0": 0, "0.001": 1, "5": 5000, "198.5": 198500, "1314.520": 1314520}
    for text, milli in good.items():
        assert yuan_to_milli(text) == milli, f"yuan_to_milli({text!r}) != {milli}"
    for text in ("1.2345", "-1", "abc", "", "1e400", "99999999999999", " ", "1.2.3"):
        expect_raises(ValueError, lambda t=text: yuan_to_milli(t), f"金额 {text!r}")
    assert format_yuan(0) == "0"
    assert format_yuan(1) == "0.001"
    assert format_yuan(198500) == "198.5"
    assert format_yuan(MAX_MILLI).isdigit() or "." in format_yuan(MAX_MILLI)


# ---------------------------------------------------------------- 5. 去重与重放

async def check_duplicate_events():
    """同一条礼物推送重复 100 次，只能入队一次、只能算一次钱。"""
    core = await fresh()
    try:
        for _ in range(100):
            result = await core.handle_event(gift("dup-1", 777, 10000))
        snap = await core.snapshot()
        rows = [r for r in snap["main"] if r["uid"] == "777"]
        assert len(rows) == 1, f"重复事件产生了 {len(rows)} 条队列记录"
        assert rows[0]["raw_amount_milli"] == 10000, "重复事件重复计费了"
        assert result["duplicate"] is True
    finally:
        await core.close()


async def check_action_replay():
    """按钮被连点 / 网络重试：同一个 request_id 只能生效一次。"""
    core = await fresh()
    try:
        first = await act(core, "replay-add", "add", uid="r1", nickname="连点")
        second = await act(core, "replay-add", "add", uid="r1", nickname="连点")
        assert first["duplicate"] is False and second["duplicate"] is True
        assert len((await core.snapshot())["main"]) == 1

        rev = (await core.snapshot())["revision"]
        await act(core, "replay-clear", "clear_main", expected_revision=rev)
        again = await act(core, "replay-clear", "clear_main", expected_revision=rev)
        assert again["duplicate"] is True
        assert (await core.snapshot())["main"] == []

        u1 = await act(core, "replay-undo", "undo")
        u2 = await act(core, "replay-undo", "undo")
        assert u1["duplicate"] is False and u2["duplicate"] is True
    finally:
        await core.close()


async def check_gift_combo():
    """连击：同一个 uid 50 条礼物事件，金额累加、只占一个队列位。"""
    core = await fresh()
    try:
        for i in range(50):
            await core.handle_event(gift(f"combo-{i}", 666, 1000))
        snap = await core.snapshot()
        rows = [r for r in snap["main"] if r["uid"] == "666"]
        assert len(rows) == 1, "连击产生了多条队列记录"
        assert rows[0]["raw_amount_milli"] == 50000, f"连击金额错误：{rows[0]['raw_amount_milli']}"
        assert rows[0]["tier"] == "gift", "连击累计到 50 元仍未获得礼物插队"
        assert snap["stats"]["gift"] == 1
    finally:
        await core.close()


# ---------------------------------------------------------------- 6. 数据库兜底

async def check_db_constraints():
    """代码写错了，数据库这一层还拦不拦得住？服务位唯一、枚举取值。"""
    core = await fresh()
    try:
        await core.handle_event(danmaku("db-1", 1))
        await core.handle_event(danmaku("db-2", 2))
        await core.handle_event(danmaku("db-3", 3))
        await act(core, "db-next", "next")
        serving = core.db.execute(
            "SELECT uid FROM queue_entries WHERE location='serving'").fetchone()["uid"]

        other = core.db.execute(
            "SELECT uid FROM queue_entries WHERE location='main' LIMIT 1").fetchone()["uid"]
        expect_raises(sqlite3.IntegrityError,
                      lambda: core.db.execute(
                          "UPDATE queue_entries SET location='serving' WHERE uid=?", (other,)),
                      "第二个服务位")
        expect_raises(sqlite3.IntegrityError,
                      lambda: core.db.execute(
                          "UPDATE queue_entries SET tier='vip' WHERE uid=?", (serving,)),
                      "非法 tier")
        expect_raises(sqlite3.IntegrityError,
                      lambda: core.db.execute(
                          "UPDATE queue_entries SET location='ghost' WHERE uid=?", (serving,)),
                      "非法 location")
        assert core.db.execute(
            "SELECT COUNT(*) n FROM queue_entries WHERE location='serving'").fetchone()["n"] == 1
    finally:
        try:
            core.db.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        await core.close()


# ---------------------------------------------------------------- 7. 不变量

async def check_invariants():
    """跑一串混合操作，然后检查那些"永远该成立"的规则。"""
    core = await fresh({"min_gift_price": 10})
    try:
        for i in range(20):
            await core.handle_event(danmaku(f"inv{i}", 2000 + i))
        await core.handle_event(gift("inv-g1", 3001, 50000))       # 达标
        await core.handle_event(gift("inv-g2", 3002, 3000))        # 不达标
        await core.handle_event(Event(kind="guard", source="hostile", event_id="inv-c1",
                                      uid="3003", nickname="舰长", paid=True,
                                      amount_milli=198000, guard_level=3))
        snap = await core.snapshot()
        target = next(r for r in snap["main"] if r["uid"] == "2000")
        await act(core, "inv-top", "top", uid="2000", cycle_id=target["cycle_id"])
        await act(core, "inv-next", "next")
        await act(core, "inv-hold", "hold", uid="3001",
                  cycle_id=[r for r in (await core.snapshot())["main"] if r["uid"] == "3001"][0]["cycle_id"])
        snap = await core.snapshot()

        all_rows = ([snap["serving"]] if snap["serving"] else []) + snap["main"] + snap["hold"]
        uids = [r["uid"] for r in all_rows]
        assert len(uids) == len(set(uids)), "同一个 uid 出现在多个位置"
        assert len(snap["main"]) + len(snap["hold"]) <= 20 + 2, "队列里出现了多余的人"

        if snap["serving"]:
            assert snap["serving"]["location"] == "serving"
            assert snap["main"] and snap["main"][0]["number"] == 2, "编号没有从 2 开始"
        else:
            assert snap["main"] and snap["main"][0]["number"] == 1, "编号没有从 1 开始"
        numbers = [r["number"] for r in snap["main"]]
        assert numbers == list(range(numbers[0], numbers[0] + len(numbers))), "等待区编号不连续"

        for row in snap["hold"]:
            if not snap["rules"]["allow_free_hold"]:
                assert row["tier"] != "free", "保留区出现了未付费用户"
            assert row["number"].startswith("保"), "保留区编号格式错误"
        for row in snap["main"]:
            if row["tier"] == "captain":
                assert row["guard_level"] in (1, 2, 3), "舰长没有有效的 guard_level"
            if row["tier"] == "gift":
                assert (row["raw_amount_milli"] >= 10000 or row["gift_priority_hit"] == 1), \
                    "礼物插队身份与金额不自洽"
        assert snap["stats"]["captain"] == 1
    finally:
        await core.close()


async def check_paused_accepting():
    """关闭排队时送礼：只记账不入队；重新开启后自动补齐，且不重复。"""
    core = await fresh()
    try:
        await act(core, "pause-off", "accepting", accepting=False)
        await core.handle_event(gift("pause-g1", 4001, 20000))
        assert (await core.snapshot())["main"] == [], "关闭排队期间仍然入队了"
        await act(core, "pause-on", "accepting", accepting=True)
        main = (await core.snapshot())["main"]
        assert [r["uid"] for r in main] == ["4001"], "重新开启排队后没有补齐"
        await act(core, "pause-on-again", "accepting", accepting=True)
        assert len((await core.snapshot())["main"]) == 1, "重复补齐"
    finally:
        await core.close()


# ---------------------------------------------------------------- 8. 压力

async def check_load(people=1000):
    """1000 人压一遍，把数字打印出来。阈值故意放宽，只在灾难性劣化时报警。"""
    core = await fresh()
    try:
        t0 = time.perf_counter()
        for i in range(people):
            await core.handle_event(danmaku(f"load{i}", 5000 + i))
        enqueue_ms = (time.perf_counter() - t0) * 1000
        assert len((await core.snapshot())["main"]) == people

        samples = []
        for _ in range(10):
            t = time.perf_counter()
            await core.snapshot()
            samples.append((time.perf_counter() - t) * 1000)
        snap_ms = sorted(samples)[len(samples) // 2]

        t0 = time.perf_counter()
        for i in range(100):
            await core.handle_event(gift(f"load-g{i}", 9000 + i, 10000))
        gift_ms = (time.perf_counter() - t0) * 1000

        assert snap_ms < 250, f"1000 人快照 {snap_ms:.0f}ms，明显劣化"
        return {"人数": people, "入队总耗时": f"{enqueue_ms:.0f}ms",
                "单人入队": f"{enqueue_ms / people:.2f}ms",
                "快照中位": f"{snap_ms:.2f}ms",
                "100 条礼物": f"{gift_ms:.0f}ms",
                "单条礼物": f"{gift_ms / 100:.1f}ms"}
    finally:
        await core.close()


# ---------------------------------------------------------------- 收尾：队列解析

async def check_command_parsing():
    """弹幕指令的误判成本很高（"排队中"被拉进队列），这里把边界钉死。"""
    assert parse_queue_command("排队") == (False, "")
    assert parse_queue_command("排队 ") == (False, "")
    assert parse_queue_command("排队\u3000") == (False, "")
    assert parse_queue_command("排队 上号") == (True, "上号")
    assert parse_queue_command("排队  夹心饼干 ") == (True, "夹心饼干")
    assert parse_queue_command("排队b服") == (True, "b服")
    assert parse_queue_command("排队B服 12345") == (True, "B服 12345")
    assert parse_queue_command("排队官服 ") == (True, "官服")
    assert parse_queue_command("排队私服") == (True, "私服")
    assert parse_queue_command("排队1区服") == (True, "1区服")
    assert parse_queue_command("排队iOS服") == (True, "iOS服")
    for text in (
        "排队中", "排队要等多久", "怎么排队", "排队吗", "我要排队",
        "我排队b服", "请问排队b服吗", "排队好舒服", "排队找客服", "排队不服",
        "排队服务", "排队—b服", "排队b服…服", "排队征服",
    ):
        assert parse_queue_command(text) is None, f"{text!r} 被误判为排队"
    assert parse_cancel_command("退队") is True
    assert parse_cancel_command("取消排队 ") is True
    for text in ("怎么退队", "取消排队吗", "退队了"):
        assert parse_cancel_command(text) is False, f"{text!r} 被误判为退队"


# ---------------------------------------------------------------- 运行器

CHECKS = [
    ("撤销记录：5 种损坏形态", check_undo_payloads),
    ("撤销记录：300 人顺序完整恢复", check_undo_restores_exact_order),
    ("撤销记录：有后续变化时拒绝撤销", check_undo_refuses_when_stale),
    ("事件边界：超长/空/负数/越界", check_event_boundaries),
    ("金额解析：边界与非法输入", check_money_edges),
    ("去重：同一推送重复 100 次", check_duplicate_events),
    ("幂等：同一 request_id 连点", check_action_replay),
    ("连击：同一 uid 50 条礼物", check_gift_combo),
    ("数据库兜底：唯一服务位/枚举约束", check_db_constraints),
    ("不变量：混合操作后一致性", check_invariants),
    ("暂停排队：只记账不入队再补齐", check_paused_accepting),
    ("压力：1000 人", check_load),
    ("弹幕指令：误判边界", check_command_parsing),
]


def _invoke(fn):
    result = asyncio.run(fn())
    return result


def main(argv=None):
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    argv = list(sys.argv[1:] if argv is None else argv)
    quick = "--quick" in argv
    checks = [(name, fn) for name, fn in CHECKS if not (quick and fn is check_load)]

    print("憨批排队机 · 异常注入与压力自检")
    print(f"Python {sys.version.split()[0]}  数据库=内存  范围={'快速' if quick else '全量'}")
    print("-" * 64)
    failures = []
    for index, (name, fn) in enumerate(checks, 1):
        started = time.perf_counter()
        try:
            extra = _invoke(fn)
        except Exception:
            elapsed = (time.perf_counter() - started) * 1000
            print(f"[{index:2d}/{len(checks)}] {name} ... 失败 ({elapsed:.0f}ms)")
            failures.append((name, traceback.format_exc()))
            continue
        elapsed = (time.perf_counter() - started) * 1000
        print(f"[{index:2d}/{len(checks)}] {name} ... 通过 ({elapsed:.0f}ms)")
        if isinstance(extra, dict):
            for key, value in extra.items():
                print(f"          {key}: {value}")

    print("-" * 64)
    if failures:
        for name, trace in failures:
            print(f"\n===== 失败：{name} =====")
            print(trace)
        print(f"结果：{len(failures)} 项失败 / 共 {len(checks)} 项")
        return 1
    print(f"结果：全部 {len(checks)} 项通过")
    return 0


# pytest 入口：用同步函数包一层，避免依赖 pytest-asyncio 配置
def test_hostile_undo_payloads():            _invoke(check_undo_payloads)
def test_hostile_undo_restores_order():      _invoke(check_undo_restores_exact_order)
def test_hostile_undo_refuses_stale():       _invoke(check_undo_refuses_when_stale)
def test_hostile_event_boundaries():         _invoke(check_event_boundaries)
def test_hostile_money_edges():              _invoke(check_money_edges)
def test_hostile_duplicate_events():         _invoke(check_duplicate_events)
def test_hostile_action_replay():            _invoke(check_action_replay)
def test_hostile_gift_combo():               _invoke(check_gift_combo)
def test_hostile_db_constraints():           _invoke(check_db_constraints)
def test_hostile_invariants():               _invoke(check_invariants)
def test_hostile_paused_accepting():         _invoke(check_paused_accepting)
def test_hostile_load():                     _invoke(check_load)
def test_hostile_command_parsing():          _invoke(check_command_parsing)


if __name__ == "__main__":
    sys.exit(main())
