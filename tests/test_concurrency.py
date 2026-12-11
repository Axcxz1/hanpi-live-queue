import asyncio
import sqlite3
import sys
import time
import uuid
from pathlib import Path

import pytest
import pytest_asyncio
from pydantic import ValidationError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from adapters.base import Event, MAX_MILLI, format_yuan, parse_queue_command, yuan_to_milli
from app import ActionBody, project_snapshot
from queue_core import QueueCore, QueueError


def event(uid="user", kind="danmaku", **values):
    return Event(kind=kind, source="test", event_id=uuid.uuid4().hex,
                 uid=uid, nickname=uid, **values)


async def act(core, action, **values):
    values = {"action": action, "request_id": uuid.uuid4().hex, **values}
    return await core.action(values)


async def entries(core):
    snapshot = await core.snapshot()
    rows = snapshot["main"] + snapshot["hold"]
    if snapshot["serving"]:
        rows += [snapshot["serving"]]
    return {row["uid"]: row for row in rows}


async def sql(core, statement, parameters=()):
    async with core._lock:
        core.db.execute("BEGIN IMMEDIATE")
        try:
            rows = core.db.execute(statement, parameters).fetchall()
            core.db.execute("COMMIT")
            return rows
        except BaseException:
            core.db.execute("ROLLBACK")
            raise


@pytest_asyncio.fixture(loop_scope="function")
async def core(tmp_path):
    instance = QueueCore(tmp_path / "queue.db", {})
    await instance.open()
    try:
        yield instance
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_same_uid_concurrent_danmaku_and_paid_gifts(core):
    jobs = [core.handle_event(event(text="排队 游戏ID")) for _ in range(100)]
    jobs += [core.handle_event(event(kind="gift", paid=True, amount_milli=20))
             for _ in range(300)]
    await asyncio.gather(*jobs)
    rows = await entries(core)
    assert len(rows) == 1
    assert rows["user"]["raw_amount_milli"] == 6000
    assert rows["user"]["effective_amount"] == "6"
    assert rows["user"]["tier"] == "gift"
    assert rows["user"]["note"] == "游戏ID"
    assert not await sql(core, "SELECT * FROM pending_payments")


@pytest.mark.asyncio
async def test_threshold_buffer_and_command_merge(core):
    await core.handle_event(event(kind="gift", paid=True, amount_milli=4999))
    assert not await entries(core)
    await core.handle_event(event(text="排队"))
    row = (await entries(core))["user"]
    assert row["tier"] == "free" and row["effective_amount"] == "0"
    assert row["raw_amount_milli"] == 4999
    await core.handle_event(event(kind="gift", paid=True, amount_milli=1))
    row = (await entries(core))["user"]
    assert row["tier"] == "gift" and row["effective_amount"] == "5"
    await core.handle_event(event("auto", "gift", paid=True, amount_milli=2500))
    await core.handle_event(event("auto", "gift", paid=True, amount_milli=2500))
    assert (await entries(core))["auto"]["raw_amount_milli"] == 5000


@pytest.mark.asyncio
async def test_chat_and_free_gifts_skip_lock_and_database(core, monkeypatch):
    before = await core.snapshot()
    async def forbidden(*args):
        raise AssertionError("过滤事件不能进入事务")
    monkeypatch.setattr(core, "_execute", forbidden)
    async with core._lock:
        for message in (event(text="普通闲聊"),
                        event(kind="gift", paid=False, amount_milli=999999),
                        event(kind="gift", paid=True, amount_milli=0)):
            assert await asyncio.wait_for(core.handle_event(message), .2) == {"ignored": True}
    assert await core.snapshot() == before
    assert not await sql(core, "SELECT * FROM processed_events")


@pytest.mark.asyncio
async def test_guard_payment_upgrade_and_serving_lock(core):
    await core.handle_event(event("serving", text="排队"))
    await act(core, "next", cycle_id=None)
    await core.handle_event(event("old", text="排队", guard_level=3))
    await core.handle_event(event("new", text="排队"))
    await asyncio.gather(
        core.handle_event(event("new", "guard", paid=True, amount_milli=198000)),
        *(core.handle_event(event("new", "gift", paid=True, amount_milli=100)) for _ in range(50)),
    )
    snapshot = await core.snapshot()
    assert snapshot["serving"]["uid"] == "serving"
    assert snapshot["main"][0]["uid"] == "new"
    assert snapshot["main"][0]["tier"] == "captain"
    assert snapshot["main"][0]["raw_amount_milli"] == 203000
    assert [row["number"] for row in snapshot["main"]] == [2, 3]


@pytest.mark.asyncio
@pytest.mark.parametrize("location", ["main", "serving", "hold"])
async def test_existing_guard_danmaku_upgrades_in_place(core, location):
    if location == "hold":
        await core.handle_event(event(kind="gift", paid=True, amount_milli=5000))
    else:
        await core.handle_event(event(text="排队 原备注"))
    original = (await entries(core))["user"]
    if location == "serving":
        await act(core, "next", cycle_id=None)
    elif location == "hold":
        await act(core, "hold", uid="user", cycle_id=original["cycle_id"])
    await act(core, "accepting", accepting=False)
    await core.handle_event(event(text="排队", guard_level=3))
    current = (await entries(core))["user"]
    assert current["tier"] == "captain"
    for key in ("cycle_id", "enqueued_at", "raw_amount_milli", "note"):
        assert current[key] == original[key]
    assert current["location"] == location


@pytest.mark.asyncio
async def test_note_update_keeps_cycle_amount_and_order(core):
    await core.handle_event(event(text="排队 初始"))
    await core.handle_event(event("second", text="排队"))
    before = (await entries(core))["user"]
    await core.handle_event(event(text="排队 <img onerror=x>"))
    await core.handle_event(event(text="排队"))
    after = (await entries(core))["user"]
    assert after["note"] == "<img onerror=x>"
    for key in ("cycle_id", "enqueued_at", "raw_amount_milli", "number", "tier"):
        assert after[key] == before[key]


@pytest.mark.asyncio
async def test_sorting_tiers_amount_and_fifo(core):
    await core.handle_event(event("free1", text="排队"))
    await core.handle_event(event("free2", text="排队"))
    await core.handle_event(event("gift1", "gift", paid=True, amount_milli=5000))
    await core.handle_event(event("gift2", "gift", paid=True, amount_milli=5000))
    await core.handle_event(event("gift3", "gift", paid=True, amount_milli=9000))
    await core.handle_event(event("captain0", text="排队", guard_level=3))
    await core.handle_event(event("captain1", "guard", paid=True, amount_milli=10000))
    await core.handle_event(event("captain2", "guard", paid=True, amount_milli=20000))
    assert [r["uid"] for r in (await core.snapshot())["main"]] == [
        "captain2", "captain1", "captain0", "gift3", "gift1", "gift2", "free1", "free2"
    ]


@pytest.mark.asyncio
async def test_restore_fifo_manual_top_and_hold_order(core):
    for uid in ("a", "b", "c"):
        await core.handle_event(event(uid, "gift", paid=True, amount_milli=5000))
    rows = await entries(core)
    for uid in ("b", "a"):
        await act(core, "hold", uid=uid, cycle_id=rows[uid]["cycle_id"])
    assert [r["uid"] for r in (await core.snapshot())["hold"]] == ["b", "a"]
    for uid in ("a", "b"):
        await act(core, "restore", uid=uid, cycle_id=rows[uid]["cycle_id"])
    await act(core, "top", uid="c", cycle_id=rows["c"]["cycle_id"])
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["a", "b", "c"]
    await act(core, "hold", uid="a", cycle_id=rows["a"]["cycle_id"])
    await act(core, "restore", uid="a", cycle_id=rows["a"]["cycle_id"])
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["b", "a", "c"]


@pytest.mark.asyncio
async def test_repeated_hold_restore_complete_cycle(core):
    await core.handle_event(event(text="排队 保留备注"))
    await core.handle_event(event(kind="gift", paid=True, amount_milli=5000))
    initial = (await entries(core))["user"]
    cycle = initial["cycle_id"]
    await act(core, "next", cycle_id=None)
    await core.handle_event(event("blocker", "guard", paid=True, amount_milli=198000))
    for turn in range(2):
        await asyncio.gather(
            act(core, "hold", uid="user", cycle_id=cycle),
            core.handle_event(event(kind="gift", paid=True, amount_milli=1000)),
        )
        held = (await entries(core))["user"]
        assert held["location"] == "hold"
        assert held["raw_amount_milli"] == 6000 + turn * 1000
        assert (await core.snapshot())["stats"] == {"captain": 1, "gift": 0}
        await act(core, "restore", uid="user", cycle_id=cycle)
        restored = (await entries(core))["user"]
        assert restored["cycle_id"] == cycle
        assert restored["note"] == "保留备注"
        assert restored["enqueued_at"] == initial["enqueued_at"]
        assert restored["tier"] == "gift"
        assert (await core.snapshot())["main"][0]["uid"] == "user"
        assert (await core.snapshot())["serving"]["uid"] == "blocker"
    blocker = (await entries(core))["blocker"]
    await act(core, "next", cycle_id=blocker["cycle_id"])
    await act(core, "next", cycle_id=cycle)
    await core.handle_event(event(text="排队"))
    fresh = (await entries(core))["user"]
    assert fresh["cycle_id"] != cycle
    assert fresh["raw_amount_milli"] == 0 and fresh["tier"] == "free"


@pytest.mark.asyncio
async def test_duplicate_payment_and_completion(core):
    payment = event(kind="gift", paid=True, amount_milli=5000)
    await asyncio.gather(*(core.handle_event(payment) for _ in range(50)))
    assert (await entries(core))["user"]["raw_amount_milli"] == 5000
    await core.handle_event(event("next", text="排队"))
    await act(core, "next", cycle_id=None)
    cycle = (await core.snapshot())["serving"]["cycle_id"]
    request_id = uuid.uuid4().hex
    results = await asyncio.gather(*(act(core, "next", cycle_id=cycle, request_id=request_id)
                                     for _ in range(30)))
    assert sum(not r["duplicate"] for r in results) == 1
    assert (await core.snapshot())["serving"]["uid"] == "next"
    with pytest.raises(QueueError):
        await act(core, "next", cycle_id=cycle)
    await core.handle_event(event(text="排队"))
    new = (await entries(core))["user"]
    with pytest.raises(QueueError):
        await act(core, "delete", uid="user", cycle_id=cycle)
    assert new["raw_amount_milli"] == 0


@pytest.mark.asyncio
async def test_pause_buffers_payments_and_guard_rights(core):
    await core.handle_event(event("active", text="排队"))
    await act(core, "accepting", accepting=False)
    await core.handle_event(event("ignored", text="排队"))
    await core.handle_event(event("gift", "gift", paid=True, amount_milli=5000))
    await core.handle_event(event("guard", "guard", paid=True, amount_milli=198000))
    await core.handle_event(event("active", "gift", paid=True, amount_milli=5000))
    assert set(await entries(core)) == {"active"}
    assert (await entries(core))["active"]["tier"] == "gift"
    await act(core, "accepting", accepting=True)
    rows = await entries(core)
    assert rows["gift"]["tier"] == "gift"
    assert rows["guard"]["tier"] == "captain"
    assert not await sql(core, "SELECT * FROM pending_payments")


@pytest.mark.asyncio
async def test_clear_separation_and_stale_revision(core):
    await core.handle_event(event("held", "gift", paid=True, amount_milli=5000))
    held = (await entries(core))["held"]
    await act(core, "hold", uid="held", cycle_id=held["cycle_id"])
    await core.handle_event(event(text="排队"))
    await act(core, "next", cycle_id=None)
    revision = (await core.snapshot())["revision"]
    await core.handle_event(event("new", text="排队"))
    with pytest.raises(QueueError):
        await act(core, "clear_main", expected_revision=revision)
    await act(core, "clear_main", expected_revision=(await core.snapshot())["revision"])
    assert set(await entries(core)) == {"held"}
    await act(core, "clear_hold", expected_revision=(await core.snapshot())["revision"])
    assert not await entries(core)


@pytest.mark.asyncio
async def test_free_hold_rejected_and_deleted_cycle_starts_fresh(core):
    await act(core, "rules", allow_free_hold=False)
    await core.handle_event(event(text="排队"))
    free = (await entries(core))["user"]
    with pytest.raises(QueueError):
        await act(core, "hold", uid="user", cycle_id=free["cycle_id"])
    await core.handle_event(event(kind="gift", paid=True, amount_milli=5000))
    await act(core, "delete", uid="user", cycle_id=free["cycle_id"])
    await core.handle_event(event(text="排队", guard_level=3))
    fresh = (await entries(core))["user"]
    assert fresh["cycle_id"] != free["cycle_id"]
    assert fresh["raw_amount_milli"] == 0 and fresh["tier"] == "captain"


@pytest.mark.asyncio
async def test_announcement_concurrent_push_sanitization_and_clear(core):
    subscriber = await core.subscribe()
    subscriber.get_nowait()
    results = await asyncio.gather(
        *(act(core, "announcement", announcement=f"说明{i}") for i in range(30)),
        *(core.handle_event(event(kind="gift", paid=True, amount_milli=200)) for _ in range(30)),
    )
    current = await core.snapshot()
    latest = max(results, key=lambda result: result["snapshot"]["revision"])["snapshot"]
    assert current == latest
    assert subscriber.qsize() == 1
    assert subscriber.get_nowait() == current
    assert (await entries(core))["user"]["raw_amount_milli"] == 6000
    assert project_snapshot(current, "overlay")["announcement"] == current["announcement"]
    await act(core, "announcement", announcement="\x00\n" + "中" * 220 + "<script>")
    assert (await core.snapshot())["announcement"] == "中" * 200
    await act(core, "announcement", announcement="<script>alert(1)</script>")
    assert (await core.snapshot())["announcement"] == "<script>alert(1)</script>"
    await act(core, "announcement", announcement="")
    assert (await core.snapshot())["announcement"] == ""
    await core.unsubscribe(subscriber)


@pytest.mark.asyncio
async def test_legacy_database_migration_and_dedup_cleanup(tmp_path):
    path = tmp_path / "legacy.db"
    core = QueueCore(path, {"min_gift_price": 10})
    old_schema = Path(__file__).resolve().parents[1].joinpath("schema.sql").read_text(encoding="utf-8")
    old_schema = old_schema.replace("    announcement TEXT NOT NULL DEFAULT '',\n", "")
    now = time.time_ns() // 1_000_000
    async with core._lock:
        database = sqlite3.connect(path, isolation_level=None)
        database.executescript("BEGIN IMMEDIATE;\n" + old_schema + "\nCOMMIT;")
        database.execute("BEGIN IMMEDIATE")
        database.execute("""
            INSERT INTO queue_entries
                (uid,nickname,tier,raw_amount_milli,location,enqueued_at,updated_at,hold_at,hold_seq)
            VALUES ('held','旧保留','gift',5000,'hold',1,1,1,1)
        """)
        database.executemany("INSERT INTO processed_events VALUES (?,?,?)",
                             [("old", "expired", now - 8 * 86400000), ("test", "recent", now)])
        database.execute("COMMIT")
        database.close()
    await core.open()
    try:
        assert (await core.snapshot())["announcement"] == ""
        held = (await entries(core))["held"]
        assert held["tier"] == "gift" and held["effective_amount"] == "0"
        assert [row["event_id"] for row in await sql(core, "SELECT * FROM processed_events")] == ["recent"]
        await act(core, "restore", uid="held", cycle_id=held["cycle_id"])
        assert (await entries(core))["held"]["tier"] == "gift"
        await act(core, "announcement", announcement="迁移成功")
    finally:
        await core.close()
    await core.open()
    try:
        assert (await core.snapshot())["announcement"] == "迁移成功"
        assert sum(row["name"] == "announcement" for row in await sql(core, "PRAGMA table_info(app_state)")) == 1
    finally:
        await core.close()


@pytest.mark.asyncio
async def test_restart_recovers_regions_buffer_pause_and_dedup(tmp_path):
    path = tmp_path / "restart.db"
    core = QueueCore(path, {})
    await core.open()
    payment = event("held", "gift", paid=True, amount_milli=5000)
    await core.handle_event(payment)
    held = (await entries(core))["held"]
    await act(core, "hold", uid="held", cycle_id=held["cycle_id"])
    await core.handle_event(event("serving", text="排队", guard_level=3))
    await act(core, "next", cycle_id=None)
    await core.handle_event(event("main", text="排队"))
    await core.handle_event(event("buffer", "gift", paid=True, amount_milli=2000))
    await act(core, "announcement", announcement="跨场次说明")
    await act(core, "accepting", accepting=False)
    before = await core.snapshot()
    await core.close()
    restored = QueueCore(path, {})
    await restored.open()
    try:
        after = await restored.snapshot()
        for key in ("serving", "main", "hold", "announcement", "accepting"):
            assert after[key] == before[key]
        assert after["instance_id"] != before["instance_id"]
        assert (await restored.handle_event(payment))["duplicate"]
        assert (await sql(restored, "SELECT * FROM pending_payments"))[0]["raw_amount_milli"] == 2000
        await act(restored, "accepting", accepting=True)
        await restored.handle_event(event("buffer", text="排队"))
        assert (await entries(restored))["buffer"]["raw_amount_milli"] == 2000
    finally:
        await restored.close()


@pytest.mark.asyncio
async def test_failed_transaction_rolls_back_state_dedup_and_revision(core, monkeypatch):
    before = await core.snapshot()
    original = core._snapshot
    def broken_snapshot():
        raise sqlite3.OperationalError("injected failure before commit")
    monkeypatch.setattr(core, "_snapshot", broken_snapshot)
    with pytest.raises(sqlite3.OperationalError):
        await core.handle_event(event(text="排队"))
    monkeypatch.setattr(core, "_snapshot", original)
    assert await core.snapshot() == before
    assert not await sql(core, "SELECT * FROM processed_events")


@pytest.mark.asyncio
async def test_concurrent_snapshots_have_unique_users_and_contiguous_numbers(core):
    jobs = []
    for index in range(80):
        jobs += [core.handle_event(event(str(index % 20), text="排队")), core.snapshot()]
    results = await asyncio.gather(*jobs)
    for snapshot in results[1::2]:
        assert len({row["uid"] for row in snapshot["main"]}) == len(snapshot["main"])
        assert [row["number"] for row in snapshot["main"]] == list(range(1, len(snapshot["main"]) + 1))


def test_instances_can_run_in_isolated_event_loops(tmp_path):
    async def lifecycle(index):
        core = QueueCore(tmp_path / f"loop{index}.db", {})
        await core.open()
        # 主动制造锁竞争，确保锁确实绑定过当前事件循环。
        async with core._lock:
            waiting = asyncio.create_task(core.snapshot())
            await asyncio.sleep(0)
        await waiting
        await core.close()
    asyncio.run(lifecycle(1))
    asyncio.run(lifecycle(2))


@pytest.mark.parametrize("text, expected", [
    ("排队", (False, "")), ("排队 ", (False, "")), ("排队　", (False, "")),
    ("排队 内容", (True, "内容")), ("排队   内容", (True, "内容")),
    ("排队　全角内容", (True, "全角内容")), ("排队\t制表内容", (True, "制表内容")),
    ("排队b服", (True, "b服")), ("排队B服", (True, "B服")),
    ("排队官服", (True, "官服")), ("排队亚服 666", (True, "亚服 666")),
    ("排队b服 ", (True, "b服")),
    ("我排队b服", None), ("排队好舒服", None), ("排队找客服", None), ("排队不服", None),
    ("排队服务", None), ("排队b服，请问", None),
    ("排队中", None), ("排队要等多久", None), (" 排队", None), ("闲聊", None),
])
def test_command_matching(text, expected):
    assert parse_queue_command(text) == expected


@pytest.mark.parametrize("value, expected", [("0.001", 1), ("5", 5000), ("1.234", 1234)])
def test_exact_milli_conversion(value, expected):
    assert yuan_to_milli(value) == expected


@pytest.mark.parametrize("value", [
    "NaN", "Infinity", "-1", "0.0001",
    "1.0000000000000000000000000000001", "1e1000000", "1e-1000000", "1e-4", True,
])
def test_invalid_amount_rejected(value):
    with pytest.raises(ValueError):
        yuan_to_milli(value)


def test_announcement_action_model():
    body = ActionBody(request_id="announcement-test", action="announcement", announcement="说明")
    assert body.announcement == "说明"


@pytest.mark.asyncio
async def test_display_settings_concurrent_and_complete_overlay(core, tmp_path):
    for i in range(16):
        await core.handle_event(event(str(i), text="排队"))
    before = await core.snapshot()
    settings = dict(overlay_font_size=32, overlay_visible_count=3, overlay_scroll_speed=60)
    await asyncio.gather(*(act(core, "display", **settings) for _ in range(20)))
    after = await core.snapshot()
    assert after["revision"] == before["revision"] + 1
    assert after["main"] == before["main"]
    assert after["display"] | {} == {**before["display"], "font_size": 32,
                                      "visible_count": 3, "scroll_speed": 60}
    public = project_snapshot(after, "overlay")
    assert len(public["main"]) == 16  # 可见人数只限制视窗，绝不截断后续用户。
    assert "uid" not in public["main"][0]
    await core.close()
    await core.open()
    assert (await core.snapshot())["display"] == after["display"]


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("overlay_font_size", 11), ("overlay_font_size", 49),
    ("overlay_visible_count", 0), ("overlay_visible_count", 51),
    ("overlay_scroll_speed", -1), ("overlay_scroll_speed", 201),
    ("overlay_visible_count", True), ("overlay_scroll_speed", 2.5),
])
async def test_display_invalid_values_rollback(core, field, value):
    values = dict(overlay_font_size=23, overlay_visible_count=12, overlay_scroll_speed=24)
    values[field] = value
    before = await core.snapshot()
    with pytest.raises(ValidationError):
        ActionBody(request_id="display-test", action="display", **values)
    with pytest.raises(QueueError):
        await act(core, "display", **values)
    assert await core.snapshot() == before


@pytest.mark.asyncio
async def test_display_migrates_old_database(tmp_path):
    path = tmp_path / "old.db"
    schema = Path(__file__).resolve().parents[1].joinpath("schema.sql").read_text(encoding="utf-8")
    schema = "\n".join(line for line in schema.splitlines() if "overlay_" not in line)
    with sqlite3.connect(path) as db:
        db.executescript(schema)
    instance = QueueCore(path, {"overlay_main_limit": 8})
    await instance.open()
    try:
        assert (await instance.snapshot())["display"]["visible_count"] == 8
        await act(instance, "display", overlay_font_size=48,
                  overlay_visible_count=1, overlay_scroll_speed=0)
    finally:
        await instance.close()


def test_frontend_uses_text_rendering():
    root = Path(__file__).resolve().parents[1] / "static"
    assert (root / "vue.global.prod.js").is_file()
    for name in ("admin.html", "overlay.html", "common.js"):
        text = (root / name).read_text(encoding="utf-8")
        assert "v-html" not in text
        assert ".innerHTML" not in text
        if name.endswith(".html"):
            assert "https://" not in text
            assert "http://" not in text
    overlay_html = (root / "overlay.html").read_text(encoding="utf-8")
    # Vue 3 mount('#app') 只编译 #app 内部 HTML，禁止把响应式绑定直接写在 #app 宿主页节点上。
    assert '<div id="app" v-cloak>' in overlay_html
    assert 'id="app" class="overlay"' not in overlay_html


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["add", "next", "delete", "clear_main", "clear_hold",
                                   "hold", "hold_serving", "restore", "top", "note",
                                   "set_payment", "accepting", "announcement", "display"])
async def test_undo_each_admin_action(core, action):
    for uid in ("serving", "waiting", "held"):
        await core.handle_event(event(uid, text="排队 旧备注", guard_level=3))
    await act(core, "next", cycle_id=None)
    rows = await entries(core)
    await act(core, "hold", uid="held", cycle_id=rows["held"]["cycle_id"])
    before = await core.snapshot()
    values = {"uid": "waiting", "cycle_id": rows["waiting"]["cycle_id"]}
    kind = action
    if action == "add":
        values = dict(uid="added", nickname="新增", note="备注", captain=False, amount="1")
    elif action == "next":
        values = dict(cycle_id=rows["serving"]["cycle_id"])
    elif action.startswith("clear_"):
        values = dict(expected_revision=before["revision"])
    elif action in ("restore", "hold_serving"):
        uid = "held" if action == "restore" else "serving"
        values = dict(uid=uid, cycle_id=rows[uid]["cycle_id"])
        kind = "hold" if action == "hold_serving" else action
    elif action == "note": values["note"] = "新备注"
    elif action == "set_payment": values.update(captain=False, amount="8")
    elif action == "accepting": values = dict(accepting=False)
    elif action == "announcement": values = dict(announcement="新说明")
    elif action == "display":
        values = dict(overlay_font_size=32, overlay_visible_count=3, overlay_scroll_speed=40)
    await act(core, kind, **values)
    assert (await core.snapshot())["undo"]["available"]
    await act(core, "undo")
    after = await core.snapshot()
    for key in ("main", "serving", "hold", "display", "accepting", "announcement"):
        assert after[key] == before[key]
    assert not after["undo"]["available"]
    assert "undo" not in project_snapshot(after, "overlay")
    with pytest.raises(QueueError): await act(core, "undo")


@pytest.mark.asyncio
async def test_undo_restores_consumed_payment_buffer_and_survives_restart(core):
    await core.handle_event(event("buffered", "gift", paid=True, amount_milli=2000))
    await act(core, "add", uid="buffered", nickname="用户", note="", captain=False, amount="3")
    await core.close()
    await core.open()
    assert (await core.snapshot())["undo"]["available"]
    await act(core, "undo")
    assert "buffered" not in await entries(core)
    assert (await sql(core, "SELECT * FROM pending_payments"))[0]["raw_amount_milli"] == 2000


@pytest.mark.asyncio
async def test_undo_preserves_unrelated_live_events(core):
    await core.handle_event(event("first", text="排队"))
    row = (await entries(core))["first"]
    await act(core, "delete", uid="first", cycle_id=row["cycle_id"])
    await core.handle_event(event("other", "gift", paid=True, amount_milli=8000))
    await core.handle_event(event("fragment", "gift", paid=True, amount_milli=2000))
    assert (await core.snapshot())["undo"]["available"]
    await act(core, "undo")
    rows = await entries(core)
    assert {k: v for k, v in rows["first"].items() if k != "number"} == {
        k: v for k, v in row.items() if k != "number"}
    assert rows["other"]["raw_amount_milli"] == 8000
    assert (await sql(core, "SELECT * FROM pending_payments"))[0]["raw_amount_milli"] == 2000


@pytest.mark.asyncio
@pytest.mark.parametrize("later", ["gift", "new_cycle", "pending"])
async def test_undo_rejects_changes_to_affected_user(core, later):
    await core.handle_event(event(text="排队"))
    row = (await entries(core))["user"]
    if later == "gift":
        await act(core, "note", uid="user", cycle_id=row["cycle_id"], note="新备注")
        await core.handle_event(event(kind="gift", paid=True, amount_milli=1000))
    else:
        await act(core, "delete", uid="user", cycle_id=row["cycle_id"])
        if later == "new_cycle": await core.handle_event(event(text="排队"))
        else: await core.handle_event(event(kind="gift", paid=True, amount_milli=1000))
    before = await core.snapshot()
    assert not before["undo"]["available"]
    with pytest.raises(QueueError, match="无法安全撤销"): await act(core, "undo")
    assert await core.snapshot() == before


@pytest.mark.asyncio
async def test_undo_dedup_noop_and_failed_action_do_not_replace_history(core):
    request_id = uuid.uuid4().hex
    await act(core, "announcement", announcement="说明", request_id=request_id)
    await act(core, "announcement", announcement="说明", request_id=request_id)
    await act(core, "announcement", announcement="说明")
    with pytest.raises(QueueError): await act(core, "delete", uid="missing", cycle_id=1)
    request_id = uuid.uuid4().hex
    results = await asyncio.gather(*(act(core, "undo", request_id=request_id) for _ in range(30)))
    assert sum(not r["duplicate"] for r in results) == 1
    assert (await core.snapshot())["announcement"] == ""


@pytest.mark.asyncio
async def test_undo_transaction_rollback(core, monkeypatch):
    await core.handle_event(event(text="排队"))
    row = (await entries(core))["user"]
    await act(core, "delete", uid="user", cycle_id=row["cycle_id"])
    before = await core.snapshot()
    snapshot = core._snapshot
    def fail(): raise sqlite3.OperationalError("injected")
    monkeypatch.setattr(core, "_snapshot", fail)
    with pytest.raises(sqlite3.OperationalError): await act(core, "undo")
    monkeypatch.setattr(core, "_snapshot", snapshot)
    assert await core.snapshot() == before
    await act(core, "undo")
    assert (await entries(core))["user"] == row


@pytest.mark.asyncio
async def test_undo_racing_gift_never_loses_payment(core):
    await core.handle_event(event(text="排队 旧备注"))
    cycle = (await entries(core))["user"]["cycle_id"]
    await act(core, "note", uid="user", cycle_id=cycle, note="新备注")
    results = await asyncio.gather(
        core.handle_event(event(kind="gift", paid=True, amount_milli=5000)),
        act(core, "undo"), return_exceptions=True)
    row = (await entries(core))["user"]
    assert row["raw_amount_milli"] == 5000 and row["tier"] == "gift"
    assert row["cycle_id"] == cycle
    assert row["note"] == ("新备注" if isinstance(results[1], QueueError) else "旧备注")


def test_actions_do_not_require_confirmation():
    assert ActionBody(request_id="no-popup", action="clear_main", expected_revision=1)
    assert ActionBody(request_id="no-popup", action="delete", uid="user", cycle_id=1)
    assert ActionBody(request_id="no-popup", action="hold", uid="user", cycle_id=1)
    with pytest.raises(ValidationError):
        ActionBody(request_id="no-popup", action="delete", uid="user", cycle_id=1, confirm=True)
    page = Path(__file__).resolve().parents[1].joinpath("static/admin.html").read_text(encoding="utf-8")
    assert "window.confirm" not in page
    assert "confirm: true" not in page


@pytest.mark.asyncio
@pytest.mark.parametrize("captain, amount, buffered, tier, total", [
    (True, "198.123", 2000, "captain", 200123),
    (False, "3.001", 1999, "gift", 5000),
    (False, "1.001", 1000, "free", 2001),
    (True, "0", 0, "captain", 0),
    (False, "5", 0, "gift", 5000),
])
async def test_manual_add_payment_merges_buffer(core, captain, amount, buffered, tier, total):
    if buffered:
        await core.handle_event(event(kind="gift", paid=True, amount_milli=buffered))
    await act(core, "add", uid="user", nickname="手动用户", note="转账备注",
              captain=captain, amount=amount)
    row = (await entries(core))["user"]
    assert row["raw_amount_milli"] == total
    assert row["tier"] == tier
    assert row["note"] == "转账备注" and row["location"] == "main"
    assert not await sql(core, "SELECT * FROM pending_payments")


@pytest.mark.asyncio
async def test_manual_add_retains_pending_guard_rights(core):
    await act(core, "accepting", accepting=False)
    await core.handle_event(event(kind="guard", paid=True, amount_milli=198000))
    await act(core, "add", uid="user", nickname="", note="", captain=False, amount="2.001")
    row = (await entries(core))["user"]
    assert row["tier"] == "captain" and row["raw_amount_milli"] == 200001
    assert not await sql(core, "SELECT * FROM pending_payments")


@pytest.mark.asyncio
async def test_manual_add_overflow_rolls_back_and_keeps_buffer(core):
    await act(core, "accepting", accepting=False)
    await core.handle_event(event(kind="gift", paid=True, amount_milli=MAX_MILLI - 1))
    before = await core.snapshot()
    request_id = uuid.uuid4().hex
    with pytest.raises(QueueError, match="累计金额超出范围"):
        await act(core, "add", uid="user", nickname="", note="", captain=True,
                  amount="0.002", request_id=request_id)
    assert await core.snapshot() == before
    assert (await sql(core, "SELECT * FROM pending_payments"))[0]["raw_amount_milli"] == MAX_MILLI - 1
    assert not await sql(core, "SELECT * FROM processed_events WHERE event_id=?", (request_id,))
    await act(core, "add", uid="user", nickname="", note="", captain=False, amount="0.001")
    assert (await entries(core))["user"]["raw_amount_milli"] == MAX_MILLI


@pytest.mark.asyncio
async def test_set_payment_reorders_without_displacing_serving(core):
    await core.handle_event(event("serving", text="排队"))
    await act(core, "next", cycle_id=None)
    await core.handle_event(event("captain", text="排队", guard_level=3))
    await core.handle_event(event("gift", "gift", paid=True, amount_milli=5000))
    await core.handle_event(event("target", text="排队 原备注"))
    original = (await entries(core))["target"]
    cycle = original["cycle_id"]
    for captain, amount, tier, expected in [
        (True, "0", "captain", ["captain", "target", "gift"]),
        (True, "10.001", "captain", ["target", "captain", "gift"]),
        (False, "5.001", "gift", ["captain", "target", "gift"]),
        (False, "4.999", "free", ["captain", "gift", "target"]),
    ]:
        await act(core, "set_payment", uid="target", cycle_id=cycle,
                  captain=captain, amount=amount)
        snapshot = await core.snapshot()
        assert snapshot["serving"]["uid"] == "serving"
        assert [row["uid"] for row in snapshot["main"]] == expected
        current = (await entries(core))["target"]
        assert current["tier"] == tier
        assert current["raw_amount_milli"] == yuan_to_milli(amount)
        for key in ("location", "cycle_id", "enqueued_at", "note", "restore_seq", "manual_top_seq"):
            assert current[key] == original[key]
    assert (await entries(core))["target"]["effective_amount"] == "0"
    assert (await entries(core))["target"]["raw_amount"] == "4.999"


@pytest.mark.asyncio
@pytest.mark.parametrize("location", ["serving", "main", "hold", "restored", "manual_top"])
async def test_set_payment_preserves_location_cycle_and_priority(core, location):
    await core.handle_event(event(text="排队 保持备注", guard_level=3))
    initial = (await entries(core))["user"]
    cycle = initial["cycle_id"]
    if location == "serving":
        await act(core, "next", cycle_id=None)
    elif location in ("hold", "restored"):
        await act(core, "hold", uid="user", cycle_id=cycle)
        if location == "restored":
            await act(core, "restore", uid="user", cycle_id=cycle)
    elif location == "manual_top":
        await act(core, "top", uid="user", cycle_id=cycle)
    before = (await entries(core))["user"]
    await act(core, "set_payment", uid="user", cycle_id=cycle,
              captain=False, amount="6.123")
    after = (await entries(core))["user"]
    assert after["tier"] == "gift" and after["guard_level"] == 0 and after["raw_amount_milli"] == 6123
    for key in before:
        if key not in ("tier", "guard_level", "raw_amount_milli", "raw_amount", "effective_amount",
                       "effective_amount_milli", "updated_at"):
            assert after[key] == before[key]
    await act(core, "set_payment", uid="user", cycle_id=cycle,
              captain=True, amount="0")
    assert (await entries(core))["user"]["tier"] == "captain"
    assert (await entries(core))["user"]["guard_level"] == 3
    assert (await entries(core))["user"]["raw_amount_milli"] == 0


@pytest.mark.asyncio
async def test_hold_payment_cannot_become_free_and_failure_is_atomic(core):
    await act(core, "rules", allow_free_hold=False)
    await core.handle_event(event(kind="gift", paid=True, amount_milli=5000))
    cycle = (await entries(core))["user"]["cycle_id"]
    await act(core, "hold", uid="user", cycle_id=cycle)
    before = await core.snapshot()
    request_id = uuid.uuid4().hex
    with pytest.raises(QueueError, match="保留区用户必须保持舰长或达标付费身份"):
        await act(core, "set_payment", uid="user", cycle_id=cycle,
                  captain=False, amount="4.999", request_id=request_id)
    assert await core.snapshot() == before
    assert not await sql(core, "SELECT * FROM processed_events WHERE event_id=?", (request_id,))
    await act(core, "set_payment", uid="user", cycle_id=cycle, captain=True, amount="1.234")
    row = (await entries(core))["user"]
    assert row["tier"] == "captain" and row["raw_amount"] == "1.234"
    assert row["effective_amount"] == "0" and row["location"] == "hold"


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["add", "set_payment"])
@pytest.mark.parametrize("amount", ["", "bad", "NaN", "Infinity", "-0.001", "0.0001",
                                   format_yuan(MAX_MILLI + 1)])
async def test_manual_payment_invalid_amount_is_rejected(core, action, amount):
    await core.handle_event(event(text="排队"))
    cycle = (await entries(core))["user"]["cycle_id"]
    before = await core.snapshot()
    with pytest.raises(QueueError) as failure:
        await act(core, action, uid="new" if action == "add" else "user",
                  cycle_id=cycle, nickname="", note="", captain=False, amount=amount)
    assert failure.value.status == 422
    assert await core.snapshot() == before


@pytest.mark.asyncio
async def test_set_payment_rejects_stale_and_mismatched_cycles(core):
    await core.handle_event(event(text="排队"))
    old = (await entries(core))["user"]["cycle_id"]
    await act(core, "delete", uid="user", cycle_id=old)
    await core.handle_event(event(text="排队"))
    current = (await entries(core))["user"]["cycle_id"]
    for uid, cycle in [("user", old), ("other", current), ("user", None)]:
        before = await core.snapshot()
        with pytest.raises(QueueError, match="排队周期已变化"):
            await act(core, "set_payment", uid=uid, cycle_id=cycle, captain=True, amount="198")
        assert await core.snapshot() == before


@pytest.mark.asyncio
async def test_set_payment_concurrent_with_gifts_and_retry(core):
    await core.handle_event(event(text="排队"))
    cycle = (await entries(core))["user"]["cycle_id"]
    request_id = uuid.uuid4().hex
    jobs, payments, gifts = [], [], []
    for index in range(50):
        if index < 20:
            payments.append(len(jobs))
            jobs.append(act(core, "set_payment", uid="user", cycle_id=cycle,
                            captain=True, amount="10", request_id=request_id))
        gifts.append(len(jobs))
        jobs.append(core.handle_event(event(kind="gift", paid=True, amount_milli=100)))
    # 放置一笔先到的礼物，验证精确覆盖而不是再次累加目标金额。
    await core.handle_event(event(kind="gift", paid=True, amount_milli=1000))
    results = await asyncio.gather(*jobs)
    applied = [results[index] for index in payments if not results[index]["duplicate"]]
    assert len(applied) == 1
    set_revision = applied[0]["snapshot"]["revision"]
    later_gifts = sum(results[index]["snapshot"]["revision"] > set_revision for index in gifts)
    row = (await entries(core))["user"]
    assert row["tier"] == "captain"
    assert row["raw_amount_milli"] == 10000 + later_gifts * 100


def test_payment_action_model_requires_strict_uid_cycle_and_amount():
    values = dict(request_id="payment-test", action="set_payment", uid="user",
                  cycle_id=1, amount="5.001", captain=True)
    assert ActionBody(**values).amount == "5.001"
    assert ActionBody(request_id="payment-add", action="add", uid="user").amount == "0"
    for invalid in ({"uid": " "}, {"uid": 123}, {"cycle_id": None}, {"cycle_id": "1"},
                    {"cycle_id": True}, {"cycle_id": 0}, {"amount": 5},
                    {"amount": "1" * 33}, {"captain": "true"}):
        with pytest.raises(ValidationError):
            ActionBody(**(values | invalid))


@pytest.mark.asyncio
async def test_unchanged_note_only_advances_deduplication_sequence(core):
    await core.handle_event(event(text="排队 原备注"))
    before = await core.snapshot()
    row = (await entries(core))["user"]
    sequence = (await sql(core, "SELECT operation_seq FROM app_state WHERE id=1"))[0][0]
    request_id = uuid.uuid4().hex
    result = await act(core, "note", uid="user", cycle_id=row["cycle_id"],
                       note=row["note"], request_id=request_id)
    assert result["snapshot"] == before
    # 无变化备注不占用修改序号；新请求仅在记录去重时调用一次 _tick。
    assert (await sql(core, "SELECT operation_seq FROM app_state WHERE id=1"))[0][0] == sequence + 1
    assert len(await sql(core, "SELECT * FROM processed_events WHERE source='admin' AND event_id=?",
                         (request_id,))) == 1
    await act(core, "note", uid="user", cycle_id=row["cycle_id"],
              note=row["note"], request_id=request_id)
    assert (await sql(core, "SELECT operation_seq FROM app_state WHERE id=1"))[0][0] == sequence + 1


@pytest.mark.asyncio
async def test_note_update_in_serving_and_hold(core):
    await core.handle_event(event("s", text="排队 服务原备注", guard_level=3))
    await core.handle_event(event("h", text="排队 保留原备注", guard_level=3))
    await act(core, "next", cycle_id=None)
    rows = await entries(core)
    await act(core, "hold", uid="h", cycle_id=rows["h"]["cycle_id"])
    await act(core, "note", uid="s", cycle_id=rows["s"]["cycle_id"], note="服务新备注")
    await act(core, "note", uid="h", cycle_id=rows["h"]["cycle_id"], note="保留新备注")
    updated = await entries(core)
    assert updated["s"]["location"] == "serving" and updated["s"]["note"] == "服务新备注"
    assert updated["h"]["location"] == "hold" and updated["h"]["note"] == "保留新备注"


@pytest.mark.asyncio
async def test_display_theme_opacity_hold_count_persist_and_undo(core):
    before = await core.snapshot()
    assert before["display"]["theme"] == "starlight"
    assert before["display"]["opacity"] == 90
    assert before["display"]["hold_visible_count"] == 4
    await act(core, "display", overlay_font_size=26, overlay_visible_count=8,
              overlay_hold_visible_count=3, overlay_scroll_speed=30,
              overlay_theme="cyber", overlay_opacity=72)
    after = await core.snapshot()
    assert after["display"]["theme"] == "cyber"
    assert after["display"]["opacity"] == 72
    assert after["display"]["hold_visible_count"] == 3
    public = project_snapshot(after, "overlay")
    assert public["display"]["theme"] == "cyber"
    assert public["display"]["opacity"] == 72
    assert public["display"]["hold_visible_count"] == 3
    await core.close()
    await core.open()
    assert (await core.snapshot())["display"] == after["display"]
    await act(core, "undo")
    restored = await core.snapshot()
    assert restored["display"] == before["display"]


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("overlay_hold_visible_count", 0), ("overlay_hold_visible_count", 51),
    ("overlay_opacity", 29), ("overlay_opacity", 101),
    ("overlay_theme", "neon"),
])
async def test_display_extended_invalid_values_rejected(core, field, value):
    values = dict(overlay_font_size=23, overlay_visible_count=12,
                  overlay_hold_visible_count=4, overlay_scroll_speed=24,
                  overlay_theme="starlight", overlay_opacity=90)
    values[field] = value
    with pytest.raises(ValidationError):
        ActionBody(request_id="display-ext", action="display", **values)
    with pytest.raises(QueueError):
        await act(core, "display", **values)


@pytest.mark.asyncio
async def test_served_at_tracked_and_preserved_across_edits(core):
    await core.handle_event(event("u1", text="排队 初始", guard_level=3))
    assert (await entries(core))["u1"]["served_at"] is None
    await act(core, "next", cycle_id=None)
    serving = (await entries(core))["u1"]
    assert isinstance(serving["served_at"], int) and serving["served_at"] > 0
    assert "served_at" not in project_snapshot(await core.snapshot(), "overlay")["serving"]
    await act(core, "note", uid="u1", cycle_id=serving["cycle_id"], note="改备注")
    await act(core, "set_payment", uid="u1", cycle_id=serving["cycle_id"], captain=True, amount="10")
    after_edit = (await entries(core))["u1"]
    assert after_edit["served_at"] == serving["served_at"]
    await act(core, "hold", uid="u1", cycle_id=serving["cycle_id"])
    assert (await entries(core))["u1"]["served_at"] is None


@pytest.mark.asyncio
async def test_legacy_db_migrates_served_at_and_overlay_theme_columns(tmp_path):
    path = tmp_path / "legacy_v2.db"
    schema = Path(__file__).resolve().parents[1].joinpath("schema.sql").read_text(encoding="utf-8")
    stripped = "\n".join(
        line for line in schema.splitlines()
        if not any(col in line for col in (
            "overlay_hold_visible_count", "overlay_theme", "overlay_opacity", "served_at"
        ))
    )
    with sqlite3.connect(path) as db:
        db.executescript(stripped)
        db.execute("""
            INSERT INTO queue_entries
                (uid,nickname,tier,raw_amount_milli,location,enqueued_at,updated_at)
            VALUES ('s1','老服务位','captain',0,'serving',100,555)
        """)
    instance = QueueCore(path, {})
    await instance.open()
    try:
        snap = await instance.snapshot()
        assert snap["display"]["hold_visible_count"] == 4
        assert snap["display"]["theme"] == "starlight"
        assert snap["display"]["opacity"] == 90
        assert snap["serving"]["served_at"] == 555
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_overlay_allows_sameorigin_iframe_while_other_routes_deny(tmp_path):
    import httpx
    from app import app as fastapi_app

    cfg = {
        "database_path": str(tmp_path / "frame.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
    }
    fastapi_app.state.bootstrap_config = cfg
    try:
        async with fastapi_app.router.lifespan_context(fastapi_app):
            transport = httpx.ASGITransport(app=fastapi_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                r_overlay = await client.get("/overlay", params={"token": cfg["overlay_token"]})
                r_admin = await client.get("/admin", params={"token": cfg["admin_token"]})
                r_vue = await client.get("/static/vue.global.prod.js")
                assert r_overlay.status_code == 200
                assert r_overlay.headers["x-frame-options"] == "SAMEORIGIN"
                assert r_admin.status_code == 200
                assert r_admin.headers["x-frame-options"] == "DENY"
                assert r_vue.status_code == 200
    finally:
        if hasattr(fastapi_app.state, "bootstrap_config"):
            delattr(fastapi_app.state, "bootstrap_config")


@pytest.mark.asyncio
async def test_uvicorn_error_logger_suppresses_ws_token_info(tmp_path):
    import logging
    import uvicorn
    from app import app as fastapi_app

    # 先模拟真实启动时 uvicorn.Config -> dictConfig 将 uvicorn.error 重置回 INFO
    uvicorn.Config(fastapi_app)
    assert logging.getLogger("uvicorn.error").level == logging.INFO
    cfg = {
        "database_path": str(tmp_path / "log_level.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
    }
    fastapi_app.state.bootstrap_config = cfg
    try:
        async with fastapi_app.router.lifespan_context(fastapi_app):
            assert logging.getLogger("uvicorn.error").getEffectiveLevel() >= logging.WARNING
    finally:
        if hasattr(fastapi_app.state, "bootstrap_config"):
            delattr(fastapi_app.state, "bootstrap_config")


@pytest.mark.asyncio
async def test_startup_log_hides_fixed_token_and_shows_temp_token(tmp_path, monkeypatch, caplog):
    import json
    import logging
    from app import app as fastapi_app, load_config

    fixed_cfg_path = tmp_path / "fixed.json"
    fixed_cfg_path.write_text(json.dumps({
        "host": "127.0.0.1",
        "port": 8000,
        "database_path": str(tmp_path / "fixed.db"),
        "adapter": "mock",
        "admin_token": "fixed-secret-admin-token-999",
        "overlay_token": "fixed-secret-overlay-token-9",
    }), encoding="utf-8")
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(fixed_cfg_path))
    fixed_cfg = load_config()
    assert fixed_cfg["_generated_admin_token"] is False

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="app"):
        fastapi_app.state.bootstrap_config = fixed_cfg
        try:
            async with fastapi_app.router.lifespan_context(fastapi_app):
                pass
        finally:
            if hasattr(fastapi_app.state, "bootstrap_config"):
                delattr(fastapi_app.state, "bootstrap_config")
    fixed_msgs = [r.getMessage() for r in caplog.records if "管理入口：" in r.getMessage()]
    assert len(fixed_msgs) == 1
    assert "令牌已按 config.json 固定" in fixed_msgs[0]
    assert "token=" not in fixed_msgs[0]
    assert "fixed-secret-admin-token-999" not in fixed_msgs[0]

    # 临时令牌模式（无配置文件）仍打印带 token= 的入口，方便发现本次临时令牌
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(tmp_path / "missing.json"))
    temp_cfg = load_config()
    temp_cfg["database_path"] = str(tmp_path / "temp.db")
    assert temp_cfg["_generated_admin_token"] is True

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="app"):
        fastapi_app.state.bootstrap_config = temp_cfg
        try:
            async with fastapi_app.router.lifespan_context(fastapi_app):
                pass
        finally:
            if hasattr(fastapi_app.state, "bootstrap_config"):
                delattr(fastapi_app.state, "bootstrap_config")
    temp_msgs = [r.getMessage() for r in caplog.records if "管理入口：" in r.getMessage()]
    assert len(temp_msgs) == 1
    assert f"token={temp_cfg['admin_token']}" in temp_msgs[0]


@pytest.mark.asyncio
async def test_admin_shutdown_returns_409_when_callback_unavailable(tmp_path):
    import httpx
    from app import app as fastapi_app

    cfg = {
        "database_path": str(tmp_path / "shutdown_409.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
    }
    fastapi_app.state.bootstrap_config = cfg
    if hasattr(fastapi_app.state, "shutdown_callback"):
        delattr(fastapi_app.state, "shutdown_callback")
    try:
        async with fastapi_app.router.lifespan_context(fastapi_app):
            transport = httpx.ASGITransport(app=fastapi_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                r = await client.post("/api/admin/shutdown",
                                      headers={"Authorization": f"Bearer {cfg['admin_token']}"})
                assert r.status_code == 409
    finally:
        if hasattr(fastapi_app.state, "bootstrap_config"):
            delattr(fastapi_app.state, "bootstrap_config")


@pytest.mark.asyncio
async def test_undo_rejects_conflicting_serving_user_without_integrity_error(core):
    await core.handle_event(event("s1", text="排队 服务一", guard_level=3))
    await act(core, "next", cycle_id=None)
    s1 = (await entries(core))["s1"]
    await act(core, "next", cycle_id=s1["cycle_id"])
    assert (await core.snapshot())["undo"]["available"]
    # 用 sql() 直接在服务位插入记录之外的其他用户，模拟未来自动推进产生的冲突。
    await sql(core, """
        INSERT INTO queue_entries
            (uid,nickname,note,tier,raw_amount_milli,location,enqueued_at,updated_at,served_at)
        VALUES ('outsider','外部服务者','','free',0,'serving',100,100,100)
    """)
    snap = await core.snapshot()
    assert not snap["undo"]["available"]
    assert "服务位已有其他用户" in snap["undo"]["reason"]
    with pytest.raises(QueueError, match="服务位已有其他用户，无法撤销"):
        await act(core, "undo")


@pytest.mark.asyncio
async def test_admin_shutdown_endpoint(tmp_path):
    import httpx
    from app import app as fastapi_app

    cfg = {
        "database_path": str(tmp_path / "shutdown.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
        "idle_shutdown_seconds": 0,
    }
    triggered = []
    fastapi_app.state.bootstrap_config = cfg
    fastapi_app.state.shutdown_callback = lambda: triggered.append("shutdown")
    try:
        async with fastapi_app.router.lifespan_context(fastapi_app):
            transport = httpx.ASGITransport(app=fastapi_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                r_unauth = await client.post("/api/admin/shutdown",
                                             headers={"Authorization": f"Bearer {cfg['overlay_token']}"})
                assert r_unauth.status_code == 401
                assert not triggered
                r_ok = await client.post("/api/admin/shutdown",
                                         headers={"Authorization": f"Bearer {cfg['admin_token']}"})
                assert r_ok.status_code == 200
                assert r_ok.json() == {"status": "shutting_down"}
                await asyncio.sleep(0.35)
                assert triggered == ["shutdown"]
    finally:
        for attr in ("bootstrap_config", "shutdown_callback"):
            if hasattr(fastapi_app.state, attr):
                delattr(fastapi_app.state, attr)


def test_idle_ws_auto_shutdown(tmp_path):
    from threading import Event as ThreadEvent
    from fastapi.testclient import TestClient
    from app import app as fastapi_app

    cfg = {
        "database_path": str(tmp_path / "idle.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
        "idle_shutdown_seconds": 1,
    }
    triggered = []
    stopped = ThreadEvent()

    def shutdown_callback():
        triggered.append("shutdown")
        stopped.set()

    async def wait_until_disconnected():
        async def disconnected():
            while fastapi_app.state.active_ws != 0:
                await asyncio.sleep(0.01)
        await asyncio.wait_for(disconnected(), timeout=5)

    fastapi_app.state.bootstrap_config = cfg
    fastapi_app.state.shutdown_callback = shutdown_callback
    try:
        with TestClient(fastapi_app) as sync_client:
            with sync_client.websocket_connect(f"/ws?token={cfg['overlay_token']}") as ws:
                assert ws.receive_json()["type"] == "snapshot"
            sync_client.portal.call(wait_until_disconnected)
            with sync_client.websocket_connect(f"/ws?token={cfg['admin_token']}") as ws2:
                assert ws2.receive_json()["type"] == "snapshot"
                time.sleep(1.1)
                assert not triggered  # 仍有活跃连接时不自动关闭
            sync_client.portal.call(wait_until_disconnected)
            assert stopped.wait(timeout=5), "断连后的空闲关闭回调未按时触发"
            assert triggered == ["shutdown"]
    finally:
        for attr in ("bootstrap_config", "shutdown_callback"):
            if hasattr(fastapi_app.state, attr):
                delattr(fastapi_app.state, attr)


@pytest.mark.asyncio
async def test_uid_whitespace_normalized_and_nickname_cleaned(core):
    from app import SimulateBody

    with pytest.raises(ValidationError):
        ActionBody(request_id="blank-uid-1", action="add", uid="   ")
    with pytest.raises(ValidationError):
        SimulateBody(request_id="blank-uid-2", kind="danmaku", uid="   ")

    add_body = ActionBody(request_id="norm-add-1", action="add", uid=" u1 ",
                          nickname="  \t\r\n ", note="备注", amount="0")
    assert add_body.uid == "u1"
    await core.action(add_body.model_dump())

    sim_body = SimulateBody(request_id="norm-sim-1", kind="danmaku", uid=" u2 ",
                            nickname="\u202e坏\n昵称", text="排队 测试")
    assert sim_body.uid == "u2"
    ev = Event(kind="danmaku", source="test", event_id=uuid.uuid4().hex,
               uid=" u2 ", nickname="\u202e坏\n昵称", text="排队 测试")
    assert ev.uid == "u2"
    await core.handle_event(ev)

    # u1 收到真实礼物应匹配同一 UID 合并累计，不产生重复条目
    await core.handle_event(event("u1", "gift", paid=True, amount_milli=6000))
    rows = await entries(core)
    assert set(rows) == {"u1", "u2"}
    assert rows["u1"]["nickname"] == "u1"
    assert rows["u1"]["tier"] == "gift" and rows["u1"]["raw_amount_milli"] == 6000
    assert rows["u2"]["nickname"] == "坏昵称"

    # 复合 Emoji 中的 ZWJ(U+200D) / ZWNJ(U+200C) 在备注与昵称清洗中必须保留，控制字符仍剔除
    family = "👨\u200d👩\u200d👧"
    heart_fire = "❤️\u200d🔥"
    zwnj_text = "测试\u200c文本"
    assert core._note(f"{family}\x00\n") == family
    assert core._nickname(f"\u202e{heart_fire}", "u3") == heart_fire
    assert core._note(zwnj_text) == zwnj_text
    assert core._nickname("\u200d\u200c  ", "u4") == "u4"


@pytest.mark.asyncio
async def test_open_migrates_and_merges_legacy_whitespace_uids_idempotently(tmp_path):
    path = tmp_path / "legacy_ws_uid.db"
    schema = Path(__file__).resolve().parents[1].joinpath("schema.sql").read_text(encoding="utf-8")
    with sqlite3.connect(path) as db:
        db.executescript(schema)
        # 构造历史脏数据：同时含 " u1 "（较早入队、3元）和 "u1"（较晚入队、4元），以及同名 pending_payments（2元）
        db.execute("""
            INSERT INTO queue_entries
                (uid,nickname,note,tier,raw_amount_milli,location,enqueued_at,updated_at)
            VALUES (' u1 ','旧昵称','老备注','free',3000,'main',100,100),
                   ('u1','新昵称','','free',4000,'main',200,200),
                   (' u2 ','仅脏UID','','free',0,'main',300,300)
        """)
        db.execute("""
            INSERT INTO pending_payments
                (uid,nickname,raw_amount_milli,captain_pending,first_event_at,updated_at)
            VALUES ('u1','缓冲昵称',2000,0,150,250),
                   (' p1 ','缓冲A',1000,0,100,100),
                   ('p1','缓冲B',1500,0,200,200)
        """)

    c1 = QueueCore(path, {"min_gift_price": 5})
    await c1.open()
    try:
        rows = await entries(c1)
        assert set(rows) == {"u1", "u2"}
        assert rows["u1"]["raw_amount_milli"] == 9000
        assert rows["u1"]["tier"] == "gift"
        assert rows["u1"]["note"] == "老备注"
        assert rows["u1"]["enqueued_at"] == 100
        pending = await sql(c1, "SELECT uid, raw_amount_milli FROM pending_payments")
        assert [(r["uid"], r["raw_amount_milli"]) for r in pending] == [("p1", 2500)]
    finally:
        await c1.close()

    # 幂等性：再次 open() 不改变金额与条目数
    c2 = QueueCore(path, {"min_gift_price": 5})
    await c2.open()
    try:
        rows2 = await entries(c2)
        assert set(rows2) == {"u1", "u2"}
        assert rows2["u1"]["raw_amount_milli"] == 9000
        pending2 = await sql(c2, "SELECT uid, raw_amount_milli FROM pending_payments")
        assert [(r["uid"], r["raw_amount_milli"]) for r in pending2] == [("p1", 2500)]
    finally:
        await c2.close()


def test_ws_rapid_disconnect_never_leaks_or_raises_cancelled(tmp_path):
    from fastapi.testclient import TestClient
    from app import app as fastapi_app

    cfg = {
        "database_path": str(tmp_path / "ws_stress.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
    }
    fastapi_app.state.bootstrap_config = cfg
    try:
        with TestClient(fastapi_app) as client:
            for _ in range(50):
                with client.websocket_connect(f"/ws?token={cfg['overlay_token']}") as ws:
                    assert ws.receive_json()["type"] == "snapshot"
            assert fastapi_app.state.active_ws == 0
            assert len(fastapi_app.state.ws_clients) == 0
            assert len(fastapi_app.state.core.subscribers) == 0
    finally:
        if hasattr(fastapi_app.state, "bootstrap_config"):
            delattr(fastapi_app.state, "bootstrap_config")


@pytest.mark.asyncio
async def test_database_process_lock_blocks_concurrent_open_and_releases_on_close(tmp_path):
    path = tmp_path / "locked.db"
    first = QueueCore(path, {})
    second = QueueCore(path, {})
    await first.open()
    try:
        with pytest.raises(RuntimeError, match="已被其他排队机实例占用"):
            await second.open()
    finally:
        await first.close()
    # 关闭后锁应立即释放，新实例可正常接管
    await second.open()
    await second.close()


def test_overlay_main_limit_boundary_matches_readme(tmp_path):
    assert QueueCore(tmp_path / "ok1.db", {"overlay_main_limit": 1}).main_limit == 1
    assert QueueCore(tmp_path / "ok50.db", {"overlay_main_limit": 50}).main_limit == 50
    for invalid in (0, 51, 500, -1, True):
        with pytest.raises(ValueError, match="overlay_main_limit 必须为 1 至 50"):
            QueueCore(tmp_path / "bad.db", {"overlay_main_limit": invalid})


@pytest.mark.asyncio
async def test_cancel_command_exits_main_and_hold_but_not_serving_and_works_while_paused(core):
    from adapters.base import parse_cancel_command

    for ok in ("取消排队", "退队", "取消排队 ", "退队　"):
        assert parse_cancel_command(ok) is True
    for bad in ("怎么退队", "取消排队吗", " 退队", "退队 123", "排队"):
        assert parse_cancel_command(bad) is False

    await core.handle_event(event("s1", text="排队 服务", guard_level=3))
    await core.handle_event(event("m1", text="排队 等待"))
    await core.handle_event(event("m1", "gift", paid=True, amount_milli=8000))
    await core.handle_event(event("h1", text="排队 保留", guard_level=3))
    await act(core, "next", cycle_id=None)
    rows = await entries(core)
    await act(core, "hold", uid="h1", cycle_id=rows["h1"]["cycle_id"])

    # 服务位不可自助退队
    before = await core.snapshot()
    await core.handle_event(event("s1", text="退队"))
    assert await core.snapshot() == before

    # 等待区可自助退队，结束后再排金额归零
    await core.handle_event(event("m1", text="取消排队"))
    assert "m1" not in await entries(core)
    await core.handle_event(event("m1", text="排队 重排"))
    assert (await entries(core))["m1"]["raw_amount_milli"] == 0
    assert (await entries(core))["m1"]["tier"] == "free"

    # 暂停接收期间，保留区用户仍可自助退队
    await act(core, "accepting", accepting=False)
    await core.handle_event(event("h1", text="退队　"))
    assert "h1" not in await entries(core)


@pytest.mark.asyncio
async def test_guard_hierarchy_governor_admiral_captain_sorting_upgrade_and_manual_edit(core):
    # 即使舰长金额更高，排序仍遵循 总督(1) > 提督(2) > 舰长(3) > 礼物 > 免费
    await core.handle_event(event("free1", text="排队"))
    await core.handle_event(event("gift1", "gift", paid=True, amount_milli=500_000))
    await core.handle_event(event("cap_high", "guard", paid=True, amount_milli=300_000, guard_level=3))
    await core.handle_event(event("cap_low", "guard", paid=True, amount_milli=198_000, guard_level=3))
    await core.handle_event(event("admiral1", "guard", paid=True, amount_milli=10_000, guard_level=2))
    await core.handle_event(event("gov1", "guard", paid=True, amount_milli=5_000, guard_level=1))

    snap = await core.snapshot()
    assert [r["uid"] for r in snap["main"]] == [
        "gov1", "admiral1", "cap_high", "cap_low", "gift1", "free1"
    ]
    assert snap["stats"] == {"captain": 4, "gift": 1}
    assert snap["guard_stats"] == {"governor": 1, "admiral": 1, "captain": 2}
    public = project_snapshot(snap, "overlay")
    assert public["guard_stats"] == {"governor": 1, "admiral": 1, "captain": 2}
    assert public["main"][0]["guard_level"] == 1
    assert public["main"][1]["guard_level"] == 2

    # 同周期内只升不降：舰长升级提督成功，后续低级弹幕不会降级
    await core.handle_event(event("cap_low", "guard", paid=True, amount_milli=1998_000, guard_level=2))
    await core.handle_event(event("cap_low", text="排队 改备注", guard_level=3))
    assert (await entries(core))["cap_low"]["guard_level"] == 2

    # 管理端手动添加与改身份支持 guard_level，且兼容旧版仅传 captain=True
    await act(core, "add", uid="manual_gov", nickname="手动总督", note="", captain=True, guard_level=1, amount="0")
    await act(core, "add", uid="manual_legacy", nickname="兼容舰长", note="", captain=True, amount="0")
    rows = await entries(core)
    assert rows["manual_gov"]["guard_level"] == 1
    assert rows["manual_legacy"]["guard_level"] == 3
    await act(core, "set_payment", uid="manual_legacy", cycle_id=rows["manual_legacy"]["cycle_id"],
              captain=True, guard_level=2, amount="20")
    assert (await entries(core))["manual_legacy"]["guard_level"] == 2


@pytest.mark.asyncio
async def test_queue_requirement_gates_free_danmaku_exempts_paid_and_persists_with_undo(core):
    await core.handle_event(event("early", text="排队 原备注"))

    # 仅粉丝团（有牌）
    await act(core, "queue_requirement", queue_requirement="medal")
    await core.handle_event(Event(kind="danmaku", source="test", event_id="m-no",
                                  uid="u_nomedal", nickname="路人", text="排队"))
    await core.handle_event(Event(kind="danmaku", source="test", event_id="m-yes",
                                  uid="u_medal", nickname="粉丝", text="排队", fans_medal_level=3))
    rows = await entries(core)
    assert "u_nomedal" not in rows and "u_medal" in rows

    # 仅点亮灯牌（佩戴中）；大航海与付费礼物/SC 豁免
    await act(core, "queue_requirement", queue_requirement="medal_wearing")
    await core.handle_event(Event(kind="danmaku", source="test", event_id="w-no",
                                  uid="u_unworn", nickname="未戴牌", text="排队",
                                  fans_medal_level=10, fans_medal_wearing=False))
    await core.handle_event(Event(kind="danmaku", source="test", event_id="w-yes",
                                  uid="u_worn", nickname="亮灯牌", text="排队",
                                  fans_medal_level=1, fans_medal_wearing=True))
    await core.handle_event(Event(kind="danmaku", source="test", event_id="w-cap",
                                  uid="u_cap_ok", nickname="舰长豁免", text="排队", guard_level=3))
    # 已在队用户不受门槛收紧影响，仍可更新备注
    await core.handle_event(event("early", text="排队 更新后"))
    rows = await entries(core)
    assert "u_unworn" not in rows and "u_worn" in rows and "u_cap_ok" in rows
    assert rows["early"]["note"] == "更新后"

    # 仅大航海；付费礼物与 SC 依然允许插队
    await act(core, "queue_requirement", queue_requirement="guard")
    await core.handle_event(Event(kind="danmaku", source="test", event_id="g-no",
                                  uid="u_fan_blocked", nickname="灯牌被拦", text="排队",
                                  fans_medal_level=20, fans_medal_wearing=True))
    await core.handle_event(event("u_gift_ok", "gift", paid=True, amount_milli=5000))
    await core.handle_event(Event(kind="super_chat", source="test", event_id="sc-ok",
                                  uid="u_sc_ok", nickname="SC老板", text="排队 插个队",
                                  paid=True, amount_milli=30000))
    rows = await entries(core)
    assert "u_fan_blocked" not in rows and "u_gift_ok" in rows and "u_sc_ok" in rows

    # 持久化与撤销
    await core.close()
    await core.open()
    assert (await core.snapshot())["queue_requirement"] == "guard"
    await act(core, "undo")
    assert (await core.snapshot())["queue_requirement"] == "medal_wearing"


@pytest.mark.asyncio
async def test_super_chat_billing_note_autofill_and_pause_buffer(core):
    # 未入队发 SC：自动入队 + 文本当备注
    await core.handle_event(Event(kind="super_chat", source="test", event_id="sc1",
                                  uid="sc_new", nickname="SC一", text="想玩一局上单",
                                  paid=True, amount_milli=30000))
    # SC 含“排队 备注”自动去掉前缀
    await core.handle_event(Event(kind="super_chat", source="test", event_id="sc2",
                                  uid="sc_cmd", nickname="SC二", text="排队 玩打野",
                                  paid=True, amount_milli=30000))
    # 已在队且已有备注：SC 只累计金额，不覆盖已有备注
    await core.handle_event(event("has_note", text="排队 原游戏ID"))
    await core.handle_event(Event(kind="super_chat", source="test", event_id="sc3",
                                  uid="has_note", nickname="老观众", text="主播加油",
                                  paid=True, amount_milli=30000))
    # 已在队且无备注：SC 自动补填备注
    await core.handle_event(event("no_note", text="排队"))
    await core.handle_event(Event(kind="super_chat", source="test", event_id="sc4",
                                  uid="no_note", nickname="无备注", text="补个游戏ID",
                                  paid=True, amount_milli=30000))

    rows = await entries(core)
    assert rows["sc_new"]["tier"] == "gift" and rows["sc_new"]["raw_amount_milli"] == 30000
    assert rows["sc_new"]["note"] == "想玩一局上单"
    assert rows["sc_cmd"]["note"] == "玩打野"
    assert rows["has_note"]["note"] == "原游戏ID" and rows["has_note"]["raw_amount_milli"] == 30000
    assert rows["no_note"]["note"] == "补个游戏ID" and rows["no_note"]["raw_amount_milli"] == 30000

    # 暂停期间发 SC，恢复接收后金额与备注均保留
    await act(core, "accepting", accepting=False)
    await core.handle_event(Event(kind="super_chat", source="test", event_id="sc5",
                                  uid="sc_paused", nickname="暂停SC", text="等会儿打",
                                  paid=True, amount_milli=50000, guard_level=2))
    assert "sc_paused" not in await entries(core)
    await act(core, "accepting", accepting=True)
    paused_row = (await entries(core))["sc_paused"]
    assert paused_row["tier"] == "captain" and paused_row["guard_level"] == 2
    assert paused_row["raw_amount_milli"] == 50000 and paused_row["note"] == "等会儿打"


@pytest.mark.asyncio
async def test_legacy_db_migrates_guard_level_and_queue_requirement(tmp_path):
    import shutil

    path = tmp_path / "legacy_v3.db"
    schema = Path(__file__).resolve().parents[1].joinpath("schema.sql").read_text(encoding="utf-8")
    schema = schema.split("-- 主播手动授予的大航海有效期")[0]
    stripped = "\n".join(
        line for line in schema.splitlines()
        if not any(col in line for col in (
            "queue_requirement", "guard_level", "note_pending"
        ))
    )
    with sqlite3.connect(path) as db:
        db.executescript(stripped)
        db.execute("""
            INSERT INTO queue_entries
                (uid,nickname,tier,raw_amount_milli,location,enqueued_at,updated_at)
            VALUES ('old_cap','旧舰长','captain',0,'main',100,100)
        """)
        db.execute("""
            INSERT INTO pending_payments
                (uid,nickname,raw_amount_milli,captain_pending,first_event_at,updated_at)
            VALUES ('old_pend','旧缓冲',2000,1,100,100)
        """)
    c = QueueCore(path, {})
    await c.open()
    try:
        snap = await c.snapshot()
        assert snap["queue_requirement"] == "all"
        rows = await entries(c)
        assert rows["old_cap"]["guard_level"] == 3
        assert rows["old_pend"]["guard_level"] == 3
        assert rows["old_pend"]["raw_amount_milli"] == 2000
    finally:
        await c.close()

    # 若本地存在 trial.db，复制副本验证平滑升级不丢原数据（绝不触碰原库）
    trial = Path(__file__).resolve().parents[1] / "trial.db"
    if trial.is_file():
        copy_path = tmp_path / "trial_copy.db"
        shutil.copyfile(trial, copy_path)
        tc = QueueCore(copy_path, {})
        await tc.open()
        try:
            tsnap = await tc.snapshot()
            assert tsnap["queue_requirement"] == "all"
            assert tsnap["serving"] is None or "guard_level" in tsnap["serving"]
        finally:
            await tc.close()


@pytest.mark.asyncio
async def test_manual_guard_durations_expiration_revoke_and_undo(tmp_path):
    path = tmp_path / "manual_guard_ttl.db"
    c = QueueCore(path, {})
    await c.open()
    try:
        # 手动添加：舰长 30 天、提督 180 天、总督永久
        await act(c, "add", uid="mg_cap", nickname="手舰", note="", captain=True, guard_level=3, amount="0")
        await act(c, "add", uid="mg_adm", nickname="手提", note="", captain=True, guard_level=2, amount="0")
        await act(c, "add", uid="mg_gov", nickname="手总", note="", captain=True, guard_level=1, amount="0")
        rows = await entries(c)
        assert rows["mg_cap"]["manual_guard"]["expires_at"] is not None
        assert rows["mg_adm"]["manual_guard"]["expires_at"] is not None
        assert rows["mg_gov"]["manual_guard"]["expires_at"] is None
        cap_exp = rows["mg_cap"]["manual_guard"]["expires_at"]
        adm_exp = rows["mg_adm"]["manual_guard"]["expires_at"]
        assert abs((adm_exp - cap_exp) - 150 * 86400 * 1000) < 5000
        # 展示页不暴露 manual_guard 内部字段
        public = project_snapshot(await c.snapshot(), "overlay")
        assert all("manual_guard" not in item for item in public["main"])

        # 清空队列并开启“仅大航海”准入，三人发免费弹幕仍可自动按对应等级入队
        snap = await c.snapshot()
        await act(c, "clear_main", expected_revision=snap["revision"])
        await act(c, "queue_requirement", queue_requirement="guard")
        for uid in ("mg_cap", "mg_adm", "mg_gov"):
            await c.handle_event(event(uid, text="排队 再次上车"))
        snap2 = await c.snapshot()
        assert [r["uid"] for r in snap2["main"]] == ["mg_gov", "mg_adm", "mg_cap"]
        assert [r["guard_level"] for r in snap2["main"]] == [1, 2, 3]

        # 模拟 31 天后：舰长过期、提督与总督仍有效
        await sql(c, "UPDATE manual_guards SET expires_at = expires_at - ? WHERE expires_at IS NOT NULL",
                  (31 * 86400 * 1000,))
        await act(c, "queue_requirement", queue_requirement="all")
        await act(c, "clear_main", expected_revision=(await c.snapshot())["revision"])
        for uid in ("mg_cap", "mg_adm", "mg_gov"):
            await c.handle_event(event(uid, text="排队 31天后"))
        r31 = await entries(c)
        assert r31["mg_cap"]["tier"] == "free" and r31["mg_cap"]["guard_level"] == 0
        assert r31["mg_adm"]["tier"] == "captain" and r31["mg_adm"]["guard_level"] == 2
        assert r31["mg_gov"]["tier"] == "captain" and r31["mg_gov"]["guard_level"] == 1

        # 再模拟 160 天后（累计 191 天）：提督也过期，仅总督永久维持
        await sql(c, "UPDATE manual_guards SET expires_at = expires_at - ? WHERE expires_at IS NOT NULL",
                  (160 * 86400 * 1000,))
        await act(c, "clear_main", expected_revision=(await c.snapshot())["revision"])
        for uid in ("mg_adm", "mg_gov"):
            await c.handle_event(event(uid, text="排队 191天后"))
        r191 = await entries(c)
        assert r191["mg_adm"]["tier"] == "free" and r191["mg_adm"]["guard_level"] == 0
        assert r191["mg_gov"]["tier"] == "captain" and r191["mg_gov"]["guard_level"] == 1

        # 改回普通观众可撤销永久总督，且“撤销上一步”可原子恢复永久总督
        gov_cid = r191["mg_gov"]["cycle_id"]
        await act(c, "set_payment", uid="mg_gov", cycle_id=gov_cid, captain=False, guard_level=0, amount="0")
        assert (await entries(c))["mg_gov"]["tier"] == "free"
        assert (await entries(c))["mg_gov"]["manual_guard"] is None
        await act(c, "undo")
        assert (await entries(c))["mg_gov"]["guard_level"] == 1
        assert (await entries(c))["mg_gov"]["manual_guard"]["expires_at"] is None
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_hold_title_rename_default_persist_overlay_and_undo(tmp_path):
    path = tmp_path / "hold_title.db"
    c = QueueCore(path, {})
    await c.open()
    try:
        assert (await c.snapshot())["display"]["hold_title"] == "过号保留区"
        await act(c, "hold_title", hold_title="VIP 老板寄存区")
        snap = await c.snapshot()
        assert snap["display"]["hold_title"] == "VIP 老板寄存区"
        assert project_snapshot(snap, "overlay")["display"]["hold_title"] == "VIP 老板寄存区"

        # 持久化与撤销
        await c.close()
        await c.open()
        assert (await c.snapshot())["display"]["hold_title"] == "VIP 老板寄存区"
        await act(c, "undo")
        assert (await c.snapshot())["display"]["hold_title"] == "过号保留区"

        # 留空恢复默认名称
        await act(c, "hold_title", hold_title="自定义区")
        assert (await c.snapshot())["display"]["hold_title"] == "自定义区"
        await act(c, "hold_title", hold_title="   ")
        assert (await c.snapshot())["display"]["hold_title"] == "过号保留区"
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_undo_blocked_after_threshold_change_and_allows_same_session_legacy_hold(tmp_path):
    import json

    path = tmp_path / "undo_threshold.db"
    c1 = QueueCore(path, {"min_gift_price": 5})
    await c1.open()
    try:
        await act(c1, "add", uid="u1", nickname="U1", note="", captain=False, amount="5")
        await act(c1, "add", uid="h1", nickname="H1", note="", captain=False, amount="5")
        rows = await entries(c1)
        await act(c1, "hold", uid="h1", cycle_id=rows["h1"]["cycle_id"])
        await act(c1, "delete", uid="u1", cycle_id=rows["u1"]["cycle_id"])
    finally:
        await c1.close()

    # 提高门槛重启：跨门槛撤销旧的 queue_entries 操作应被拦截
    c2 = QueueCore(path, {"min_gift_price": 10})
    await c2.open()
    try:
        snap = await c2.snapshot()
        assert not snap["undo"]["available"]
        assert "礼物门槛已变更" in snap["undo"]["reason"]
        with pytest.raises(QueueError, match="礼物门槛已变更"):
            await act(c2, "undo")

        # 兼容旧库：移除 undo_action 中的 threshold 字段后，同样拦截违规 gift 恢复
        raw = (await sql(c2, "SELECT payload FROM undo_action WHERE id=1"))[0][0]
        legacy = json.loads(raw)
        legacy.pop("threshold", None)
        await sql(c2, "UPDATE undo_action SET payload=? WHERE id=1", (json.dumps(legacy),))
        c2._undo_cache = None
        assert not (await c2.snapshot())["undo"]["available"]
        with pytest.raises(QueueError, match="礼物门槛已变更"):
            await act(c2, "undo")

        # 同一运行期间，历史保留用户恢复到主队列后改备注再撤销（门槛未变）仍可正常撤销
        h1_cid = (await entries(c2))["h1"]["cycle_id"]
        await act(c2, "restore", uid="h1", cycle_id=h1_cid)
        await act(c2, "note", uid="h1", cycle_id=h1_cid, note="新备注")
        assert (await c2.snapshot())["undo"]["available"]
        await act(c2, "undo")
        assert (await entries(c2))["h1"]["note"] == ""
    finally:
        await c2.close()


def test_ws_subscribe_failure_does_not_leak_active_ws(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from app import app as fastapi_app

    cfg = {
        "database_path": str(tmp_path / "ws_leak.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
    }
    fastapi_app.state.bootstrap_config = cfg
    try:
        with TestClient(fastapi_app) as client:
            async def boom():
                raise RuntimeError("subscribe failed")
            monkeypatch.setattr(fastapi_app.state.core, "subscribe", boom)
            try:
                with client.websocket_connect(f"/ws?token={cfg['overlay_token']}") as ws:
                    ws.receive_text()
            except Exception:
                pass
            assert fastapi_app.state.active_ws == 0
            assert len(fastapi_app.state.ws_clients) == 0
            assert not fastapi_app.state.had_ws_client
    finally:
        if hasattr(fastapi_app.state, "bootstrap_config"):
            delattr(fastapi_app.state, "bootstrap_config")


@pytest.mark.asyncio
async def test_shutdown_timeout_protects_against_stalled_ws(tmp_path):
    import httpx
    from app import app as fastapi_app

    cfg = {
        "database_path": str(tmp_path / "stalled_ws.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
    }
    triggered = asyncio.Event()

    class StalledWS:
        async def close(self, code=1000):
            await asyncio.Event().wait()

    fastapi_app.state.bootstrap_config = cfg
    fastapi_app.state.shutdown_callback = triggered.set
    try:
        async with fastapi_app.router.lifespan_context(fastapi_app):
            fastapi_app.state.ws_clients.add(StalledWS())
            transport = httpx.ASGITransport(app=fastapi_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                r = await client.post("/api/admin/shutdown",
                                      headers={"Authorization": f"Bearer {cfg['admin_token']}"})
                assert r.status_code == 200
            await asyncio.wait_for(triggered.wait(), timeout=2.5)
    finally:
        for attr in ("bootstrap_config", "shutdown_callback"):
            if hasattr(fastapi_app.state, attr):
                delattr(fastapi_app.state, attr)


@pytest.mark.asyncio
async def test_setup_wizard_qr_login_persist_and_hot_swap_adapter(tmp_path, monkeypatch):
    import json
    import httpx
    import adapters.bilibili_web as bw_mod
    from app import app as fastapi_app

    cfg_path = tmp_path / "config.json"
    cfg = {
        "database_path": str(tmp_path / "setup_wizard.db"),
        "adapter": "mock",
        "admin_token": "admin-token-12345678",
        "overlay_token": "overlay-token-123456",
        "host": "127.0.0.1",
        "port": 8000,
        "_needs_setup": True,
        "_config_path": str(cfg_path),
    }

    async def fake_qr_generate(client=None):
        return "qk-server-1", "https://example.invalid/scan", "data:image/svg+xml;utf8,<svg/>"

    async def fake_qr_poll(qrcode_key, client=None):
        assert qrcode_key == "qk-server-1"
        return {
            "status": "confirmed",
            "message": "ok",
            "sessdata": "super-secret-qr-sessdata",
            "buvid3": "qr-buvid3",
            "uid": 912345,
        }

    started_adapters = []

    class DummyWebAdapter:
        def __init__(self, sink, settings):
            if not str(settings.get("room_id", "")).strip().isdigit():
                raise ValueError("bilibili_web.room_id 必须是正整数房间号")
            self.settings = settings

        async def run(self):
            started_adapters.append(self.settings)
            await asyncio.Event().wait()

    monkeypatch.setattr(bw_mod, "qr_generate", fake_qr_generate)
    monkeypatch.setattr(bw_mod, "qr_poll", fake_qr_poll)
    monkeypatch.setattr(bw_mod, "BilibiliWebAdapter", DummyWebAdapter)

    fastapi_app.state.bootstrap_config = cfg
    try:
        async with fastapi_app.router.lifespan_context(fastapi_app):
            transport = httpx.ASGITransport(app=fastapi_app)
            admin_h = {"Authorization": f"Bearer {cfg['admin_token']}"}
            overlay_h = {"Authorization": f"Bearer {cfg['overlay_token']}"}
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # overlay token 被拒绝
                assert (await client.get("/api/admin/setup", headers=overlay_h)).status_code == 401

                # 首次状态 needs_setup=True
                r0 = await client.get("/api/admin/setup", headers=admin_h)
                assert r0.status_code == 200
                assert r0.json()["needs_setup"] is True

                # 发起扫码 + 轮询确认：返回中绝不泄露 sessdata
                r_start = await client.post("/api/admin/bilibili-web/qr-start", headers=admin_h)
                assert r_start.status_code == 200
                qr_id = r_start.json()["qr_id"]
                assert r_start.json()["svg_data_uri"].startswith("data:image/svg+xml;")

                r_poll = await client.get(f"/api/admin/bilibili-web/qr-poll?qr_id={qr_id}", headers=admin_h)
                assert r_poll.status_code == 200
                assert r_poll.json()["status"] == "confirmed"
                assert r_poll.json()["uid"] == 912345
                assert "super-secret-qr-sessdata" not in r_poll.text

                # 非法房间号返回 422 且不落盘、不破坏原任务
                old_task = fastapi_app.state.adapter_task
                r_bad = await client.post("/api/admin/setup", headers=admin_h, json={
                    "adapter": "bilibili_web", "room_id": "not-a-number", "qr_id": qr_id,
                })
                assert r_bad.status_code == 422
                assert not cfg_path.exists()
                assert fastapi_app.state.adapter_task is old_task

                # 合法长链接保存并热切换：落盘 config.json、清除 needs_setup、启动新适配器、响应不泄露 sessdata
                long_url = "https://live.bilibili.com/22637261?broadcast_type=0&is_room_feed=1&spm_id_from=333.999.live_users_card.0.click&live_from=86001"
                r_ok = await client.post("/api/admin/setup", headers=admin_h, json={
                    "adapter": "bilibili_web", "room_id": long_url, "qr_id": qr_id,
                })
                assert r_ok.status_code == 200
                body = r_ok.json()
                assert body["needs_setup"] is False
                assert body["adapter"] == "bilibili_web"
                assert body["bilibili_web"]["has_sessdata"] is True
                assert body["bilibili_web"]["uid"] == 912345
                assert "super-secret-qr-sessdata" not in r_ok.text
                await asyncio.sleep(0.05)

                assert fastapi_app.state.adapter_task is not old_task
                assert started_adapters and started_adapters[-1]["sessdata"] == "super-secret-qr-sessdata"

                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                assert saved["adapter"] == "bilibili_web"
                assert saved["admin_token"] == cfg["admin_token"]
                assert saved["overlay_token"] == cfg["overlay_token"]
                assert saved["bilibili_web"]["room_id"] == "22637261"
                assert saved["bilibili_web"]["sessdata"] == "super-secret-qr-sessdata"
                assert "_needs_setup" not in saved and "_config_path" not in saved

                # 手动粘贴整段 Cookie 应返回 422 友好拦截
                r_bad_cookie = await client.post("/api/admin/setup", headers=admin_h, json={
                    "adapter": "bilibili_web", "room_id": "22637261",
                    "sessdata": "SESSDATA=abc1234567890; bili_jct=xyz",
                })
                assert r_bad_cookie.status_code == 422
                csp = r_ok.headers.get("Content-Security-Policy", "")
                assert "connect-src 'self' ws://testserver" in csp
                assert "ws: wss:" not in csp
    finally:
        if hasattr(fastapi_app.state, "bootstrap_config"):
            delattr(fastapi_app.state, "bootstrap_config")


@pytest.mark.asyncio
async def test_audit_regressions_stale_payment_and_undo_aba(core):
    # 1. 编辑身份/金额期间收到新礼物：带旧 expected_updated_at 提交必须 409 拒绝且保留新金额
    await core.handle_event(event("viewer", "gift", paid=True, amount_milli=5000))
    opened_row = (await core.snapshot())["main"][0]
    await core.handle_event(event("viewer", "gift", paid=True, amount_milli=10000))
    assert (await core.snapshot())["main"][0]["raw_amount"] == "15"
    with pytest.raises(QueueError) as exc_info:
        await act(core, "set_payment", uid="viewer", cycle_id=opened_row["cycle_id"],
                  captain=True, guard_level=3, amount=opened_row["raw_amount"],
                  expected_updated_at=opened_row["updated_at"])
    assert exc_info.value.status == 409
    latest = (await core.snapshot())["main"][0]
    assert latest["raw_amount"] == "15" and latest["guard_level"] == 0
    # 用最新 updated_at 提交则成功
    await act(core, "set_payment", uid="viewer", cycle_id=latest["cycle_id"],
              captain=True, guard_level=3, amount=latest["raw_amount"],
              expected_updated_at=latest["updated_at"])
    assert (await core.snapshot())["main"][0]["guard_level"] == 3

    # 3. 撤销 ABA 检测：删除 -> 重排 -> 退队后不可复活旧付费周期
    row = (await core.snapshot())["main"][0]
    await act(core, "delete", uid="viewer", cycle_id=row["cycle_id"])
    await core.handle_event(event("viewer", text="排队 new-cycle"))
    await core.handle_event(event("viewer", text="退队"))
    snap = await core.snapshot()
    assert not snap["undo"]["available"]
    with pytest.raises(QueueError, match="无法安全撤销"):
        await act(core, "undo")


@pytest.mark.asyncio
async def test_guard_small_gift_does_not_auto_enqueue_and_amount_edit_preserves_non_manual_guard(core):
    # 1. 老舰长/手动大航海送 0.1 元小心心不应强制入队，仅累计缓冲；达标后入队保留大航海档位
    await core.handle_event(Event(
        kind="gift", source="test", event_id="tiny-guard-gift",
        uid="old_cap", nickname="老舰长", paid=True, amount_milli=100, guard_level=3,
    ))
    assert "old_cap" not in await entries(core)
    # 暂停->恢复也不会把 0.1 元小心心误塞进队列
    await act(core, "accepting", accepting=False)
    await act(core, "accepting", accepting=True)
    assert "old_cap" not in await entries(core)
    # 刷到满门槛 5 元后自动入队并定级为舰长
    await core.handle_event(Event(
        kind="gift", source="test", event_id="reach-guard-gift",
        uid="old_cap", nickname="老舰长", paid=True, amount_milli=4900, guard_level=3,
    ))
    row = (await entries(core))["old_cap"]
    assert row["tier"] == "captain" and row["guard_level"] == 3 and row["raw_amount_milli"] == 5000

    # 2. 对真实 B 站总督仅调整金额（未修改身份），不得误写入永久 manual_guards
    await core.handle_event(event("real_gov", "guard", paid=True, amount_milli=19998_000, guard_level=1))
    gov_row = (await entries(core))["real_gov"]
    assert gov_row["manual_guard"] is None
    await act(core, "set_payment", uid="real_gov", cycle_id=gov_row["cycle_id"],
              captain=True, guard_level=1, amount="20000", expected_updated_at=gov_row["updated_at"])
    gov_after = (await entries(core))["real_gov"]
    assert gov_after["raw_amount_milli"] == 20000_000
    assert gov_after["manual_guard"] is None


def test_setup_redacts_log_tokens_and_https_public_url_csp(tmp_path):
    from fastapi.testclient import TestClient
    from app import app as fastapi_app

    cfg_path = tmp_path / "config.json"
    log_path = tmp_path / "live-queue.log"
    tok = "temp-admin-token-1234567890"
    log_path.write_text(f"INFO boot\nWARNING 管理页面地址: http://127.0.0.1:8000/admin?token={tok}\n", encoding="utf-8")

    cfg = {
        "database_path": str(tmp_path / "redact.db"),
        "adapter": "mock",
        "admin_token": tok,
        "overlay_token": "overlay-token-1234567890",
        "public_base_url": "https://queue.example.com",
        "host": "127.0.0.1",
        "port": 8000,
        "_needs_setup": True,
        "_config_path": str(cfg_path),
    }
    fastapi_app.state.bootstrap_config = cfg
    try:
        with TestClient(fastapi_app) as client:
            h = client.get("/health")
            assert h.status_code == 200 and h.json().get("service") == "live-queue"
            av = client.get("/static/author-avatar.jpg")
            assert av.status_code == 200 and av.headers.get("content-type", "").startswith("image/jpeg")
            assert "wss://queue.example.com" in h.headers.get("Content-Security-Policy", "")
            r = client.post("/api/admin/setup", headers={"Authorization": f"Bearer {tok}"}, json={"adapter": "mock"})
            assert r.status_code == 200
            assert tok not in log_path.read_text(encoding="utf-8")
    finally:
        if hasattr(fastapi_app.state, "bootstrap_config"):
            delattr(fastapi_app.state, "bootstrap_config")


@pytest.mark.asyncio
async def test_custom_rules_medal_level_gift_priority_named_gift_and_blind_box_modes(tmp_path):
    path = tmp_path / "rules.db"
    c = QueueCore(path, {"min_gift_price": 5})
    await c.open()
    try:
        # 1. 组合弹幕限制：加入粉丝团 + 灯牌等级 >= 5 + 关注开关
        await act(c, "rules", require_follow=True, require_medal=True, require_medal_wearing=False,
                  require_medal_level=5, require_guard=False)
        await c.handle_event(Event(kind="danmaku", source="test", event_id="lv3",
                                   uid="u_lv3", nickname="3级牌", text="排队", fans_medal_level=3))
        await c.handle_event(Event(kind="danmaku", source="test", event_id="lv5",
                                   uid="u_lv5", nickname="5级牌", text="排队", fans_medal_level=5))
        await c.handle_event(Event(kind="danmaku", source="test", event_id="cap_exempt",
                                   uid="u_cap", nickname="舰长豁免", text="排队", guard_level=3))
        rows = await entries(c)
        assert "u_lv3" not in rows and "u_lv5" in rows and "u_cap" in rows

        # 2. 关闭礼物插队总开关：主队列免费用户送礼或改金额不升 gift；但保留区既有 gift 用户改达标金额可正常保存
        await c.handle_event(Event(kind="gift", source="test", event_id="g_hold_pre",
                                   uid="u_hold_gift", nickname="保留老板", paid=True, amount_milli=10_000))
        hg_row = (await entries(c))["u_hold_gift"]
        await act(c, "hold", uid="u_hold_gift", cycle_id=hg_row["cycle_id"])
        await act(c, "rules", gift_priority_enabled=False)
        await c.handle_event(Event(kind="gift", source="test", event_id="g_off_new",
                                   uid="u_big_off", nickname="关闭插队老板", paid=True, amount_milli=100_000))
        await c.handle_event(Event(kind="gift", source="test", event_id="g_off_in",
                                   uid="u_lv5", nickname="5级牌", paid=True, amount_milli=100_000))
        rows = await entries(c)
        assert "u_big_off" not in rows
        assert rows["u_lv5"]["tier"] == "free" and rows["u_lv5"]["raw_amount_milli"] == 100_000
        await act(c, "set_payment", uid="u_lv5", cycle_id=rows["u_lv5"]["cycle_id"],
                  captain=False, guard_level=0, amount="200", expected_updated_at=rows["u_lv5"]["updated_at"])
        assert (await entries(c))["u_lv5"]["tier"] == "free"
        # 保留区既有 gift 用户记录更高金额不受总开关关闭影响
        hg_cur = (await entries(c))["u_hold_gift"]
        await act(c, "set_payment", uid="u_hold_gift", cycle_id=hg_cur["cycle_id"],
                  captain=False, guard_level=0, amount="50", expected_updated_at=hg_cur["updated_at"])
        assert (await entries(c))["u_hold_gift"]["raw_amount_milli"] == 50_000
        assert (await entries(c))["u_hold_gift"]["tier"] == "gift"

        # 3. 同时开启金额门槛（10元）+ 指定礼物（小花花, 心动盲盒）：满足任一即可插队
        await act(c, "rules", gift_priority_enabled=True, gift_amount_enabled=True, min_gift_price="10",
                  gift_name_enabled=True, priority_gift_names=["小花花", "心动盲盒"], blind_box_mode="cost")
        # 送 0.1 元指定礼物「小花花」直接插队且有效金额显示 0.1 元
        await c.handle_event(Event(kind="gift", source="test", event_id="g_named",
                                   uid="u_flower", nickname="花花", paid=True, amount_milli=100, gift_name="小花花"))
        # 送 10 元非指定礼物也插队
        await c.handle_event(Event(kind="gift", source="test", event_id="g_amt",
                                   uid="u_amt10", nickname="十元", paid=True, amount_milli=10_000, gift_name="礼花"))
        # 送 5 元非指定礼物不足 10 元不插队
        await c.handle_event(Event(kind="gift", source="test", event_id="g_amt5",
                                   uid="u_amt5", nickname="五元", paid=True, amount_milli=5_000, gift_name="礼花"))
        rows = await entries(c)
        assert rows["u_flower"]["tier"] == "gift" and rows["u_flower"]["effective_amount"] == "0.1"
        assert rows["u_amt10"]["tier"] == "gift" and rows["u_amt10"]["effective_amount"] == "10"
        assert "u_amt5" not in rows

        # 4. 盲盒双口径：cost 按实付 15 元，output 按开出价值 50 元；且原盲盒名可命中指定礼物
        await c.handle_event(Event(kind="gift", source="test", event_id="bb_cost",
                                   uid="u_bb1", nickname="盲盒实付", paid=True, amount_milli=15_000,
                                   gift_name="棉花糖", blind_gift_name="心动盲盒", blind_output_milli=50_000))
        assert (await entries(c))["u_bb1"]["raw_amount_milli"] == 15_000
        await act(c, "rules", blind_box_mode="output")
        await c.handle_event(Event(kind="gift", source="test", event_id="bb_out",
                                   uid="u_bb2", nickname="盲盒开出", paid=True, amount_milli=15_000,
                                   gift_name="棉花糖", blind_gift_name="普通盲盒", blind_output_milli=50_000))
        assert (await entries(c))["u_bb2"]["raw_amount_milli"] == 50_000

        # 5. 重启持久化：指定礼物用户不被降级，规则与门槛完整保留，支持撤销
        await act(c, "display", overlay_font_size=20, overlay_name_font_size=36,
                  overlay_badge_font_size=22, overlay_stats_font_size=28,
                  overlay_ui_scale=75, overlay_visible_count=8, overlay_scroll_speed=20)
        await act(c, "announcement", announcement="欢迎来排！", overlay_announcement_font_size=34)
        await c.close()
        await c.open()
        snap = await c.snapshot()
        assert snap["rules"]["require_medal_level"] == 5
        assert snap["rules"]["min_gift_price"] == "10"
        assert snap["rules"]["blind_box_mode"] == "output"
        assert snap["display"]["ui_scale"] == 75
        assert snap["display"]["name_font_size"] == 36
        assert snap["display"]["badge_font_size"] == 22
        assert snap["display"]["stats_font_size"] == 28
        assert snap["display"]["announcement_font_size"] == 34
        overlay_disp = project_snapshot(snap, "overlay")["display"]
        assert overlay_disp["ui_scale"] == 75 and overlay_disp["name_font_size"] == 36
        assert overlay_disp["badge_font_size"] == 22 and overlay_disp["stats_font_size"] == 28
        assert overlay_disp["announcement_font_size"] == 34
        assert (await entries(c))["u_flower"]["tier"] == "gift"
        await act(c, "undo")
        assert (await c.snapshot())["display"]["announcement_font_size"] == 22

        # 6. 大航海优先开关 & 大航海 vs 礼物插队二选一排序（下调门槛到 5 元先自动排空 u_amt5）
        await act(c, "rules", require_medal=False, require_guard=False,
                  guard_priority_enabled=True, gift_priority_enabled=True,
                  priority_order="guard_first", gift_amount_enabled=True, min_gift_price="5")
        assert "u_amt5" in await entries(c)
        await act(c, "clear_main", expected_revision=(await c.snapshot())["revision"])
        await c.handle_event(event("p_fan", text="排队"))
        await c.handle_event(event("p_cap", text="排队", guard_level=3))
        await c.handle_event(event("p_gift", "gift", paid=True, amount_milli=20_000))
        assert [r["uid"] for r in (await c.snapshot())["main"]] == ["p_cap", "p_gift", "p_fan"]

        # 切为「礼物插队优先」：p_gift 排到 p_cap 前面
        await act(c, "rules", priority_order="gift_first")
        assert [r["uid"] for r in (await c.snapshot())["main"]] == ["p_gift", "p_cap", "p_fan"]

        # 关闭大航海优先（仍开启礼物插队）：p_cap 与 p_fan 按入队先后排，p_gift 排最前
        await act(c, "rules", guard_priority_enabled=False, gift_priority_enabled=True)
        assert [r["uid"] for r in (await c.snapshot())["main"]] == ["p_gift", "p_fan", "p_cap"]

        # 两个优先都关闭：全员按入队先后排
        await act(c, "rules", guard_priority_enabled=False, gift_priority_enabled=False)
        assert [r["uid"] for r in (await c.snapshot())["main"]] == ["p_fan", "p_cap", "p_gift"]
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_corrupt_and_legacy_undo_records_do_not_break_snapshot_or_actions(tmp_path):
    path = tmp_path / "undo_resilience.db"
    c = QueueCore(path, {"min_gift_price": 5})
    await c.open()
    try:
        # 1. 损坏 JSON：snapshot 正常返回、损坏记录被自动清理、后续管理操作不受影响
        await sql(c, "INSERT OR REPLACE INTO undo_action (id, payload) VALUES (1, ?)", ("{bad-json",))
        snap = await c.snapshot()
        assert snap["undo"]["available"] is False
        assert await sql(c, "SELECT payload FROM undo_action WHERE id=1") == []

        await act(c, "add", uid="u_ok", nickname="正常水友", note="", amount="0")
        assert (await entries(c))["u_ok"]["nickname"] == "正常水友"

        # 2. 缺 pending_guard 等可选字段的旧格式记录：不抛 KeyError，仍可正常校验并撤销
        import json
        raw = (await sql(c, "SELECT payload FROM undo_action WHERE id=1"))[0][0]
        legacy = json.loads(raw)
        legacy.pop("pending_guard", None)
        await sql(c, "UPDATE undo_action SET payload=? WHERE id=1", (json.dumps(legacy),))
        snap2 = await c.snapshot()
        assert snap2["undo"]["available"] is True
        await act(c, "undo")
        assert "u_ok" not in (await entries(c))

        # 3. JSON 合法但内部形状损坏（如引用了已删 state 列）：snapshot 降级且不拖垮服务
        bad_shape = {"queue_entries": {}, "pending_payments": {}, "state": {"removed_col": [1, 2]}}
        await sql(c, "INSERT OR REPLACE INTO undo_action (id, payload) VALUES (1, ?)", (json.dumps(bad_shape),))
        snap3 = await c.snapshot()
        assert snap3["undo"]["available"] is False
        assert snap3["undo"]["reason"] == "撤销记录异常，已忽略"
        await act(c, "add", uid="u_ok2", nickname="恢复水友", note="", amount="0")
        assert (await entries(c))["u_ok2"]["nickname"] == "恢复水友"
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_live_rules_gift_threshold_change_recomputes_tier_and_stats(tmp_path):
    path = tmp_path / "live_tier_recompute.db"
    c = QueueCore(path, {"min_gift_price": 10})
    await c.open()
    try:
        await c.handle_event(event("g6", "gift", paid=True, amount_milli=6_000))
        await c.handle_event(event("g6", text="排队"))
        snap1 = await c.snapshot()
        assert snap1["main"][0]["tier"] == "free"
        assert snap1["stats"]["gift"] == 0

        # 运行中调低门槛到 5 元：已入队水友的 tier 与 stats 立即变为 gift / 1
        await act(c, "rules", gift_priority_enabled=True, gift_amount_enabled=True, min_gift_price="5")
        snap2 = await c.snapshot()
        assert snap2["main"][0]["tier"] == "gift"
        assert snap2["stats"]["gift"] == 1

        # 运行中再调高门槛到 10 元：立即回落为 free / 0
        await act(c, "rules", min_gift_price="10")
        snap3 = await c.snapshot()
        assert snap3["main"][0]["tier"] == "free"
        assert snap3["stats"]["gift"] == 0

        # 撤销上一次规则变更：tier 与 stats 同步恢复
        await act(c, "undo")
        snap4 = await c.snapshot()
        assert snap4["main"][0]["tier"] == "gift"
        assert snap4["stats"]["gift"] == 1
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_allow_free_hold_toggle_and_default_title(tmp_path):
    path = tmp_path / "free_hold.db"
    c = QueueCore(path, {"min_gift_price": 5})
    await c.open()
    try:
        snap0 = await c.snapshot()
        assert snap0["display"]["hold_title"] == "过号保留区"
        assert snap0["rules"]["allow_free_hold"] is True

        # 默认允许普通粉丝移入过号保留区
        await c.handle_event(event("f1", text="排队"))
        c1 = (await entries(c))["f1"]["cycle_id"]
        await act(c, "hold", uid="f1", cycle_id=c1)
        assert (await entries(c))["f1"]["location"] == "hold"

        # 关闭 allow_free_hold 后，禁止普通粉丝新移入，也禁止在保留区把付费降级为 free
        await act(c, "rules", allow_free_hold=False)
        assert (await c.snapshot())["rules"]["allow_free_hold"] is False
        await c.handle_event(event("f2", text="排队"))
        c2 = (await entries(c))["f2"]["cycle_id"]
        with pytest.raises(QueueError, match="只能将服务或等待中的付费用户移入保留区"):
            await act(c, "hold", uid="f2", cycle_id=c2)

        # 撤销规则变更后恢复允许
        await act(c, "undo")
        assert (await c.snapshot())["rules"]["allow_free_hold"] is True
        await act(c, "hold", uid="f2", cycle_id=c2)
        assert (await entries(c))["f2"]["location"] == "hold"
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_rolling_prune_cleans_old_processed_events_and_expired_guards(tmp_path):
    path = tmp_path / "rolling_prune.db"
    c = QueueCore(path, {})
    await c.open()
    try:
        old_ms = 1_000_000
        await sql(c, "INSERT INTO processed_events (source, event_id, processed_at) VALUES ('m', 'old_ev', ?)", (old_ms,))
        await sql(c, "INSERT INTO manual_guards (uid, guard_level, expires_at, updated_at) VALUES ('u_exp', 3, ?, ?)", (old_ms, old_ms))
        c._last_prune_ms = 0
        await c.handle_event(event("u_new", text="排队"))
        remaining_ev = [r[0] for r in await sql(c, "SELECT event_id FROM processed_events")]
        remaining_mg = [r[0] for r in await sql(c, "SELECT uid FROM manual_guards")]
        assert "old_ev" not in remaining_ev
        assert "u_exp" not in remaining_mg
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_mismatched_adapter_uid_counts_and_selective_cleanup(tmp_path):
    path = tmp_path / "uid_cleanup.db"
    c = QueueCore(path, {"min_gift_price": 5})
    await c.open()
    try:
        open_hex = "a" * 32
        open_hex_pend = "b" * 32
        # 1) 数字 UID 占着服务位，另有 open_id 在等待区、自定义测试 UID 在保留区
        await c.handle_event(event("95723639", text="排队"))
        await act(c, "next")
        await c.handle_event(event(open_hex, text="排队"))
        await act(c, "add", uid="custom_vip_1", nickname="测试水友", note="", amount="0")
        # 再写入两条 pending（一个数字 UID、一个 open_id）
        await c.handle_event(event("701083325", "gift", paid=True, amount_milli=100))
        await c.handle_event(event(open_hex_pend, "gift", paid=True, amount_milli=200))

        counts = await c.adapter_uid_counts()
        assert counts == {
            "entries_numeric": 1,
            "entries_open_id": 1,
            "pending_numeric": 1,
            "pending_open_id": 1,
        }

        # 2) 切往开放平台时清理数字 UID：清掉 95723639 和 701083325，保留 open_id 与 custom_vip_1，且自动推进下一位
        removed = await c.clear_mismatched_adapter_uids("bilibili")
        assert removed == 2
        snap = await c.snapshot()
        assert snap["serving"] is not None and snap["serving"]["uid"] == open_hex
        assert [r["uid"] for r in snap["main"]] == ["custom_vip_1"]
        assert snap["undo"]["available"] is False
        assert await c.adapter_uid_counts() == {
            "entries_numeric": 0,
            "entries_open_id": 1,
            "pending_numeric": 0,
            "pending_open_id": 1,
        }

        # 3) 切往扫码直连时清理 open_id：custom_vip_1 依然保留
        removed2 = await c.clear_mismatched_adapter_uids("bilibili_web")
        assert removed2 == 2
        snap2 = await c.snapshot()
        assert snap2["serving"] is not None and snap2["serving"]["uid"] == "custom_vip_1"
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_moderator_danmaku_control_authorization_and_commands(tmp_path):
    path = tmp_path / "mod_ctrl.db"
    c = QueueCore(path, {"min_gift_price": 5})
    await c.open()
    try:
        # 默认关闭：即使房管发「下一位」「过号」也不生效
        await c.handle_event(event("u1", text="排队"))
        await c.handle_event(event("u2", text="排队"))
        await act(c, "next")
        assert (await c.snapshot())["serving"]["uid"] == "u1"

        res_off = await c.handle_event(event("mod1", text="过号", is_moderator=True))
        assert res_off["snapshot"]["serving"]["uid"] == "u1"
        assert res_off["snapshot"]["rules"]["dm_control_enabled"] is False

        # 开启开关并配置一个白名单 UID：普通观众发控制指令依然被安全忽略
        await act(c, "rules", dm_control_enabled=True, dm_control_uids=["extra_mod"])
        await c.handle_event(event("normal_viewer", text="过号", is_moderator=False))
        await c.handle_event(event("normal_viewer", text="踢出 2", is_moderator=False))
        assert (await c.snapshot())["serving"]["uid"] == "u1"
        assert [r["uid"] for r in (await c.snapshot())["main"]] == ["u2"]

        # 房管发「过号」：把正在服务的 u1 移入过号保留区，并自动推进 u2 到服务位
        res_hold = await c.handle_event(event("mod1", text="过号", is_moderator=True))
        snap = res_hold["snapshot"]
        assert snap["serving"]["uid"] == "u2"
        assert [r["uid"] for r in snap["hold"]] == ["u1"]
        assert "过号保留" in snap["last_mod_action"]["text"]

        # 白名单成员发「恢复 1」：把保1 u1 恢复到等待区最前
        await c.handle_event(event("u3", text="排队"))
        res_res = await c.handle_event(event("extra_mod", text="恢复 1", is_moderator=False))
        assert [r["uid"] for r in res_res["snapshot"]["main"]] == ["u1", "u3"]

        # 房管发「置顶 u3」按昵称置顶
        res_top = await c.handle_event(event("mod1", text="置顶 u3", is_moderator=True))
        assert [r["uid"] for r in res_top["snapshot"]["main"]] == ["u1", "u3"]  # u1 在恢复优先区，u3 在手动置顶区

        # 房管发「下一位」推进到 u1
        res_next = await c.handle_event(event("mod1", text="下一位", is_moderator=True))
        assert res_next["snapshot"]["serving"]["uid"] == "u1"

        # 房管发「踢出 u3」移出排队；「暂停排队」/「恢复排队」切换接单
        await c.handle_event(event("mod1", text="踢出 u3", is_moderator=True))
        assert (await c.snapshot())["main"] == []
        await c.handle_event(event("mod1", text="暂停排队", is_moderator=True))
        assert (await c.snapshot())["accepting"] is False
        await c.handle_event(event("mod1", text="恢复排队", is_moderator=True))
        assert (await c.snapshot())["accepting"] is True
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_overlay_link_includes_local_boot_url(tmp_path, monkeypatch):
    import json, httpx
    cfg = {
        "host": "127.0.0.1", "port": 8020,
        "database_path": str(tmp_path / "ov_boot.db"),
        "adapter": "mock",
        "admin_token": "admin-secret-token-123456",
        "overlay_token": "overlay-secret-token-123456",
    }
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(tmp_path / "cfg.json"))
    (tmp_path / "cfg.json").write_text(json.dumps(cfg), encoding="utf-8")
    import app as app_mod
    test_app = app_mod.app
    async with test_app.router.lifespan_context(test_app):
        transport = httpx.ASGITransport(app=test_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8020") as client:
            r = await client.get("/api/admin/overlay-link", headers={"Authorization": f"Bearer {cfg['admin_token']}"})
            assert r.status_code == 200
            data = r.json()
            assert data["url"].startswith("http://127.0.0.1:8020/overlay?")
            assert data["boot_url"].startswith("file:///")
            assert "overlay-boot.html?" in data["boot_url"]
            assert "port=8020" in data["boot_url"]
            assert "token=overlay-secret-token-123456" in data["boot_url"]
            assert data["persistent"] is True


@pytest.mark.asyncio
async def test_mod_command_undo_and_failure_feedback_transaction(tmp_path):
    from adapters.base import Event

    core = QueueCore(tmp_path / "mod_undo.db", {"min_gift_price": 5})
    await core.open()
    try:
        sub = await core.subscribe()
        sub.get_nowait()

        await core.action({"request_id": "req-rules-mod-1", "action": "rules", "dm_control_enabled": True, "allow_free_hold": False})
        await core.action({"request_id": "req-add-a", "action": "add", "uid": "u1", "nickname": "小甲", "note": ""})
        await core.action({"request_id": "req-add-b", "action": "add", "uid": "u2", "nickname": "小乙", "note": ""})
        await core.action({"request_id": "req-promote-a", "action": "next"})
        while not sub.empty():
            sub.get_nowait()

        # 1) 房管弹幕「下一位」可撤销且同时恢复服务位与等待区
        res = await core.handle_event(Event(
            kind="danmaku", source="bili", event_id="mod-next-1",
            uid="mod1", nickname="房管1", text="下一位", is_moderator=True,
        ))
        snap1 = res["snapshot"]
        assert snap1["serving"]["uid"] == "u2"
        assert snap1["undo"]["available"] is True
        assert snap1["undo"]["action"] == "mod:next"
        assert snap1["last_mod_action"]["ok"] is True

        # 2) 禁止普通观众入保留区 -> 房管「过号」失败，推送实时失败通知，但不覆盖原有撤销记录
        rev_before = snap1["revision"]
        seq_before = snap1["live_seq"]
        while not sub.empty():
            sub.get_nowait()

        res_fail = await core.handle_event(Event(
            kind="danmaku", source="bili", event_id="mod-hold-fail-1",
            uid="mod1", nickname="房管1", text="过号", is_moderator=True,
        ))
        pushed = await asyncio.wait_for(sub.get(), timeout=1)
        assert pushed["revision"] == rev_before
        assert pushed["live_seq"] == seq_before + 1
        assert pushed["last_mod_action"]["ok"] is False
        assert "付费" in pushed["last_mod_action"]["text"]
        assert pushed["undo"]["available"] is True
        assert pushed["undo"]["action"] == "mod:next"
        assert res_fail["snapshot"]["live_seq"] == pushed["live_seq"]

        # 3) 执行撤销，同时恢复小甲在 serving、小乙回 main
        undone = await core.action({"request_id": "req-undo-mod-next", "action": "undo"})
        s_undone = undone["snapshot"]
        assert s_undone["serving"]["uid"] == "u1"
        assert [x["uid"] for x in s_undone["main"]] == ["u2"]

        # 4) 空服务位发送「过号」也会推送 ok=False 反馈；「重名」与「不存在目标」亦同
        after_n1 = (await core.action({"request_id": "req-clear-n1", "action": "next", "cycle_id": s_undone["serving"]["cycle_id"]}))["snapshot"]
        await core.action({"request_id": "req-clear-n2", "action": "next", "cycle_id": after_n1["serving"]["cycle_id"]})
        assert (await core.snapshot())["serving"] is None
        res_empty_hold = await core.handle_event(Event(
            kind="danmaku", source="bili", event_id="mod-hold-empty",
            uid="mod1", nickname="房管1", text="过号", is_moderator=True,
        ))
        assert res_empty_hold["snapshot"]["last_mod_action"]["ok"] is False
        assert "服务位为空" in res_empty_hold["snapshot"]["last_mod_action"]["text"]

        # 不存在目标也触发 ok=False
        res_missing = await core.handle_event(Event(
            kind="danmaku", source="bili", event_id="mod-top-missing",
            uid="mod1", nickname="房管1", text="置顶 99", is_moderator=True,
        ))
        assert res_missing["snapshot"]["last_mod_action"]["ok"] is False
        assert "未找到" in res_missing["snapshot"]["last_mod_action"]["text"]

        # Unicode 非十进制数字昵称（如 ² / ①）不得按编号 int() 抛异常，应按昵称查找并能正常踢出或给出未找到反馈
        await core.action({"request_id": "req-add-sup2", "action": "add", "uid": "u_sup2", "nickname": "²", "note": ""})
        res_sup2 = await core.handle_event(Event(
            kind="danmaku", source="bili", event_id="mod-del-sup2",
            uid="mod1", nickname="房管1", text="踢出 ²", is_moderator=True,
        ))
        assert res_sup2["snapshot"]["last_mod_action"]["ok"] is True
        assert all(x["uid"] != "u_sup2" for x in res_sup2["snapshot"]["main"])

        res_circle1 = await core.handle_event(Event(
            kind="danmaku", source="bili", event_id="mod-del-circle1",
            uid="mod1", nickname="房管1", text="踢出 ①", is_moderator=True,
        ))
        assert res_circle1["snapshot"]["last_mod_action"]["ok"] is False
        assert "未找到" in res_circle1["snapshot"]["last_mod_action"]["text"]

        # 5) 暂停期间收到礼物缓冲，房管「恢复排队」触发 _drain_pending() 后仍可安全撤销
        await core.action({"request_id": "req-pause-1", "action": "accepting", "accepting": False})
        await core.handle_event(Event(
            kind="gift", source="bili", event_id="gift-pending-1",
            uid="u3", nickname="金主丙", paid=True, amount_milli=10000,
        ))
        assert (await core.snapshot())["main"] == []
        res_resume = await core.handle_event(Event(
            kind="danmaku", source="bili", event_id="mod-resume-1",
            uid="mod1", nickname="房管1", text="恢复排队", is_moderator=True,
        ))
        assert res_resume["snapshot"]["undo"]["action"] == "mod:resume"
        assert [x["uid"] for x in res_resume["snapshot"]["main"]] == ["u3"]

        undone_resume = await core.action({"request_id": "req-undo-mod-resume", "action": "undo"})
        assert undone_resume["snapshot"]["accepting"] is False
        assert undone_resume["snapshot"]["main"] == []
    finally:
        await core.close()


@pytest.mark.asyncio
async def test_overlay_token_persistent_lifecycle_and_adapter_generation(tmp_path, monkeypatch):
    import json, httpx

    cfg_path = tmp_path / "cfg.json"
    db_path = tmp_path / "persist.db"
    cfg_path.write_text(json.dumps({
        "host": "127.0.0.1", "port": 8021,
        "database_path": str(db_path),
        "adapter": "mock",
        "admin_token": "admin-secret-token-123456",
        "overlay_token": "CHANGE_ME_TOO",
    }), encoding="utf-8")
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))

    import app as app_mod
    test_app = app_mod.app
    async with test_app.router.lifespan_context(test_app):
        # 1) 占位符 overlay_token：即使 _needs_setup 为 False，也必须报告 persistent=False，不返回 boot_url
        assert test_app.state.config["_needs_setup"] is False
        assert test_app.state.config["_overlay_token_persistent"] is False
        transport = httpx.ASGITransport(app=test_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8021") as client:
            headers = {"Authorization": "Bearer admin-secret-token-123456"}
            r_link1 = await client.get("/api/admin/overlay-link", headers=headers)
            assert r_link1.status_code == 200
            d1 = r_link1.json()
            assert d1["persistent"] is False and d1["boot_url"] == ""
            ov_snap = app_mod.project_snapshot(await test_app.state.core.snapshot(), "overlay")
            assert "adapter_status" not in ov_snap and "last_mod_action" not in ov_snap and "live_seq" in ov_snap

            # 2) 保存配置失败时，persistent 仍为 False
            def fail_persist(c):
                raise OSError("disk full")

            monkeypatch.setattr(app_mod, "_persist_config", fail_persist)
            with pytest.raises(OSError, match="disk full"):
                await app_mod.save_setup(
                    app_mod.SetupBody(adapter="mock"),
                    type("Req", (), {"app": test_app})(),
                )
            assert test_app.state.config["_overlay_token_persistent"] is False
            monkeypatch.undo()
            monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))

            # 3) 热切换代数隔离：旧世代回调不得覆盖当前世代适配器状态
            gen1 = test_app.state.adapter_generation
            stale_cb = app_mod._make_status_callback(test_app, test_app.state.core, gen1)
            r_setup = await client.post("/api/admin/setup", headers=headers, json={"adapter": "mock"})
            assert r_setup.status_code == 200
            assert test_app.state.adapter_generation > gen1
            await stale_cb({"state": "reconnecting", "label": "旧连接断线", "detail": "stale"})
            cur_snap = await test_app.state.core.snapshot()
            assert cur_snap["adapter_status"]["state"] == "connected"
            assert cur_snap["adapter_status"]["label"] == "离线体验"

            # 4) 保存成功后，persistent 变为 True 且返回 boot_url
            r_link2 = await client.get("/api/admin/overlay-link", headers=headers)
            d2 = r_link2.json()
            assert d2["persistent"] is True and "overlay-boot.html?" in d2["boot_url"]
            saved_token = json.loads(cfg_path.read_text(encoding="utf-8"))["overlay_token"]

    # 5) 模拟重启再次加载保存后的 config.json：persistent=True 且展示鉴权有效
    async with test_app.router.lifespan_context(test_app):
        transport = httpx.ASGITransport(app=test_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8021") as client:
            r_link3 = await client.get(
                "/api/admin/overlay-link",
                headers={"Authorization": "Bearer admin-secret-token-123456"},
            )
            assert r_link3.json()["persistent"] is True
            r_ov = await client.get("/api/snapshot", headers={"Authorization": f"Bearer {saved_token}"})
            assert r_ov.status_code == 200
            assert "adapter_status" not in r_ov.json()


@pytest.mark.asyncio
async def test_unexpected_adapter_task_crash_marks_adapter_status_error(tmp_path):
    from types import SimpleNamespace
    import app as app_mod

    core = QueueCore(tmp_path / "crash.db", {"min_gift_price": 5})
    await core.open()
    try:
        fake_app = SimpleNamespace(state=SimpleNamespace(adapter_generation=2, core=core))

        class CrashingAdapter:
            async def run(self):
                raise RuntimeError("B站内部致命异常")

        task = app_mod._start_adapter_task(CrashingAdapter(), fake_app, generation=2)
        with pytest.raises(RuntimeError):
            await task
        await asyncio.sleep(0)
        snap = await core.snapshot()
        assert snap["adapter_status"]["state"] == "error"
        assert "异常停止" in snap["adapter_status"]["label"]
        assert "B站内部致命异常" in snap["adapter_status"]["detail"]
    finally:
        await core.close()


@pytest.mark.asyncio
async def test_move_rank_untop_and_undo_with_guards_and_restores(core):
    await core.handle_event(event("g1", "guard", guard_level=1, paid=True, amount_milli=1998000))
    await core.handle_event(event("r1", "gift", paid=True, amount_milli=5000))
    await core.handle_event(event("f1", "danmaku", text="排队 F1"))
    await core.handle_event(event("f2", "danmaku", text="排队 F2"))
    rows = await entries(core)
    # 先把 r1 移入保留再恢复，形成 restore_seq；f1 手动置顶形成 manual_top_seq
    await act(core, "hold", uid="r1", cycle_id=rows["r1"]["cycle_id"])
    await act(core, "restore", uid="r1", cycle_id=rows["r1"]["cycle_id"])
    await act(core, "top", uid="f1", cycle_id=rows["f1"]["cycle_id"])
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["r1", "f1", "g1", "f2"]

    # 1) 取消置顶：f1 放回自然顺位（总督 g1 之后、同免费后入队的 f2 之前）
    await act(core, "untop", uid="f1", cycle_id=rows["f1"]["cycle_id"])
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["r1", "g1", "f1", "f2"]

    # 未固定/置顶再点取消置顶报错
    with pytest.raises(QueueError):
        await act(core, "untop", uid="f1", cycle_id=rows["f1"]["cycle_id"])

    # 2) 将普通观众 f2 设为第 1 位（越过恢复用户 r1 与总督 g1），且新总督加入不顶掉已锁前列
    rev_before_move = (await core.snapshot())["revision"]
    await act(core, "move", uid="f2", cycle_id=rows["f2"]["cycle_id"], target_position=1, expected_revision=rev_before_move)
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["f2", "r1", "g1", "f1"]

    # 已在固定顺位的用户不得再调 top 浪费撤销记录
    with pytest.raises(QueueError):
        await act(core, "top", uid="f2", cycle_id=rows["f2"]["cycle_id"])
    assert (await core.snapshot())["undo"]["action"] == "move"

    # 新进总督 g2 排在已固定第 1 位的 f2 与恢复优先 r1 之后、g1 之前
    stale_rev = (await core.snapshot())["revision"]
    await core.handle_event(event("g2", "guard", guard_level=1, paid=True, amount_milli=2000000))
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["f2", "r1", "g2", "g1", "f1"]

    # 拿着旧快照 revision 的并发拖拽必须被拒绝（不误固定）
    with pytest.raises(QueueError) as stale_err:
        await act(core, "move", uid="f1", cycle_id=rows["f1"]["cycle_id"], target_position=2, expected_revision=stale_rev)
    assert stale_err.value.status == 409
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["f2", "r1", "g2", "g1", "f1"]

    # 3) 再把总督 g1 设为第 2 位，并验证撤销能完整还原 move 操作
    rev_g1 = (await core.snapshot())["revision"]
    await act(core, "move", uid="g1", cycle_id=rows["g1"]["cycle_id"], target_position=2, expected_revision=rev_g1)
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["f2", "g1", "r1", "g2", "f1"]
    await act(core, "undo")
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["f2", "r1", "g2", "g1", "f1"]

    # 4) 取消 f2 固定顺位，f2 回到自然末尾；但把 r1 推入服务位时清空 manual_order
    await act(core, "untop", uid="f2", cycle_id=rows["f2"]["cycle_id"])
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["r1", "g2", "g1", "f1", "f2"]
    await act(core, "next", cycle_id=None)
    assert (await core.snapshot())["serving"]["uid"] == "r1"
    rows = await entries(core)
    cur_rev = (await core.snapshot())["revision"]
    with pytest.raises(QueueError):
        await act(core, "move", uid="r1", cycle_id=rows["r1"]["cycle_id"], target_position=1, expected_revision=cur_rev)
    with pytest.raises(QueueError):
        await act(core, "move", uid="g2", cycle_id=rows["g2"]["cycle_id"], target_position=99, expected_revision=cur_rev)


@pytest.mark.asyncio
async def test_display_issue2_toggles_and_announcement_scroll_api(tmp_path, monkeypatch):
    import json, httpx
    import app as app_mod

    cfg = {
        "host": "127.0.0.1", "port": 8022,
        "database_path": str(tmp_path / "issue2.db"),
        "adapter": "mock",
        "admin_token": "admin-secret-token-123456",
        "overlay_token": "overlay-secret-token-123456",
    }
    cfg_path = tmp_path / "cfg_issue2.json"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))
    test_app = app_mod.app
    test_app.state.bootstrap_config = None
    async with test_app.router.lifespan_context(test_app):
        transport = httpx.ASGITransport(app=test_app)
        headers = {"Authorization": "Bearer admin-secret-token-123456"}
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8022") as client:
            r0 = await client.get("/api/snapshot", headers=headers)
            d0 = r0.json()["display"]
            assert d0["announcement_scroll"] == "auto"
            assert d0["show_stats"] is True
            assert d0["show_badge"] is True
            assert d0["show_note_prefix"] is False

            r_ann = await client.post("/api/admin/actions", headers=headers, json={
                "request_id": "req-ann-scroll-1",
                "action": "announcement",
                "announcement": "短说明",
                "overlay_announcement_font_size": 24,
                "overlay_announcement_scroll": "off",
            })
            assert r_ann.status_code == 200
            assert r_ann.json()["snapshot"]["display"]["announcement_scroll"] == "off"

            r_disp = await client.post("/api/admin/actions", headers=headers, json={
                "request_id": "req-disp-issue2-1",
                "action": "display",
                "overlay_font_size": 23,
                "overlay_visible_count": 12,
                "overlay_scroll_speed": 24,
                "overlay_announcement_scroll": "always",
                "overlay_show_stats": False,
                "overlay_show_badge": False,
                "overlay_show_note_prefix": True,
            })
            assert r_disp.status_code == 200
            d1 = r_disp.json()["snapshot"]["display"]
            assert d1["announcement_scroll"] == "always"
            assert d1["show_stats"] is False
            assert d1["show_badge"] is False
            assert d1["show_note_prefix"] is True

            # HTTP 接口同时检验 move 与 untop
            await client.post("/api/admin/actions", headers=headers, json={
                "request_id": "req-add-1", "action": "add", "uid": "m1", "nickname": "M1",
            })
            await client.post("/api/admin/actions", headers=headers, json={
                "request_id": "req-add-2", "action": "add", "uid": "m2", "nickname": "M2",
            })
            snap_http = (await client.get("/api/snapshot", headers=headers)).json()
            snap_main = snap_http["main"]
            m2 = next(r for r in snap_main if r["uid"] == "m2")
            r_mv = await client.post("/api/admin/actions", headers=headers, json={
                "request_id": "req-mv-1", "action": "move",
                "uid": "m2", "cycle_id": m2["cycle_id"], "target_position": 1,
                "expected_revision": snap_http["revision"],
            })
            assert r_mv.status_code == 200
            assert [r["uid"] for r in r_mv.json()["snapshot"]["main"]] == ["m2", "m1"]
            r_untop = await client.post("/api/admin/actions", headers=headers, json={
                "request_id": "req-untop-1", "action": "untop",
                "uid": "m2", "cycle_id": m2["cycle_id"],
            })
            assert r_untop.status_code == 200
            assert [r["uid"] for r in r_untop.json()["snapshot"]["main"]] == ["m1", "m2"]


@pytest.mark.asyncio
async def test_clear_manual_order_non_first_pinned_top_and_gift_priority_downgrade(core):
    # 1) 拖拽/调序连带锁定前列后，允许对非首位固定用户执行 top（含房管弹幕置顶）以及一键取消全部固定并支持撤销
    await core.handle_event(event("u1", text="排队"))
    await core.handle_event(event("u2", text="排队"))
    await core.handle_event(event("u3", text="排队"))
    snap0 = await core.snapshot()
    await act(core, "move", uid="u1", cycle_id=snap0["main"][0]["cycle_id"],
              target_position=3, expected_revision=snap0["revision"])
    snap_pinned = await core.snapshot()
    assert [r["uid"] for r in snap_pinned["main"]] == ["u2", "u3", "u1"]
    assert all(r["manual_order"] is not None for r in snap_pinned["main"])

    # 非首位固定用户 u1 执行 top 应直接提至固定区第 1 位
    await act(core, "top", uid="u1", cycle_id=snap_pinned["main"][2]["cycle_id"])
    snap_topped = await core.snapshot()
    assert [r["uid"] for r in snap_topped["main"]] == ["u1", "u2", "u3"]

    # 已在固定首位 u1 重复 top 仍应拒绝，不破坏撤销记录
    with pytest.raises(QueueError, match="固定顺位首位"):
        await act(core, "top", uid="u1", cycle_id=snap_topped["main"][0]["cycle_id"])

    # 房管弹幕对非首位固定用户执行「置顶 3」也应成功提至首位
    await act(core, "rules", dm_control_enabled=True)
    res_mod = await core.handle_event(Event(
        kind="danmaku", source="test", event_id="mod-top-pinned-1",
        uid="mod1", nickname="房管", text="置顶 3", is_moderator=True,
    ))
    assert [r["uid"] for r in res_mod["snapshot"]["main"]] == ["u3", "u1", "u2"]

    # 一键取消全部固定顺位后放回自然入队顺序，且支持一键撤销还原
    rev_before_clear = res_mod["snapshot"]["revision"]
    await act(core, "clear_manual_order", expected_revision=rev_before_clear)
    snap_cleared = await core.snapshot()
    assert [r["uid"] for r in snap_cleared["main"]] == ["u1", "u2", "u3"]
    assert all(r["manual_order"] is None for r in snap_cleared["main"])
    await act(core, "undo")
    assert [r["uid"] for r in (await core.snapshot())["main"]] == ["u3", "u1", "u2"]

    # 2) 指定礼物插队用户（gift_priority_hit=1）可通过 set_payment 降级为普通粉丝，也可显式保留
    await act(core, "rules", gift_name_enabled=True, priority_gift_names=["小花花"])
    await core.handle_event(Event(
        kind="gift", source="test", event_id="named-gift-1",
        uid="g_hit", nickname="指定礼粉丝", paid=True, amount_milli=100, gift_name="小花花",
    ))
    rows = await entries(core)
    assert rows["g_hit"]["tier"] == "gift" and rows["g_hit"]["gift_priority_hit"] == 1

    # 显式 clear_gift_priority=False 时，改金额为 0 仍保留指定礼物插队身份
    await act(core, "set_payment", uid="g_hit", cycle_id=rows["g_hit"]["cycle_id"],
              guard_level=0, captain=False, amount="0", clear_gift_priority=False)
    rows = await entries(core)
    assert rows["g_hit"]["tier"] == "gift" and rows["g_hit"]["gift_priority_hit"] == 1

    # 显式 clear_gift_priority=True（或未传该字段且金额归零）可降级回普通粉丝，并可撤销
    await act(core, "set_payment", uid="g_hit", cycle_id=rows["g_hit"]["cycle_id"],
              guard_level=0, captain=False, amount="0", clear_gift_priority=True)
    rows = await entries(core)
    assert rows["g_hit"]["tier"] == "free" and rows["g_hit"]["gift_priority_hit"] == 0
    await act(core, "undo")
    rows = await entries(core)
    assert rows["g_hit"]["tier"] == "gift" and rows["g_hit"]["gift_priority_hit"] == 1


@pytest.mark.asyncio
async def test_undo_uses_runtime_db_threshold_not_startup_config_threshold(tmp_path):
    db_path = tmp_path / "undo_runtime_threshold.db"
    c1 = QueueCore(db_path, {"min_gift_price": 5})
    await c1.open()
    try:
        await act(c1, "rules", min_gift_price="20")
        await c1.handle_event(event("u_rt", text="排队"))
        s1 = await c1.snapshot()
        await act(c1, "delete", uid="u_rt", cycle_id=s1["main"][0]["cycle_id"])
    finally:
        await c1.close()

    # 重启时 config 初始门槛改为 10，但库内生效门槛仍是 20，撤销应保持可用
    c2 = QueueCore(db_path, {"min_gift_price": 10})
    await c2.open()
    try:
        s2 = await c2.snapshot()
        assert s2["rules"]["min_gift_price"] == "20"
        assert s2["undo"]["available"] is True
        await act(c2, "undo")
        assert [r["uid"] for r in (await c2.snapshot())["main"]] == ["u_rt"]
    finally:
        await c2.close()


def test_redact_log_tokens_in_place_preserves_length_and_avoids_nul_bytes(tmp_path):
    import subprocess
    import sys
    from app import _redact_log_tokens

    log_path = tmp_path / "live-queue.log"
    tok = "secret-admin-token-abcdef1234567890"
    orig_line = f"WARNING 管理入口：http://127.0.0.1:8000/admin?token={tok}\n"
    log_path.write_text(orig_line, encoding="utf-8")
    orig_len = log_path.stat().st_size

    _redact_log_tokens(log_path)
    raw = log_path.read_bytes()
    assert len(raw) == orig_len
    assert tok.encode("utf-8") not in raw
    assert b"token=" not in raw
    assert b"\x00" not in raw

    # 验证在子进程持有继承追加文件句柄时原地脱敏后再写日志也不会产生 NUL 空洞
    live_log = tmp_path / "inherited.log"
    child_code = (
        "import pathlib, sys; "
        "sys.path.insert(0, sys.argv[2]); "
        "from app import _redact_log_tokens; "
        "print('WARNING http://127.0.0.1:8000/admin?token=SECRET_LIVE_TOKEN_9876543210', flush=True); "
        "_redact_log_tokens(pathlib.Path(sys.argv[1])); "
        "print('INFO after_redact_ok', flush=True)"
    )
    with open(live_log, "a", encoding="utf-8") as lf:
        subprocess.run(
            [sys.executable, "-c", child_code, str(live_log), str(Path(__file__).resolve().parents[1])],
            stdout=lf, stderr=subprocess.STDOUT, check=True,
        )
    live_bytes = live_log.read_bytes()
    assert b"SECRET_LIVE_TOKEN_9876543210" not in live_bytes
    assert b"token=" not in live_bytes
    assert b"after_redact_ok" in live_bytes
    assert b"\x00" not in live_bytes


@pytest.mark.asyncio
async def test_setup_rollback_falls_back_when_os_replace_hits_sharing_violation(tmp_path, monkeypatch):
    import json
    import httpx
    import app as app_mod

    cfg_path = tmp_path / "cfg_rb.json"
    orig_cfg = {
        "host": "127.0.0.1", "port": 8029,
        "database_path": str(tmp_path / "rb.db"),
        "adapter": "mock",
        "admin_token": "admin-secret-token-123456",
        "overlay_token": "overlay-secret-token-123456",
    }
    orig_bytes = json.dumps(orig_cfg).encode("utf-8")
    cfg_path.write_bytes(orig_bytes)
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))
    test_app = app_mod.app
    test_app.state.bootstrap_config = None
    async with test_app.router.lifespan_context(test_app):
        orig_replace = app_mod.os.replace
        orig_start = app_mod._start_adapter_task
        persisted_during_attempt = []

        def fail_start_adapter(adapter, target_app, generation):
            cur_bytes = cfg_path.read_bytes()
            if json.loads(cur_bytes)["adapter"] == "bilibili":
                persisted_during_attempt.append(cur_bytes)
                raise RuntimeError("模拟切换失败")
            return orig_start(adapter, target_app, generation)

        def fail_replace(src, dst):
            if str(src).endswith(".rollback.tmp"):
                raise PermissionError("Windows sharing violation")
            return orig_replace(src, dst)

        monkeypatch.setattr(app_mod, "_start_adapter_task", fail_start_adapter)
        monkeypatch.setattr(app_mod.os, "replace", fail_replace)

        transport = httpx.ASGITransport(app=test_app)
        headers = {"Authorization": "Bearer admin-secret-token-123456"}
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8029") as client:
            with pytest.raises(RuntimeError, match="模拟切换失败"):
                await client.post("/api/admin/setup", headers=headers, json={
                    "adapter": "bilibili",
                    "app_id": "123",
                    "access_key_id": "ak",
                    "access_key_secret": "as",
                    "identity_code": "ic",
                })
        assert len(persisted_during_attempt) == 1
        assert json.loads(persisted_during_attempt[0])["adapter"] == "bilibili"
        assert cfg_path.read_bytes() == orig_bytes
        assert not (tmp_path / "cfg_rb.json.rollback.tmp").exists()


@pytest.mark.asyncio
async def test_setup_rollback_keeps_backup_when_direct_write_also_fails(tmp_path, monkeypatch):
    import json
    import httpx
    from pathlib import Path
    import app as app_mod

    cfg_path = tmp_path / "cfg_rb2.json"
    orig_cfg = {
        "host": "127.0.0.1", "port": 8030,
        "database_path": str(tmp_path / "rb2.db"),
        "adapter": "mock",
        "admin_token": "admin-secret-token-123456",
        "overlay_token": "overlay-secret-token-123456",
    }
    orig_bytes = json.dumps(orig_cfg).encode("utf-8")
    cfg_path.write_bytes(orig_bytes)
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))
    test_app = app_mod.app
    test_app.state.bootstrap_config = None
    async with test_app.router.lifespan_context(test_app):
        orig_replace = app_mod.os.replace
        orig_write_bytes = Path.write_bytes

        orig_start = app_mod._start_adapter_task

        def fail_start_adapter(adapter, target_app, generation):
            if json.loads(cfg_path.read_bytes())["adapter"] == "bilibili":
                raise RuntimeError("模拟切换失败")
            return orig_start(adapter, target_app, generation)

        def fail_replace(src, dst):
            if str(src).endswith(".rollback.tmp"):
                raise PermissionError("Windows sharing violation")
            return orig_replace(src, dst)

        def fail_target_write_bytes(self, data):
            if self == cfg_path:
                raise PermissionError("target locked")
            return orig_write_bytes(self, data)

        monkeypatch.setattr(app_mod, "_start_adapter_task", fail_start_adapter)
        monkeypatch.setattr(app_mod.os, "replace", fail_replace)
        monkeypatch.setattr(Path, "write_bytes", fail_target_write_bytes)

        transport = httpx.ASGITransport(app=test_app)
        headers = {"Authorization": "Bearer admin-secret-token-123456"}
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8030") as client:
            with pytest.raises(RuntimeError, match="模拟切换失败"):
                await client.post("/api/admin/setup", headers=headers, json={
                    "adapter": "bilibili",
                    "app_id": "123",
                    "access_key_id": "ak",
                    "access_key_secret": "as",
                    "identity_code": "ic",
                })
        backup_path = tmp_path / "cfg_rb2.json.rollback.tmp"
        assert backup_path.exists()
        assert backup_path.read_bytes() == orig_bytes

        # 锁仍未解除时重试保存（即使落盘阶段本身也失败），不得用磁盘上第一次失败的残余新配置覆盖有效备份
        def fail_persist_replace(src, dst):
            if Path(dst) == cfg_path:
                raise PermissionError("target locked during retry persist")
            return orig_replace(src, dst)

        monkeypatch.setattr(app_mod.os, "replace", fail_persist_replace)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8030") as client:
            with pytest.raises(PermissionError, match="target locked during retry persist"):
                await client.post("/api/admin/setup", headers=headers, json={
                    "adapter": "bilibili",
                    "app_id": "456",
                    "access_key_id": "ak2",
                    "access_key_secret": "as2",
                    "identity_code": "ic2",
                })
        assert backup_path.exists()
        assert backup_path.read_bytes() == orig_bytes

        # 解锁并切换成功后，自动清理已过时的 .rollback.tmp
        monkeypatch.setattr(app_mod, "_start_adapter_task", orig_start)
        monkeypatch.setattr(app_mod.os, "replace", orig_replace)
        monkeypatch.setattr(Path, "write_bytes", orig_write_bytes)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8030") as client:
            resp = await client.post("/api/admin/setup", headers=headers, json={"adapter": "mock"})
            assert resp.status_code == 200
        assert not backup_path.exists()
        assert json.loads(cfg_path.read_bytes())["adapter"] == "mock"


@pytest.mark.asyncio
async def test_undo_rules_threshold_recomputes_expired_gift_tier(core):
    await act(core, "rules", min_gift_price="20")
    await act(core, "rules", min_gift_price="5")
    await core.handle_event(event("g10", "gift", paid=True, amount_milli=10000))
    assert (await entries(core))["g10"]["tier"] == "gift"
    # 撤销规则回退到 20 元门槛时，仅 10 元的用户必须降回 free
    await act(core, "undo")
    assert (await entries(core))["g10"]["tier"] == "free"


@pytest.mark.asyncio
async def test_undo_rules_preserves_restored_hold_gift_tier(core):
    await act(core, "rules", min_gift_price="5")
    await core.handle_event(event("h1", "gift", paid=True, amount_milli=5000))
    cid = (await entries(core))["h1"]["cycle_id"]
    await act(core, "hold", uid="h1", cycle_id=cid)
    await act(core, "rules", min_gift_price="20")
    await act(core, "restore", uid="h1", cycle_id=cid)
    assert (await entries(core))["h1"]["tier"] == "gift"
    await act(core, "rules", min_gift_price="10")
    await core.handle_event(event("g10", "gift", paid=True, amount_milli=10000))
    # 撤销 rules 回退到 20 元时：非恢复用户 g10 降为 free，但历史 hold 恢复用户 h1 必须保留 gift 身份
    await act(core, "undo")
    cur = await entries(core)
    assert cur["g10"]["tier"] == "free"
    assert cur["h1"]["tier"] == "gift"


@pytest.mark.asyncio
async def test_lower_threshold_upgrades_restored_hold_free_user(core):
    await act(core, "rules", min_gift_price="20")
    await core.handle_event(event("s0", text="排队"))
    await core.handle_event(event("f_keep", text="排队"))
    await core.handle_event(event("f_restored", text="排队"))
    await core.handle_event(event("f_keep", "gift", paid=True, amount_milli=10000))
    await core.handle_event(event("f_restored", "gift", paid=True, amount_milli=10000))
    cid = (await entries(core))["f_restored"]["cycle_id"]
    await act(core, "hold", uid="f_restored", cycle_id=cid)
    await act(core, "restore", uid="f_restored", cycle_id=cid)
    assert (await entries(core))["f_restored"]["tier"] == "free"
    await act(core, "rules", min_gift_price="5", allow_free_hold=False)
    cur = await entries(core)
    assert cur["f_keep"]["tier"] == "gift"
    assert cur["f_restored"]["tier"] == "gift"
    # 已达标并升级的恢复用户，在关闭允许普通粉丝移入保留区后仍可再次移入保留区
    await act(core, "hold", uid="f_restored", cycle_id=cid)
    assert (await entries(core))["f_restored"]["location"] == "hold"


@pytest.mark.asyncio
async def test_undo_lower_threshold_reverts_post_restore_gift_tier(core):
    await act(core, "rules", min_gift_price="5")
    await core.handle_event(event("h_preserved", "gift", paid=True, amount_milli=5000))
    hp_cid = (await entries(core))["h_preserved"]["cycle_id"]
    await act(core, "hold", uid="h_preserved", cycle_id=hp_cid)

    await act(core, "rules", min_gift_price="20")
    await act(core, "restore", uid="h_preserved", cycle_id=hp_cid)
    await core.handle_event(event("u_ctrl", text="排队"))
    await core.handle_event(event("u_restored", text="排队"))
    ur_cid = (await entries(core))["u_restored"]["cycle_id"]
    await act(core, "hold", uid="u_restored", cycle_id=ur_cid)
    await act(core, "restore", uid="u_restored", cycle_id=ur_cid)
    assert (await entries(core))["u_restored"]["tier"] == "free"

    # 降门槛后才通过新礼物拿到 gift 身份：撤销回 20 元时必须随对照用户一起回退为 free
    await act(core, "rules", min_gift_price="5")
    await core.handle_event(event("u_ctrl", "gift", paid=True, amount_milli=10000))
    await core.handle_event(event("u_restored", "gift", paid=True, amount_milli=10000))
    cur_mid = await entries(core)
    assert cur_mid["u_ctrl"]["tier"] == "gift"
    assert cur_mid["u_restored"]["tier"] == "gift"

    await act(core, "undo")
    cur_after = await entries(core)
    assert cur_after["u_ctrl"]["tier"] == "free"
    assert cur_after["u_restored"]["tier"] == "free"
    assert cur_after["h_preserved"]["tier"] == "gift"


@pytest.mark.asyncio
async def test_setup_rollback_ignores_stale_or_corrupt_backup_file(tmp_path, monkeypatch):
    import json
    import httpx
    from pathlib import Path
    import app as app_mod

    cfg_path = tmp_path / "cfg_stale.json"
    orig_cfg = {
        "host": "127.0.0.1", "port": 8031,
        "database_path": str(tmp_path / "stale.db"),
        "adapter": "mock",
        "admin_token": "admin-secret-token-123456",
        "overlay_token": "overlay-secret-token-123456",
    }
    cfg_path.write_bytes(json.dumps(orig_cfg).encode("utf-8"))
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))
    test_app = app_mod.app
    test_app.state.bootstrap_config = None
    async with test_app.router.lifespan_context(test_app):
        transport = httpx.ASGITransport(app=test_app)
        headers = {"Authorization": "Bearer admin-secret-token-123456"}
        backup_path = tmp_path / "cfg_stale.json.rollback.tmp"
        orig_unlink = Path.unlink
        orig_start = app_mod._start_adapter_task

        # 1) 第一次保存成功但残留了上一次未能删掉的旧 .rollback.tmp
        backup_path.write_bytes(b'{"adapter": "stale-old"}')

        def block_backup_unlink(self, missing_ok=False):
            if self == backup_path:
                raise PermissionError("unlink locked")
            return orig_unlink(self, missing_ok=missing_ok)

        monkeypatch.setattr(Path, "unlink", block_backup_unlink)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8031") as client:
            resp = await client.post("/api/admin/setup", headers=headers, json={
                "adapter": "bilibili",
                "app_id": "123",
                "access_key_id": "ak",
                "access_key_secret": "as",
                "identity_code": "ic",
            })
            assert resp.status_code == 200
        assert backup_path.exists()
        saved_v1 = cfg_path.read_bytes()
        assert json.loads(saved_v1)["adapter"] == "bilibili"

        # 2) 下一次切换失败时，不得采用残留旧备份（哪怕已被截断损坏），必须回滚到 saved_v1
        monkeypatch.setattr(Path, "unlink", orig_unlink)
        backup_path.write_bytes(b'{"adapter": "truncated')

        def fail_mock_switch(adapter, target_app, generation):
            if adapter is target_app.state.mock:
                raise RuntimeError("模拟切换失败")
            return orig_start(adapter, target_app, generation)

        monkeypatch.setattr(app_mod, "_start_adapter_task", fail_mock_switch)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8031") as client:
            with pytest.raises(RuntimeError, match="模拟切换失败"):
                await client.post("/api/admin/setup", headers=headers, json={"adapter": "mock"})
        assert cfg_path.read_bytes() == saved_v1
        assert json.loads(cfg_path.read_bytes())["adapter"] == "bilibili"
        assert not backup_path.exists()


@pytest.mark.asyncio
async def test_setup_rollback_initial_unlink_lock_then_retry_unlinks_cleanly(tmp_path, monkeypatch):
    import json
    import httpx
    from pathlib import Path
    import app as app_mod

    cfg_path = tmp_path / "cfg_fresh.json"
    assert not cfg_path.exists()
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))
    test_app = app_mod.app
    test_app.state.bootstrap_config = {
        "host": "127.0.0.1", "port": 8032,
        "database_path": str(tmp_path / "fresh.db"),
        "adapter": "mock",
        "admin_token": "admin-secret-token-123456",
        "overlay_token": "overlay-secret-token-123456",
        "_config_path": str(cfg_path),
        "_needs_setup": True,
    }
    try:
        async with test_app.router.lifespan_context(test_app):
            transport = httpx.ASGITransport(app=test_app)
            headers = {"Authorization": "Bearer admin-secret-token-123456"}
            orig_unlink = Path.unlink
            orig_start = app_mod._start_adapter_task

            def fail_bili_start(adapter, target_app, generation):
                if adapter is not target_app.state.mock:
                    raise RuntimeError("模拟首次切换失败")
                return orig_start(adapter, target_app, generation)

            def lock_cfg_unlink(self, missing_ok=False):
                if self == cfg_path:
                    raise PermissionError("unlink locked on initial rollback")
                return orig_unlink(self, missing_ok=missing_ok)

            monkeypatch.setattr(app_mod, "_start_adapter_task", fail_bili_start)
            monkeypatch.setattr(Path, "unlink", lock_cfg_unlink)

            # 1) 初次无配置文件，保存落盘后切换失败，删除新配置时又遇到共享锁，留下待清理配置
            async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8032") as client:
                with pytest.raises(RuntimeError, match="模拟首次切换失败"):
                    await client.post("/api/admin/setup", headers=headers, json={
                        "adapter": "bilibili",
                        "app_id": "123",
                        "access_key_id": "ak",
                        "access_key_secret": "as",
                        "identity_code": "ic",
                    })
            assert cfg_path.exists()
            assert test_app.state.pending_rollback_state == (False, None)

            # 2) 解锁后再次保存仍失败：不得把第一次失败的配置当成有效旧配置留在磁盘上，必须删干净
            monkeypatch.setattr(Path, "unlink", orig_unlink)
            async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8032") as client:
                with pytest.raises(RuntimeError, match="模拟首次切换失败"):
                    await client.post("/api/admin/setup", headers=headers, json={
                        "adapter": "bilibili",
                        "app_id": "456",
                        "access_key_id": "ak2",
                        "access_key_secret": "as2",
                        "identity_code": "ic2",
                    })
            assert not cfg_path.exists()
            assert test_app.state.pending_rollback_state is None
    finally:
        test_app.state.bootstrap_config = None


@pytest.mark.asyncio
async def test_serving_restored_hold_gift_survives_unrelated_rules_update(core):
    await act(core, "rules", min_gift_price="5")
    await core.handle_event(event("h_srv", "gift", paid=True, amount_milli=5000))
    cid = (await entries(core))["h_srv"]["cycle_id"]
    await act(core, "hold", uid="h_srv", cycle_id=cid)
    await act(core, "rules", min_gift_price="20", allow_free_hold=False)
    await act(core, "restore", uid="h_srv", cycle_id=cid)
    await act(core, "next", cycle_id=None)
    assert (await core.snapshot())["serving"]["tier"] == "gift"

    # 服务中途修改无关规则（触发 _recompute_gift_tiers），正在服务的历史恢复礼物用户不得掉级为 free
    await act(core, "rules", dm_control_enabled=True)
    serving = (await core.snapshot())["serving"]
    assert serving is not None and serving["uid"] == "h_srv" and serving["tier"] == "gift"
    # 且在 allow_free_hold=False 下仍允许将其再次移入保留区
    await act(core, "hold", uid="h_srv", cycle_id=cid)
    assert (await entries(core))["h_srv"]["location"] == "hold"
