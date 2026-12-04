"""版本管理、后台只读更新检查、跳过/关闭偏好及管理员接口回归测试。"""
from __future__ import annotations

import asyncio
import sqlite3
import sys
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from adapters.mock import MockAdapter
from app import app, queue_error_handler
from queue_core import QueueCore, QueueError
from update_checker import UpdateManager, clean_release_notes, is_newer_version, parse_semver, safe_release_url
from version import APP_VERSION, RELEASES_PAGE_URL, normalize_tag, tag_matches_app_version


def test_version_helpers_and_tag_matching():
    assert normalize_tag("V1.2.0") == "v1.2.0"
    assert normalize_tag("1.2.0") == "v1.2.0"
    assert tag_matches_app_version(APP_VERSION)
    assert tag_matches_app_version(APP_VERSION.upper())
    assert not tag_matches_app_version("v9.9.9")

    assert parse_semver("v1.2.0") == ((1, 2, 0), False)
    assert parse_semver("V1.3.0-rc1") == ((1, 3, 0), True)
    assert parse_semver("not-a-version") is None

    assert is_newer_version("v1.3.0", "v1.2.0")
    assert is_newer_version("V1.2.1", "v1.2.0")
    assert not is_newer_version("v1.2.0", "v1.2.0")
    assert not is_newer_version("v1.1.9", "v1.2.0")
    assert not is_newer_version("v1.3.0-rc1", "v1.2.0")


def test_release_url_sanitization_and_notes_cleanup():
    valid = "https://github.com/Axcxz1/hanpi-live-queue/releases/tag/v1.3.0"
    assert safe_release_url(valid) == valid
    assert safe_release_url("https://evil.example/payload.exe") == RELEASES_PAGE_URL
    assert safe_release_url("https://github.com/Axcxz1/hanpi-live-queue/releases_evil/tag/v1.3.0") == RELEASES_PAGE_URL
    assert safe_release_url("https://github.com/Axcxz1/hanpi-live-queue/releases/../other") == RELEASES_PAGE_URL
    assert safe_release_url("https://github.com/Axcxz1/hanpi-live-queue/releases/%2e%2e/other") == RELEASES_PAGE_URL
    assert safe_release_url("https://github.com/Axcxz1/hanpi-live-queue/releases/tag\\v1.3.0") == RELEASES_PAGE_URL
    assert safe_release_url("https://github.com/Axcxz1/hanpi-live-queue/releases/tag/v1.3.0?next=https://evil.example") == RELEASES_PAGE_URL
    assert safe_release_url("http://github.com/Axcxz1/hanpi-live-queue/releases/tag/v1.3.0") == RELEASES_PAGE_URL
    assert safe_release_url("javascript:alert(1)") == RELEASES_PAGE_URL

    cleaned = clean_release_notes("## v1.3.0\n- **新增功能** `overlay` 细节\n> 提示", limit=100)
    assert "v1.3.0" in cleaned and "新增功能 overlay 细节" in cleaned
    assert len(clean_release_notes("x" * 500, limit=50)) <= 50


@pytest.mark.asyncio
async def test_legacy_db_migrates_update_preference_columns_and_persists(tmp_path):
    db_path = tmp_path / "legacy_update.db"
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE app_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            schema_version INTEGER NOT NULL DEFAULT 1,
            accepting INTEGER NOT NULL DEFAULT 1,
            queue_requirement TEXT NOT NULL DEFAULT 'all',
            revision INTEGER NOT NULL DEFAULT 0,
            operation_seq INTEGER NOT NULL DEFAULT 0,
            last_time_ms INTEGER NOT NULL DEFAULT 0
        )
    """)
    conn.execute("INSERT INTO app_state (id) VALUES (1)")
    conn.commit()
    conn.close()

    core = QueueCore(db_path, {})
    await core.open()
    try:
        assert await core.get_update_preferences() == (True, "")
        await core.set_update_preferences(enabled=False, ignored_version="v1.3.0")
        assert await core.get_update_preferences() == (False, "v1.3.0")
    finally:
        await core.close()

    reopened = QueueCore(db_path, {})
    await reopened.open()
    try:
        assert await reopened.get_update_preferences() == (False, "v1.3.0")
    finally:
        await reopened.close()


@pytest_asyncio.fixture
async def update_client(tmp_path):
    core = QueueCore(tmp_path / "update.db", {})
    await core.open()
    isolated_app = FastAPI()
    isolated_app.include_router(app.router)
    isolated_app.add_exception_handler(QueueError, queue_error_handler)
    isolated_app.state.config = {
        "admin_token": "update-admin-token",
        "overlay_token": "update-overlay-token",
    }
    isolated_app.state.core = core
    isolated_app.state.mock = MockAdapter(core.handle_event)

    calls = 0
    payload_holder: dict[str, object] = {
        "result": {
            "tag_name": "v9.9.0",
            "html_url": "https://github.com/Axcxz1/hanpi-live-queue/releases/tag/v9.9.0",
            "published_at": "2026-12-10T08:00:00Z",
            "body": "### 新版本说明\n- 新增更多皮肤与稳定性提升",
            "prerelease": False,
            "draft": False,
        },
        "exc": None,
    }

    async def fake_fetcher():
        nonlocal calls
        calls += 1
        if payload_holder["exc"] is not None:
            raise payload_holder["exc"]
        return payload_holder["result"]

    isolated_app.state.update_fetcher = fake_fetcher
    isolated_app.state.update_manager = UpdateManager(current_version=APP_VERSION, fetcher=fake_fetcher)
    try:
        transport = httpx.ASGITransport(app=isolated_app, raise_app_exceptions=False)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
            headers={"Authorization": "Bearer update-admin-token"},
        ) as client:
            yield client, isolated_app, payload_holder, lambda: calls
    finally:
        await core.close()


@pytest.mark.asyncio
async def test_update_endpoints_skip_toggle_manual_check_and_auth(update_client):
    client, isolated_app, payload_holder, call_count = update_client

    # 未携带管理令牌或误用展示令牌均应被拦截，展示快照不泄露更新字段
    assert (await client.get("/api/admin/update", headers={"Authorization": ""})).status_code == 401
    assert (await client.get("/api/admin/update", headers={"Authorization": "Bearer update-overlay-token"})).status_code == 401
    ov_snap = await client.get("/api/snapshot", headers={"Authorization": "Bearer update-overlay-token"})
    assert ov_snap.status_code == 200
    assert "update_info" not in ov_snap.json()

    # 手动触发一次检查，确认发现新版 v9.9.0 并触发提示
    res = await client.post("/api/admin/update/check", json={})
    assert res.status_code == 200
    data = res.json()
    assert call_count() == 1
    assert data["current_version"] == APP_VERSION
    assert data["latest_version"] == "v9.9.0"
    assert data["has_update"] is True
    assert data["should_notify"] is True
    assert "新增更多皮肤与稳定性提升" in data["notes_preview"]

    # 跳过 v9.9.0：同一版本不再弹窗，但若发布更高的 v9.10.0 会自动重新提醒
    skip_res = await client.post("/api/admin/update/preferences", json={"ignored_version": "V9.9.0"})
    assert skip_res.status_code == 200
    assert skip_res.json()["is_ignored"] is True
    assert skip_res.json()["should_notify"] is False

    payload_holder["result"] = {
        "tag_name": "v9.10.0",
        "html_url": "https://github.com/Axcxz1/hanpi-live-queue/releases/tag/v9.10.0",
        "body": "### v9.10.0\n- 修复弹幕体验",
        "prerelease": False,
        "draft": False,
    }
    res2 = await client.post("/api/admin/update/check", json={})
    assert res2.json()["should_notify"] is True
    assert res2.json()["latest_version"] == "v9.10.0"

    # 手动关闭更新提醒：should_notify=False，但仍允许用户显式点“立即检查更新”报错降级提示
    off_res = await client.post("/api/admin/update/preferences", json={"enabled": False})
    assert off_res.status_code == 200
    assert off_res.json()["enabled"] is False
    assert off_res.json()["should_notify"] is False

    payload_holder["exc"] = RuntimeError("GitHub 请求过于频繁，已触发匿名限流")
    err_res = await client.post("/api/admin/update/check", json={})
    assert err_res.status_code == 200
    assert err_res.json()["status"] == "error"
    assert err_res.json()["should_notify"] is False
    assert "限流" in err_res.json()["error"]

    # 严格参数校验应拒绝未知字段
    bad = await client.post("/api/admin/update/preferences", json={"unknown": 1})
    assert bad.status_code == 422


@pytest.mark.asyncio
async def test_lifespan_startup_checks_when_enabled_and_skips_when_disabled(tmp_path, monkeypatch):
    monkeypatch.delenv("LIVE_QUEUE_DISABLE_UPDATE_CHECK", raising=False)
    db_path = tmp_path / "life.db"
    cfg = {
        "host": "127.0.0.1",
        "port": 8000,
        "adapter": "mock",
        "database_path": str(db_path),
        "admin_token": "lifespan-admin-token-1234",
        "overlay_token": "lifespan-overlay-token-1234",
    }
    calls = 0

    async def fake_fetcher():
        nonlocal calls
        calls += 1
        return {
            "tag_name": "v9.9.9",
            "html_url": "https://github.com/Axcxz1/hanpi-live-queue/releases/tag/v9.9.9",
            "body": "启动自动检查测试",
            "prerelease": False,
            "draft": False,
        }

    saved_bootstrap = getattr(app.state, "bootstrap_config", None)
    saved_fetcher = getattr(app.state, "update_fetcher", None)
    app.state.bootstrap_config = cfg
    app.state.update_fetcher = fake_fetcher
    try:
        async with app.router.lifespan_context(app):
            task = getattr(app.state, "update_task", None)
            assert task is not None
            await asyncio.wait_for(task, timeout=2.0)
            info = app.state.update_manager.state_dict(enabled=True, ignored_version="")
            assert info["should_notify"] is True
            assert calls == 1
            await app.state.core.set_update_preferences(enabled=False)

        # 关闭提醒后再次启动：不应在启动阶段发起任何外网更新请求
        calls_before = calls
        async with app.router.lifespan_context(app):
            assert getattr(app.state, "update_task", None) is None
            assert calls == calls_before
    finally:
        app.state.bootstrap_config = saved_bootstrap
        app.state.update_fetcher = saved_fetcher


def test_admin_html_contains_update_controls():
    html = (ROOT / "static" / "admin.html").read_text(encoding="utf-8")
    for token in (
        "updateInfo.should_notify",
        "skipThisUpdateVersion",
        "disableUpdateReminder",
        "toggleUpdateEnabled",
        "clearIgnoredUpdate",
        "checkUpdatesNow",
        "loadUpdateStatus(retriesLeft = 4)",
        "updateReqSeq",
        "updateUnmounted",
        "/api/admin/update",
    ):
        assert token in html


@pytest.mark.asyncio
async def test_update_manager_enforces_wall_clock_total_timeout():
    async def stalled_fetcher():
        await asyncio.sleep(1.0)
        return {"tag_name": "v9.9.9"}

    mgr = UpdateManager(current_version="v1.1.2", fetcher=stalled_fetcher, total_timeout_sec=0.05)
    await mgr.check_once()
    state = mgr.state_dict(enabled=True, ignored_version="")
    assert state["status"] == "error" and "超时" in state["error"]
    assert state["should_notify"] is False


@pytest.mark.asyncio
async def test_persist_config_preserves_explicit_update_check_enabled_and_omits_default(tmp_path, monkeypatch):
    import json

    cfg_path = tmp_path / "config.json"
    db_path = tmp_path / "queue.db"
    cfg_path.write_text(json.dumps({
        "host": "127.0.0.1",
        "port": 8000,
        "adapter": "mock",
        "database_path": str(db_path),
        "admin_token": "persist-admin-token-1234",
        "overlay_token": "persist-overlay-token-1234",
        "update_check_enabled": False,
    }), encoding="utf-8")
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))
    monkeypatch.delenv("LIVE_QUEUE_DISABLE_UPDATE_CHECK", raising=False)

    from app import load_config
    loaded = load_config()
    assert loaded["update_check_enabled"] is False

    calls = 0

    async def should_not_run():
        nonlocal calls
        calls += 1
        return {"tag_name": "v9.9.9"}

    saved_bootstrap = getattr(app.state, "bootstrap_config", None)
    saved_fetcher = getattr(app.state, "update_fetcher", None)
    app.state.bootstrap_config = loaded
    app.state.update_fetcher = should_not_run
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://testserver",
                headers={"Authorization": "Bearer persist-admin-token-1234"},
            ) as client:
                r = await client.post("/api/admin/setup", json={"adapter": "mock"})
                assert r.status_code == 200
            assert getattr(app.state, "update_task", None) is None

        raw_after = json.loads(cfg_path.read_text(encoding="utf-8"))
        assert raw_after["update_check_enabled"] is False
        reloaded = load_config()
        assert reloaded["update_check_enabled"] is False
        app.state.bootstrap_config = reloaded
        async with app.router.lifespan_context(app):
            assert getattr(app.state, "update_task", None) is None
        assert calls == 0

        # 当配置文件未写 update_check_enabled 时，保存接入设置后也不应凭空写入该键
        cfg_plain = tmp_path / "plain.json"
        cfg_plain.write_text(json.dumps({
            "adapter": "mock",
            "database_path": str(tmp_path / "plain.db"),
            "admin_token": "plain-admin-token-1234",
            "overlay_token": "plain-overlay-token-1234",
        }), encoding="utf-8")
        monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_plain))
        app.state.bootstrap_config = load_config()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://testserver",
                headers={"Authorization": "Bearer plain-admin-token-1234"},
            ) as client:
                r = await client.post("/api/admin/setup", json={"adapter": "mock"})
                assert r.status_code == 200
        assert "update_check_enabled" not in json.loads(cfg_plain.read_text(encoding="utf-8"))
    finally:
        app.state.bootstrap_config = saved_bootstrap
        app.state.update_fetcher = saved_fetcher


@pytest.mark.asyncio
async def test_update_manager_lock_wait_respects_total_timeout():
    gate = asyncio.Event()

    async def slow_fetcher():
        await gate.wait()
        return {"tag_name": "v9.9.9"}

    mgr = UpdateManager(current_version="v1.1.2", fetcher=slow_fetcher, total_timeout_sec=0.08)
    first = asyncio.create_task(mgr.check_once())
    await asyncio.sleep(0.01)
    start = asyncio.get_running_loop().time()
    await mgr.check_once()
    elapsed = asyncio.get_running_loop().time() - start
    assert elapsed < 0.25
    assert mgr.status in ("checking", "error")
    gate.set()
    await first


@pytest.mark.asyncio
async def test_reenable_update_preferences_marks_checking_and_completes(tmp_path, monkeypatch):
    monkeypatch.delenv("LIVE_QUEUE_DISABLE_UPDATE_CHECK", raising=False)
    core = QueueCore(tmp_path / "reenable.db", {})
    await core.open()
    await core.set_update_preferences(enabled=False)
    isolated_app = FastAPI()
    isolated_app.include_router(app.router)
    isolated_app.add_exception_handler(QueueError, queue_error_handler)
    isolated_app.state.config = {
        "admin_token": "reenable-admin-tok",
        "overlay_token": "reenable-ov-tok",
    }
    isolated_app.state.core = core
    isolated_app.state.mock = MockAdapter(core.handle_event)

    release_gate = asyncio.Event()

    async def deferred_fetcher():
        await release_gate.wait()
        return {
            "tag_name": "v9.8.0",
            "html_url": "https://github.com/Axcxz1/hanpi-live-queue/releases/tag/v9.8.0",
            "body": "new",
            "prerelease": False,
            "draft": False,
        }

    isolated_app.state.update_fetcher = deferred_fetcher
    isolated_app.state.update_manager = UpdateManager(current_version="v1.1.2", fetcher=deferred_fetcher)
    try:
        transport = httpx.ASGITransport(app=isolated_app, raise_app_exceptions=False)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
            headers={"Authorization": "Bearer reenable-admin-tok"},
        ) as client:
            resp = await client.post("/api/admin/update/preferences", json={"enabled": True})
            assert resp.status_code == 200
            assert resp.json()["status"] == "checking"
            release_gate.set()
            await asyncio.sleep(0.05)
            polled = await client.get("/api/admin/update")
            assert polled.status_code == 200
            assert polled.json()["status"] == "available"
            assert polled.json()["latest_version"] == "v9.8.0"
    finally:
        task = getattr(isolated_app.state, "update_task", None)
        if task is not None:
            task.cancel()
            try:
                await task
            except BaseException:
                pass
        await core.close()
