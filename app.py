from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os
import re
import secrets
import time
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Literal
from urllib.parse import urlencode, urlsplit

from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from adapters.base import describe_adapter_error
from adapters.mock import MockAdapter
from queue_core import QueueCore, QueueError
from update_checker import UpdateManager
from version import APP_VERSION

ROOT = Path(__file__).resolve().parent
log = logging.getLogger(__name__)
# 禁止 uvicorn.error 输出 INFO 级 "WebSocket /ws?token=..." 导致明文令牌落盘；
# 模块级与 lifespan 均设置，保证 python app.py 与 uvicorn app:app 都生效且保留本模块 WARNING 提示。
logging.getLogger("uvicorn.error").setLevel(logging.WARNING)


class ActionBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    request_id: str = Field(min_length=8, max_length=128)
    action: Literal["add", "accepting", "queue_requirement", "rules", "clear_main", "clear_hold",
                    "clear_manual_order", "next", "note", "delete", "top", "untop", "move", "hold",
                    "restore", "announcement", "hold_title", "set_payment", "display", "undo"]
    uid: str = Field(default="", max_length=256)
    nickname: str = Field(default="", max_length=128)
    note: str = Field(default="", max_length=4096)
    announcement: str = Field(default="", max_length=4096)
    hold_title: str = Field(default="", max_length=64)
    captain: bool = False
    guard_level: int | None = Field(default=None, ge=0, le=3)
    clear_gift_priority: bool | None = None
    amount: str = Field(default="0", max_length=32)
    accepting: bool | None = None
    queue_requirement: Literal["all", "medal", "medal_wearing", "guard"] | None = None
    require_follow: bool | None = None
    require_medal: bool | None = None
    require_medal_wearing: bool | None = None
    require_medal_level: int | None = Field(default=None, ge=0, le=200)
    require_guard: bool | None = None
    guard_priority_enabled: bool | None = None
    gift_priority_enabled: bool | None = None
    priority_order: Literal["guard_first", "gift_first"] | None = None
    gift_amount_enabled: bool | None = None
    min_gift_price: str | None = Field(default=None, max_length=32)
    gift_name_enabled: bool | None = None
    priority_gift_names: list[str] | None = Field(default=None, max_length=50)
    blind_box_mode: Literal["cost", "output"] | None = None
    allow_free_hold: bool | None = None
    dm_control_enabled: bool | None = None
    dm_control_uids: list[str] | None = Field(default=None, max_length=100)
    cycle_id: int | None = Field(default=None, ge=1)
    target_position: int | None = Field(default=None, ge=1, le=5000)
    expected_revision: int | None = Field(default=None, ge=0)
    expected_updated_at: int | None = Field(default=None, ge=0)
    overlay_font_size: int | None = Field(default=None, ge=12, le=48)
    overlay_name_font_size: int | None = Field(default=None, ge=14, le=60)
    overlay_badge_font_size: int | None = Field(default=None, ge=10, le=40)
    overlay_stats_font_size: int | None = Field(default=None, ge=12, le=48)
    overlay_announcement_font_size: int | None = Field(default=None, ge=12, le=60)
    overlay_announcement_scroll: Literal["auto", "always", "off"] | None = None
    overlay_show_stats: bool | None = None
    overlay_show_badge: bool | None = None
    overlay_show_note_prefix: bool | None = None
    overlay_ui_scale: int | None = Field(default=None, ge=50, le=150)
    overlay_visible_count: int | None = Field(default=None, ge=1, le=50)
    overlay_hold_visible_count: int | None = Field(default=None, ge=1, le=50)
    overlay_scroll_speed: int | None = Field(default=None, ge=0, le=200)
    overlay_theme: Literal["starlight", "glass", "cyber", "gold"] | None = None
    overlay_opacity: int | None = Field(default=None, ge=30, le=100)

    @model_validator(mode="after")
    def validate_action(self):
        self.uid = self.uid.strip()
        if self.action == "display" and any(value is None for value in (
            self.overlay_font_size, self.overlay_visible_count, self.overlay_scroll_speed
        )):
            raise ValueError("需要完整的字号、可见人数和滚动速度设置")
        if self.action in ("add", "note", "delete", "top", "untop", "move", "hold", "restore", "set_payment"):
            if not self.uid:
                raise ValueError("此操作需要 UID")
        if self.action in ("note", "delete", "top", "untop", "move", "hold", "restore", "set_payment"):
            if self.cycle_id is None:
                raise ValueError("此操作需要 cycle_id")
        if self.action == "move" and self.target_position is None:
            raise ValueError("调整名次需要 target_position")
        if self.action == "accepting" and self.accepting is None:
            raise ValueError("需要 accepting 布尔值")
        if self.action == "queue_requirement" and self.queue_requirement is None:
            raise ValueError("需要 queue_requirement 条件")
        if self.action in ("clear_main", "clear_hold", "clear_manual_order", "move"):
            if self.expected_revision is None:
                raise ValueError("此操作需要 expected_revision")
        return self


class SimulateBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    request_id: str = Field(min_length=8, max_length=128)
    kind: Literal["danmaku", "gift", "guard", "super_chat"]
    uid: str = Field(min_length=1, max_length=256)
    nickname: str = Field(default="", max_length=128)
    text: str = Field(default="排队", max_length=4096)
    guard_level: int = Field(default=0, ge=0, le=3)
    paid: bool = False
    amount: str = Field(default="0", max_length=32)
    fans_medal_level: int = Field(default=0, ge=0, le=200)
    fans_medal_wearing: bool = False
    gift_name: str = Field(default="", max_length=128)
    blind_gift_name: str = Field(default="", max_length=128)
    blind_output_amount: str = Field(default="", max_length=32)
    is_moderator: bool = False

    @model_validator(mode="after")
    def normalize_uid(self):
        self.uid = self.uid.strip()
        if not self.uid:
            raise ValueError("UID 不能为空")
        return self


class SetupBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    adapter: Literal["mock", "bilibili", "bilibili_web"]
    app_id: str = Field(default="", max_length=64)
    access_key_id: str = Field(default="", max_length=256)
    access_key_secret: str = Field(default="", max_length=256)
    identity_code: str = Field(default="", max_length=256)
    room_id: str = Field(default="", max_length=2048)
    sessdata: str = Field(default="", max_length=1024)
    buvid3: str = Field(default="", max_length=256)
    qr_id: str = Field(default="", max_length=128)
    clear_legacy_uids: bool = False


class UpdatePreferencesBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool | None = None
    ignored_version: str | None = Field(default=None, max_length=64)


def _initial_adapter_status(adapter_name: str) -> dict:
    if adapter_name == "mock":
        return {"state": "connected", "label": "离线体验", "detail": "", "updated_at": int(time.time() * 1000)}
    return {"state": "connecting", "label": "正在连接 B 站...", "detail": "", "updated_at": int(time.time() * 1000)}


def _make_status_callback(target_app: FastAPI, core: QueueCore, generation: int):
    async def _on_status(status: dict) -> None:
        if getattr(target_app.state, "adapter_generation", 0) != generation:
            return
        await core.set_adapter_status(status)
    return _on_status


def _build_adapter(core: QueueCore, mock: MockAdapter, config: dict, on_status=None):
    if config["adapter"] == "bilibili":
        from adapters.bilibili import BilibiliOpenLiveAdapter
        adapter = BilibiliOpenLiveAdapter(core.handle_event, config.get("bilibili", {}))
        adapter.on_status = on_status
        return adapter
    if config["adapter"] == "bilibili_web":
        from adapters.bilibili_web import BilibiliWebAdapter
        adapter = BilibiliWebAdapter(core.handle_event, config.get("bilibili_web", {}))
        adapter.on_status = on_status
        return adapter
    return mock


def _sanitized_setup(config: dict, uid_counts: dict | None = None) -> dict:
    bili = config.get("bilibili") or {}
    web = config.get("bilibili_web") or {}
    return {
        "needs_setup": bool(config.get("_needs_setup", False)),
        "adapter": config.get("adapter", "mock"),
        "uid_counts": uid_counts or {
            "entries_numeric": 0, "entries_open_id": 0,
            "pending_numeric": 0, "pending_open_id": 0,
        },
        "bilibili": {
            "app_id": str(bili.get("app_id", "") or ""),
            "has_access_key_id": bool(str(bili.get("access_key_id", "") or "").strip()),
            "has_access_key_secret": bool(str(bili.get("access_key_secret", "") or "").strip()),
            "has_identity_code": bool(str(bili.get("identity_code", "") or "").strip()),
        },
        "bilibili_web": {
            "room_id": str(web.get("room_id", "") or ""),
            "has_sessdata": bool(str(web.get("sessdata", "") or "").strip()),
            "uid": int(web["uid"]) if str(web.get("uid", "") or "").isdigit() else 0,
        },
    }


def _persist_config(config: dict) -> None:
    raw_path = config.get("_config_path")
    if not raw_path:
        return
    path = Path(raw_path)
    db_path = Path(config["database_path"])
    try:
        db_saved = str(db_path.relative_to(path.parent))
    except ValueError:
        db_saved = str(db_path)
    bili = config.get("bilibili") or {}
    web = config.get("bilibili_web") or {}
    data = {
        "host": config.get("host", "127.0.0.1"),
        "port": int(config.get("port", 8000)),
        "database_path": db_saved,
        "adapter": config.get("adapter", "mock"),
        "min_gift_price": config.get("min_gift_price", 5.0),
        "max_note_length": config.get("max_note_length", 15),
        "show_hold_queue_on_overlay": config.get("show_hold_queue_on_overlay", True),
        "overlay_main_limit": config.get("overlay_main_limit", 12),
        "idle_shutdown_seconds": config.get("idle_shutdown_seconds", 0),
        "admin_token": config["admin_token"],
        "overlay_token": config["overlay_token"],
        "public_base_url": config.get("public_base_url", ""),
        "bilibili": {
            "app_id": str(bili.get("app_id", "") or ""),
            "access_key_id": str(bili.get("access_key_id", "") or ""),
            "access_key_secret": str(bili.get("access_key_secret", "") or ""),
            "identity_code": str(bili.get("identity_code", "") or ""),
        },
        "bilibili_web": {
            "room_id": str(web.get("room_id", "") or ""),
            "sessdata": str(web.get("sessdata", "") or ""),
            "buvid3": str(web.get("buvid3", "") or ""),
        },
    }
    if "update_check_enabled" in config:
        data["update_check_enabled"] = bool(config["update_check_enabled"])
    if str(web.get("uid", "") or "").isdigit() and int(web["uid"]) > 0:
        data["bilibili_web"]["uid"] = int(web["uid"])
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    _restrict_file_permissions(tmp)
    os.replace(tmp, path)
    _restrict_file_permissions(path)
    for log_candidate in {ROOT / "live-queue.log", path.parent / "live-queue.log"}:
        _redact_log_tokens(log_candidate)


_LOG_TOKEN_RE = re.compile(rb"token=[^\s&\"']+")


def _redact_log_tokens(log_path: Path) -> None:
    """首次向导将临时令牌固化进 config.json 后，原地等字节脱敏日志中的管理令牌并收紧日志权限。"""
    try:
        if not log_path.is_file():
            return
        with open(log_path, "r+b") as fh:
            raw = fh.read()
            if b"token=" not in raw:
                return
            redacted = _LOG_TOKEN_RE.sub(
                lambda m: b"tok***" + b"*" * (len(m.group(0)) - 6),
                raw,
            )
            if redacted != raw:
                fh.seek(0)
                fh.write(redacted)
                fh.flush()
        _restrict_file_permissions(log_path)
    except Exception as exc:
        log.warning("清理日志中的临时令牌失败（%s）", type(exc).__name__)


def _restrict_file_permissions(path: Path) -> None:
    """尽量将配置文件收紧为仅当前系统用户可读写，避免同机其他账户读取明文凭据。"""
    try:
        if os.name == "nt":
            import subprocess
            user = os.environ.get("USERNAME", "").strip()
            if user:
                res = subprocess.run(
                    ["icacls", str(path), "/inheritance:r", "/grant:r", f"{user}:F"],
                    creationflags=0x08000000, capture_output=True, timeout=5,
                )
                if res.returncode != 0:
                    log.warning("未能自动收紧配置文件权限（icacls 返回 %s）：%s", res.returncode, path.name)
        else:
            os.chmod(path, 0o600)
    except Exception as exc:
        log.warning("未能自动收紧配置文件权限（%s）：%s", type(exc).__name__, path.name)


def _prune_qr_sessions(target_app: FastAPI) -> dict[str, dict]:
    sessions = getattr(target_app.state, "qr_sessions", None)
    if sessions is None:
        sessions = {}
        target_app.state.qr_sessions = sessions
    now = time.monotonic()
    for key in [k for k, v in sessions.items() if now - v["created_at"] > 300]:
        sessions.pop(key, None)
    return sessions


def load_config() -> dict:
    path = Path(os.environ.get("LIVE_QUEUE_CONFIG", str(ROOT / "config.json"))).resolve()
    if path.exists():
        _restrict_file_permissions(path)
        config = json.loads(path.read_text(encoding="utf-8-sig"))
        if not isinstance(config, dict):
            raise ValueError("配置必须是 JSON 对象")
        config["_needs_setup"] = False
    else:
        config = {}
        config["_needs_setup"] = True
        log.warning("未找到 config.json，使用本地 Mock 默认配置")
    config["_config_path"] = str(path)
    config.setdefault("host", "127.0.0.1")
    config.setdefault("port", 8000)
    port_val = config["port"]
    if type(port_val) is not int or not 1 <= port_val <= 65535:
        raise ValueError("port 必须为 1 至 65535 的整数")
    config.setdefault("adapter", "mock")
    config.setdefault("database_path", "queue.db")
    config.setdefault("idle_shutdown_seconds", 0)
    idle_sec = config["idle_shutdown_seconds"]
    if type(idle_sec) is not int or idle_sec < 0:
        raise ValueError("idle_shutdown_seconds 必须为非负整数")
    if "update_check_enabled" in config and type(config["update_check_enabled"]) is not bool:
        raise ValueError("update_check_enabled 必须为布尔值")
    if config["adapter"] not in ("mock", "bilibili", "bilibili_web"):
        raise ValueError("adapter 只能为 mock、bilibili 或 bilibili_web")
    generated_admin = False
    overlay_persistent = True
    for key in ("admin_token", "overlay_token"):
        value = config.get(key)
        if value in (None, "", "CHANGE_ME", "CHANGE_ME_TOO"):
            config[key] = secrets.token_urlsafe(32)
            if key == "admin_token":
                generated_admin = True
            else:
                overlay_persistent = False
            log.warning("%s 使用本次运行临时令牌；固定令牌请写入 config.json", key)
        elif not isinstance(value, str) or len(value) < 16:
            raise ValueError(f"{key} 至少需要 16 字符")
    config["_generated_admin_token"] = generated_admin
    config["_overlay_token_persistent"] = overlay_persistent
    if config["admin_token"] == config["overlay_token"]:
        raise ValueError("管理令牌与展示令牌不能相同")
    database = Path(config["database_path"])
    config["database_path"] = str(database if database.is_absolute() else path.parent / database)
    public_url = config.get("public_base_url", "")
    if public_url:
        parts = urlsplit(public_url)
        if parts.scheme not in ("http", "https") or not parts.netloc or parts.query or parts.fragment:
            raise ValueError("public_base_url 必须是无查询参数的 HTTP(S) 根地址")
        if parts.path not in ("", "/") or parts.username or parts.password:
            raise ValueError("V1 public_base_url 不支持路径前缀或内嵌密码")
    return config


def supplied_token(connection) -> str:
    authorization = connection.headers.get("authorization", "")
    if authorization.startswith("Bearer "):
        return authorization[7:]
    return connection.query_params.get("token", "")


def token_role(connection) -> str | None:
    token = supplied_token(connection).encode()
    config = connection.app.state.config
    if hmac.compare_digest(token, config["admin_token"].encode()):
        return "admin"
    if hmac.compare_digest(token, config["overlay_token"].encode()):
        return "overlay"
    return None


async def require_admin(request: Request):
    if token_role(request) != "admin":
        raise HTTPException(401, "需要有效的管理员令牌")


def project_snapshot(snapshot: dict, role: str) -> dict:
    if role == "admin":
        return snapshot
    # 只生成新对象，绝不修改被其他订阅者共用的完整快照。
    fields = ("cycle_id", "number", "nickname", "note", "tier", "guard_level",
              "effective_amount", "effective_amount_milli", "hold_at", "location")

    def item(entry):
        return {key: entry[key] for key in fields if key in entry}

    result = {key: snapshot[key] for key in
              ("instance_id", "revision", "live_seq", "accepting", "queue_requirement",
               "announcement", "stats", "guard_stats", "display")}
    result["serving"] = item(snapshot["serving"]) if snapshot["serving"] else None
    result["main"] = [item(entry) for entry in snapshot["main"]]
    result["hold"] = ([item(entry) for entry in snapshot["hold"]]
                      if snapshot["display"]["show_hold_queue_on_overlay"] else [])
    return result


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.getLogger("uvicorn.error").setLevel(logging.WARNING)
    config = getattr(app.state, "bootstrap_config", None) or load_config()
    core = QueueCore(config["database_path"], config)
    app.state.adapter_generation = 1
    on_status = _make_status_callback(app, core, 1)
    mock = MockAdapter(core.handle_event, on_status=on_status)
    adapter = _build_adapter(core, mock, config, on_status=on_status)
    await core.open()
    app.state.config, app.state.core, app.state.mock = config, core, mock
    app.state.active_ws = 0
    app.state.ws_clients = set()
    app.state.had_ws_client = False
    app.state.idle_shutdown_task = None
    app.state.shutdown_tasks = set()
    app.state.qr_sessions = {}
    app.state.adapter_lock = asyncio.Lock()
    app.state.adapter_task = None
    app.state.pending_rollback_state = None
    app.state.update_task = None
    try:
        await core.set_adapter_status(_initial_adapter_status(config["adapter"]))
        app.state.adapter_task = _start_adapter_task(adapter, app, 1)
        update_manager = UpdateManager(
            current_version=APP_VERSION,
            fetcher=getattr(app.state, "update_fetcher", None),
        )
        app.state.update_manager = update_manager
        enabled_in_db, _ = await core.get_update_preferences()
        if _should_auto_check_updates(config, enabled_in_db):
            update_manager.mark_checking()
            app.state.update_task = asyncio.create_task(
                update_manager.check_once(), name="startup-update-check"
            )
        local_host = config["host"]
        if local_host in ("0.0.0.0", "::"):
            local_host = "127.0.0.1"
        if ":" in local_host:
            local_host = f"[{local_host}]"
        # 仅启动终端显示管理入口；固定令牌不输出明文 token，临时令牌仅在此行提示以便发现。
        if config.get("_generated_admin_token", False):
            log.warning("管理入口：http://%s:%s/admin?%s", local_host, config["port"],
                        urlencode({"token": config["admin_token"]}))
        else:
            log.warning("管理入口：http://%s:%s/admin（令牌已按 config.json 固定）",
                        local_host, config["port"])
        yield
    finally:
        update_task = getattr(app.state, "update_task", None)
        if update_task is not None:
            update_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await update_task
        idle_task = getattr(app.state, "idle_shutdown_task", None)
        if idle_task is not None:
            idle_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await idle_task
        for stask in list(getattr(app.state, "shutdown_tasks", ())):
            stask.cancel()
        if getattr(app.state, "shutdown_tasks", None):
            await asyncio.gather(*app.state.shutdown_tasks, return_exceptions=True)
        adapter_task = getattr(app.state, "adapter_task", None)
        if adapter_task is not None:
            adapter_task.cancel()
        try:
            if adapter_task is not None:
                await adapter_task
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            log.warning("关闭适配器任务时出现异常（%s）", type(exc).__name__)
        finally:
            await core.close()
            pid_file = ROOT / "live-queue.pid"
            if pid_file.is_file():
                with suppress(OSError):
                    recorded = pid_file.read_text(encoding="utf-8").strip()
                    if recorded in (str(os.getpid()), str(os.getppid())):
                        pid_file.unlink(missing_ok=True)


app = FastAPI(title="Live Queue V1", lifespan=lifespan, docs_url=None, redoc_url=None,
              openapi_url=None)


@app.middleware("http")
async def response_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["X-Content-Type-Options"] = "nosniff"
    is_overlay = request.url.path == "/overlay"
    response.headers["X-Frame-Options"] = "SAMEORIGIN" if is_overlay else "DENY"
    frame_ancestors = "'self'" if is_overlay else "'none'"
    host = (request.headers.get("host") or "").strip()
    connect_src = ["'self'"]
    if host and all(c.isalnum() or c in ".-:[]" for c in host):
        ws_scheme = "wss" if request.url.scheme == "https" else "ws"
        connect_src.append(f"{ws_scheme}://{host}")
    cfg = getattr(request.app.state, "config", None) or {}
    pub = str(cfg.get("public_base_url") or "").strip()
    if pub:
        pub_parts = urlsplit(pub)
        if pub_parts.scheme in ("http", "https") and pub_parts.netloc:
            pub_ws = "wss" if pub_parts.scheme == "https" else "ws"
            candidate_ws = f"{pub_ws}://{pub_parts.netloc}"
            if candidate_ws not in connect_src:
                connect_src.append(candidate_ws)
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; script-src 'self' 'unsafe-inline' 'unsafe-eval'; "
        "style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
        f"connect-src {' '.join(connect_src)}; frame-ancestors {frame_ancestors}"
    )
    return response


@app.exception_handler(QueueError)
async def queue_error_handler(request: Request, exc: QueueError):
    return JSONResponse({"detail": str(exc)}, status_code=exc.status)


@app.get("/health")
async def health():
    return {"status": "ok", "service": "live-queue"}


@app.get("/api/snapshot")
async def snapshot(request: Request):
    role = token_role(request)
    if role is None:
        raise HTTPException(401, "令牌无效")
    return project_snapshot(await request.app.state.core.snapshot(), role)


@app.get("/api/admin/overlay-link", dependencies=[Depends(require_admin)])
async def overlay_link(request: Request):
    config = request.app.state.config
    base = config.get("public_base_url") or str(request.base_url)
    version = str((ROOT / "static" / "overlay.html").stat().st_mtime_ns)
    port = int(config.get("port", 8000))
    boot_uri = (ROOT / "static" / "overlay-boot.html").resolve().as_uri()
    persistent = bool(config.get("_overlay_token_persistent", True))
    url = base.rstrip("/") + "/overlay?" + urlencode({
        "token": config["overlay_token"], "v": version,
    })
    boot_url = (
        boot_uri + "?" + urlencode({
            "port": port, "token": config["overlay_token"], "v": version,
        })
        if persistent else ""
    )
    return {
        "url": url,
        "boot_url": boot_url,
        "persistent": persistent,
    }


@app.post("/api/admin/actions", dependencies=[Depends(require_admin)])
async def action(body: ActionBody, request: Request):
    if body.action == "set_payment" and body.expected_updated_at is None:
        raise HTTPException(422, "修改身份或金额时必须传入 expected_updated_at")
    return await request.app.state.core.action(body.model_dump())


@app.post("/api/admin/simulate", dependencies=[Depends(require_admin)])
async def simulate(body: SimulateBody, request: Request):
    try:
        return await request.app.state.mock.emit(**body.model_dump())
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.get("/api/admin/setup", dependencies=[Depends(require_admin)])
async def get_setup(request: Request):
    counts = await request.app.state.core.adapter_uid_counts()
    return _sanitized_setup(request.app.state.config, counts)


@app.post("/api/admin/bilibili-web/qr-start", dependencies=[Depends(require_admin)])
async def bilibili_web_qr_start(request: Request):
    from adapters.bilibili_web import qr_generate

    sessions = _prune_qr_sessions(request.app)
    try:
        qrcode_key, _, svg_data_uri = await qr_generate()
    except Exception as exc:
        raise HTTPException(502, f"生成 B 站登录二维码失败：{type(exc).__name__}") from exc
    qr_id = secrets.token_urlsafe(16)
    sessions[qr_id] = {
        "qrcode_key": qrcode_key,
        "created_at": time.monotonic(),
        "status": "waiting",
        "sessdata": "",
        "buvid3": "",
        "uid": 0,
    }
    return {"qr_id": qr_id, "svg_data_uri": svg_data_uri}


@app.get("/api/admin/bilibili-web/qr-poll", dependencies=[Depends(require_admin)])
async def bilibili_web_qr_poll(qr_id: str, request: Request):
    from adapters.bilibili_web import qr_poll

    sessions = _prune_qr_sessions(request.app)
    session = sessions.get(qr_id)
    if session is None:
        raise HTTPException(404, "二维码会话不存在或已过期，请重新生成")
    if session["status"] == "confirmed":
        return {"status": "confirmed", "message": "扫码登录成功！填好房间号后点保存即可生效",
                "uid": session["uid"]}
    try:
        result = await qr_poll(session["qrcode_key"])
    except Exception as exc:
        raise HTTPException(502, f"查询扫码状态失败：{type(exc).__name__}") from exc
    session["status"] = result["status"]
    if result["status"] == "confirmed":
        session["sessdata"] = result.get("sessdata", "")
        session["buvid3"] = result.get("buvid3", "")
        session["uid"] = int(result.get("uid") or 0)
    return {
        "status": result["status"],
        "message": result.get("message", ""),
        "uid": session["uid"] if result["status"] == "confirmed" else 0,
    }


@app.post("/api/admin/setup", dependencies=[Depends(require_admin)])
async def save_setup(body: SetupBody, request: Request):
    target_app = request.app
    async with target_app.state.adapter_lock:
        current = target_app.state.config
        prev_bili = dict(current.get("bilibili") or {})
        prev_web = dict(current.get("bilibili_web") or {})

        new_bili = {
            "app_id": body.app_id.strip() or str(prev_bili.get("app_id", "") or ""),
            "access_key_id": body.access_key_id.strip() or str(prev_bili.get("access_key_id", "") or ""),
            "access_key_secret": body.access_key_secret.strip() or str(prev_bili.get("access_key_secret", "") or ""),
            "identity_code": body.identity_code.strip() or str(prev_bili.get("identity_code", "") or ""),
        }
        qr_sessdata, qr_buvid3, qr_uid = "", "", 0
        if body.adapter == "bilibili_web" and body.qr_id.strip():
            sessions = _prune_qr_sessions(target_app)
            qr_session = sessions.get(body.qr_id.strip())
            if qr_session is None or qr_session.get("status") != "confirmed":
                raise HTTPException(422, "二维码尚未确认登录或已过期，请重新扫码")
            qr_sessdata = qr_session.get("sessdata", "")
            qr_buvid3 = qr_session.get("buvid3", "")
            qr_uid = int(qr_session.get("uid") or 0)

        raw_room_input = body.room_id.strip() or str(prev_web.get("room_id", "") or "")
        if body.adapter == "bilibili_web":
            from adapters.bilibili_web import parse_room_id
            try:
                raw_room_input = str(parse_room_id(raw_room_input))
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc

        manual_sessdata = body.sessdata.strip()
        if manual_sessdata:
            if (len(manual_sessdata) < 10 or any(c.isspace() for c in manual_sessdata)
                    or ";" in manual_sessdata or "=" in manual_sessdata):
                raise HTTPException(
                    422, "SESSDATA 格式不正确：请只粘贴 SESSDATA 的值，不要粘贴整段 Cookie"
                )
        new_web = {
            "room_id": raw_room_input,
            "sessdata": manual_sessdata or qr_sessdata or str(prev_web.get("sessdata", "") or ""),
            "buvid3": body.buvid3.strip() or qr_buvid3 or str(prev_web.get("buvid3", "") or ""),
        }
        if qr_uid > 0:
            new_web["uid"] = qr_uid
        elif str(prev_web.get("uid", "") or "").isdigit() and int(prev_web["uid"]) > 0 and not body.sessdata.strip():
            new_web["uid"] = int(prev_web["uid"])

        candidate = dict(current)
        candidate["adapter"] = body.adapter
        candidate["bilibili"] = new_bili
        candidate["bilibili_web"] = new_web
        candidate["_needs_setup"] = False

        next_generation = getattr(target_app.state, "adapter_generation", 0) + 1
        next_on_status = _make_status_callback(target_app, target_app.state.core, next_generation)
        # 先构造并校验新适配器，再落盘配置与热切换，避免配置错误破坏现有连接。
        try:
            new_adapter = _build_adapter(
                target_app.state.core, target_app.state.mock, candidate, on_status=next_on_status
            )
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

        raw_cfg_path = current.get("_config_path")
        cfg_file = Path(raw_cfg_path) if raw_cfg_path else None
        rollback_tmp = cfg_file.with_suffix(cfg_file.suffix + ".rollback.tmp") if cfg_file else None
        pending_rollback = getattr(target_app.state, "pending_rollback_state", None)
        if isinstance(pending_rollback, tuple) and len(pending_rollback) == 2:
            had_cfg_file, prev_cfg_bytes = pending_rollback
        else:
            had_cfg_file = bool(cfg_file and cfg_file.is_file())
            prev_cfg_bytes = cfg_file.read_bytes() if had_cfg_file else None

        persist_task: asyncio.Task | None = None
        target_app.state.adapter_generation = next_generation
        old_task = getattr(target_app.state, "adapter_task", None)
        target_app.state.adapter_task = None
        try:
            if old_task is not None:
                old_task.cancel()
                results = await asyncio.gather(old_task, return_exceptions=True)
                if results and isinstance(results[0], Exception) and not isinstance(results[0], asyncio.CancelledError):
                    log.warning("停止旧适配器任务时出现异常（%s），继续启动新适配器", type(results[0]).__name__)
            persist_task = asyncio.create_task(asyncio.to_thread(_persist_config, candidate))
            await asyncio.shield(persist_task)
            candidate["_overlay_token_persistent"] = bool(candidate.get("_config_path"))
            await target_app.state.core.set_adapter_status(_initial_adapter_status(candidate["adapter"]))
            if body.clear_legacy_uids:
                await target_app.state.core.clear_mismatched_adapter_uids(body.adapter)
            if new_adapter is target_app.state.mock:
                target_app.state.mock.on_status = next_on_status
            target_app.state.config = candidate
            target_app.state.adapter_task = _start_adapter_task(new_adapter, target_app, next_generation)
            if body.qr_id.strip():
                _prune_qr_sessions(target_app).pop(body.qr_id.strip(), None)
            target_app.state.pending_rollback_state = None
            if rollback_tmp is not None:
                with suppress(OSError):
                    rollback_tmp.unlink(missing_ok=True)
        except BaseException as exc:
            if persist_task is not None:
                while not persist_task.done():
                    try:
                        await asyncio.shield(persist_task)
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        break
                if not persist_task.cancelled():
                    with suppress(Exception):
                        persist_task.result()
            if cfg_file is not None:
                rollback_completed = False
                try:
                    if had_cfg_file and prev_cfg_bytes is not None:
                        assert rollback_tmp is not None
                        restored = False
                        staging_tmp: Path | None = None
                        try:
                            need_stage = True
                            if rollback_tmp.is_file():
                                with suppress(OSError):
                                    need_stage = rollback_tmp.read_bytes() != prev_cfg_bytes
                            if need_stage:
                                staging_tmp = cfg_file.with_name(
                                    f"{cfg_file.name}.rollback.{secrets.token_hex(4)}.tmp"
                                )
                                staging_tmp.write_bytes(prev_cfg_bytes)
                                _restrict_file_permissions(staging_tmp)
                                os.replace(staging_tmp, rollback_tmp)
                                staging_tmp = None
                            os.replace(rollback_tmp, cfg_file)
                            restored = True
                        except OSError:
                            cfg_file.write_bytes(prev_cfg_bytes)
                            restored = True
                        finally:
                            if staging_tmp is not None:
                                with suppress(OSError):
                                    staging_tmp.unlink(missing_ok=True)
                            if restored:
                                rollback_completed = True
                                target_app.state.pending_rollback_state = None
                                with suppress(OSError):
                                    rollback_tmp.unlink(missing_ok=True)
                            else:
                                target_app.state.pending_rollback_state = (True, prev_cfg_bytes)
                        _restrict_file_permissions(cfg_file)
                    elif not had_cfg_file:
                        cfg_file.unlink(missing_ok=True)
                        rollback_completed = True
                        target_app.state.pending_rollback_state = None
                except OSError as rollback_exc:
                    if not rollback_completed:
                        target_app.state.pending_rollback_state = (had_cfg_file, prev_cfg_bytes)
                    log.warning("回滚 config.json 失败（%s）", type(rollback_exc).__name__)
            restore_gen = getattr(target_app.state, "adapter_generation", next_generation) + 1
            target_app.state.adapter_generation = restore_gen
            restore_on_status = _make_status_callback(target_app, target_app.state.core, restore_gen)
            target_app.state.config = current
            try:
                old_adapter = _build_adapter(
                    target_app.state.core, target_app.state.mock, current, on_status=restore_on_status
                )
                if old_adapter is target_app.state.mock:
                    target_app.state.mock.on_status = restore_on_status
                if not isinstance(exc, asyncio.CancelledError):
                    try:
                        await target_app.state.core.set_adapter_status(_initial_adapter_status(current["adapter"]))
                    except Exception:
                        pass
                target_app.state.adapter_task = _start_adapter_task(old_adapter, target_app, restore_gen)
            except Exception as restore_exc:
                log.warning("恢复原适配器任务失败（%s）", type(restore_exc).__name__)
            raise
        try:
            counts = await target_app.state.core.adapter_uid_counts()
        except Exception as count_exc:
            log.warning("接入切换后刷新 UID 统计失败（%s）", type(count_exc).__name__)
            counts = {
                "entries_numeric": 0,
                "entries_open_id": 0,
                "pending_numeric": 0,
                "pending_open_id": 0,
            }
        return _sanitized_setup(candidate, counts)


def _start_adapter_task(adapter, target_app: FastAPI | None = None, generation: int = 0) -> asyncio.Task:
    """启动适配器后台任务，并在异常退出时立即记录日志与同步接入状态。"""
    task = asyncio.create_task(adapter.run(), name="live-adapter")

    def _on_done(done_task: asyncio.Task):
        if done_task.cancelled():
            return
        exc = done_task.exception()
        if exc is not None:
            detail = describe_adapter_error(exc)
            log.error("B站适配器后台任务异常退出（%s）：%s", type(exc).__name__, detail)
            if target_app is not None and getattr(target_app.state, "adapter_generation", 0) == generation:
                core = getattr(target_app.state, "core", None)
                if core is not None:
                    asyncio.create_task(core.set_adapter_status({
                        "state": "error",
                        "label": "B站接入异常停止",
                        "detail": detail,
                        "updated_at": int(time.time() * 1000),
                    }))

    task.add_done_callback(_on_done)
    return task


def _trigger_shutdown(target_app: FastAPI, delay: float = 0.0) -> bool:
    callback = getattr(target_app.state, "shutdown_callback", None)
    if callback is None:
        return False
    async def _close_ws(ws: WebSocket):
        with suppress(RuntimeError, WebSocketDisconnect, asyncio.TimeoutError):
            await asyncio.wait_for(ws.close(code=1001), timeout=1.0)
    async def _do():
        if delay > 0:
            await asyncio.sleep(delay)
        clients = list(getattr(target_app.state, "ws_clients", ()))
        if clients:
            await asyncio.gather(*(_close_ws(ws) for ws in clients), return_exceptions=True)
        callback()
    stask = asyncio.create_task(_do(), name="graceful-shutdown")
    target_app.state.shutdown_tasks.add(stask)
    stask.add_done_callback(target_app.state.shutdown_tasks.discard)
    return True


@app.post("/api/admin/shutdown", dependencies=[Depends(require_admin)])
async def shutdown(request: Request):
    if not _trigger_shutdown(request.app, delay=0.2):
        raise HTTPException(409, "当前启动方式不支持远程停机，请通过启动终端或进程管理器停止")
    log.warning("收到管理端关闭请求，即将优雅停止排队机")
    return {"status": "shutting_down"}


def _should_auto_check_updates(config: dict, enabled_in_db: bool) -> bool:
    if not enabled_in_db:
        return False
    if os.environ.get("LIVE_QUEUE_DISABLE_UPDATE_CHECK") == "1":
        return False
    if config.get("update_check_enabled") is False:
        return False
    return True


def _get_update_manager(target_app: FastAPI) -> UpdateManager:
    manager = getattr(target_app.state, "update_manager", None)
    if manager is None:
        manager = UpdateManager(
            current_version=APP_VERSION,
            fetcher=getattr(target_app.state, "update_fetcher", None),
        )
        target_app.state.update_manager = manager
    return manager


@app.get("/api/admin/update", dependencies=[Depends(require_admin)])
async def get_update_status(request: Request):
    manager = _get_update_manager(request.app)
    enabled, ignored = await request.app.state.core.get_update_preferences()
    return manager.state_dict(enabled=enabled, ignored_version=ignored)


@app.post("/api/admin/update/check", dependencies=[Depends(require_admin)])
async def check_updates_now(request: Request):
    manager = _get_update_manager(request.app)
    await manager.check_once()
    enabled, ignored = await request.app.state.core.get_update_preferences()
    return manager.state_dict(enabled=enabled, ignored_version=ignored)


@app.post("/api/admin/update/preferences", dependencies=[Depends(require_admin)])
async def save_update_preferences(body: UpdatePreferencesBody, request: Request):
    core = request.app.state.core
    enabled, ignored = await core.set_update_preferences(
        enabled=body.enabled,
        ignored_version=body.ignored_version,
    )
    manager = _get_update_manager(request.app)
    if (
        body.enabled is True
        and manager.checked_at == 0
        and _should_auto_check_updates(request.app.state.config, enabled)
    ):
        existing = getattr(request.app.state, "update_task", None)
        if existing is None or existing.done():
            manager.mark_checking()
            request.app.state.update_task = asyncio.create_task(
                manager.check_once(), name="re-enabled-update-check"
            )
    return manager.state_dict(enabled=enabled, ignored_version=ignored)


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    role = token_role(ws)
    if role is None:
        await ws.close(code=1008)
        return
    origin = ws.headers.get("origin")
    if origin:
        parts = urlsplit(origin)
        allowed = f"{ws.url.scheme.replace('ws', 'http')}://{ws.headers.get('host')}"
        configured = ws.app.state.config.get("public_base_url", "").rstrip("/")
        if f"{parts.scheme}://{parts.netloc}" not in (allowed, configured):
            await ws.close(code=1008)
            return
    await ws.accept()
    ws.app.state.ws_clients.add(ws)
    ws.app.state.active_ws += 1
    idle_task = getattr(ws.app.state, "idle_shutdown_task", None)
    if idle_task is not None:
        idle_task.cancel()
        ws.app.state.idle_shutdown_task = None
    core = ws.app.state.core
    queue = None
    tasks = []
    try:
        queue = await core.subscribe()
        ws.app.state.had_ws_client = True

        async def send_snapshots():
            while True:
                try:
                    current = await asyncio.wait_for(queue.get(), timeout=20)
                    payload = {"type": "snapshot", "data": project_snapshot(current, role)}
                except asyncio.TimeoutError:
                    payload = {"type": "ping"}
                await asyncio.wait_for(ws.send_json(payload), timeout=10)

        async def receive_requests():
            while True:
                message = await ws.receive_text()
                if message == "snapshot":
                    await core.refresh_subscription(queue)

        tasks = [asyncio.create_task(send_snapshots()), asyncio.create_task(receive_requests())]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    except (WebSocketDisconnect, RuntimeError, asyncio.TimeoutError):
        pass
    finally:
        for task in tasks:
            task.cancel()
        if queue is not None:
            core.unsubscribe_nowait(queue)
        ws.app.state.ws_clients.discard(ws)
        ws.app.state.active_ws = max(0, ws.app.state.active_ws - 1)
        idle_sec = ws.app.state.config.get("idle_shutdown_seconds", 0)
        if (ws.app.state.active_ws == 0 and ws.app.state.had_ws_client
                and idle_sec > 0 and getattr(ws.app.state, "shutdown_callback", None) is not None):
            async def _idle_shutdown(target_app: FastAPI, seconds: int):
                await asyncio.sleep(seconds)
                if target_app.state.active_ws == 0:
                    log.warning("所有页面已断开超过 %s 秒，自动优雅关闭排队机", seconds)
                    cb = getattr(target_app.state, "shutdown_callback", None)
                    if cb is not None:
                        cb()
            ws.app.state.idle_shutdown_task = asyncio.create_task(
                _idle_shutdown(ws.app, idle_sec), name="idle-shutdown"
            )
        if tasks:
            with suppress(asyncio.CancelledError):
                await asyncio.gather(*tasks, return_exceptions=True)
        with suppress(RuntimeError, WebSocketDisconnect, asyncio.CancelledError):
            await ws.close()


@app.get("/admin", dependencies=[Depends(require_admin)])
async def admin_page():
    path = ROOT / "static" / "admin.html"
    if not path.is_file():
        raise HTTPException(503, "后端已就绪；请在后续步骤加入 static/admin.html")
    return FileResponse(path)


@app.get("/overlay")
async def overlay_page(request: Request):
    if token_role(request) is None:
        raise HTTPException(401, "令牌无效")
    path = ROOT / "static" / "overlay.html"
    if not path.is_file():
        raise HTTPException(503, "后端已就绪；请在后续步骤加入 static/overlay.html")
    return FileResponse(path)


@app.get("/static/common.js")
async def common_script():
    path = ROOT / "static" / "common.js"
    if not path.is_file():
        raise HTTPException(404, "尚未提供前端文件")
    return FileResponse(path, media_type="text/javascript")


@app.get("/static/vue.global.prod.js")
async def vue_script():
    path = ROOT / "static" / "vue.global.prod.js"
    if not path.is_file():
        raise HTTPException(404, "尚未提供本地 Vue 脚本")
    return FileResponse(path, media_type="text/javascript")


@app.get("/static/author-avatar.jpg")
async def author_avatar():
    path = ROOT / "static" / "author-avatar.jpg"
    if not path.is_file():
        raise HTTPException(404, "尚未提供作者头像")
    return FileResponse(path, media_type="image/jpeg")


if __name__ == "__main__":
    import uvicorn
    config = load_config()
    # 避免无配置文件时两次生成不同的临时令牌。
    app.state.bootstrap_config = config
    server = uvicorn.Server(uvicorn.Config(
        app, host=config["host"], port=int(config["port"]),
        access_log=False, proxy_headers=False, ws_max_size=4096,
        timeout_graceful_shutdown=3,
    ))
    def request_shutdown():
        server.should_exit = True
    app.state.shutdown_callback = request_shutdown
    server.run()
