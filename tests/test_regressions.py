"""金额校验及 Windows 启停脚本回归；不启动/停止真实进程，不使用直播数据库。"""

import ctypes
import json
import re
import subprocess
import sys
import time
import urllib.request
import webbrowser
from decimal import localcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from adapters.base import MAX_MILLI, yuan_to_milli
from adapters.mock import MockAdapter
from app import ActionBody, app, queue_error_handler
from queue_core import QueueCore, QueueError


@pytest.mark.parametrize("amount", [
    "1.0000000000000000000000000001",
    "8999999999999.99999999999999999",
    "0.0001", "1e-1000000", "1e1000000", "1e999999999",
    "9000000000000.001", "-0.001", "NaN", "sNaN", "Infinity", True,
])
def test_amount_rejects_precision_loss_and_overflow_as_value_error(amount):
    with pytest.raises(ValueError):
        yuan_to_milli(amount)


@pytest.mark.parametrize("precision", [6, 28])
@pytest.mark.parametrize("amount,expected", [
    ("0", 0), ("0.001", 1), ("1.2300000000000000000000000000", 1230),
    ("1.001", 1001), ("8999999999999.999", MAX_MILLI - 1),
    ("9000000000000", MAX_MILLI), ("9e12", MAX_MILLI), ("0e1000000", 0),
])
def test_amount_valid_boundaries_are_exact_independent_of_decimal_context(amount, expected, precision):
    with localcontext() as context:
        context.prec = precision
        assert yuan_to_milli(amount) == expected


@pytest_asyncio.fixture
async def payment_client(tmp_path):
    core = QueueCore(tmp_path / "regression.db", {})
    await core.open()
    # 使用现有真实路由和异常处理器，隔离全局 app 的状态和启动/关闭副作用。
    isolated_app = FastAPI()
    isolated_app.include_router(app.router)
    isolated_app.add_exception_handler(QueueError, queue_error_handler)
    isolated_app.state.config = {
        "admin_token": "regression-admin-token",
        "overlay_token": "regression-overlay-token",
    }
    isolated_app.state.core = core
    isolated_app.state.mock = MockAdapter(core.handle_event)
    await core.action(ActionBody(request_id="seed-regression-user", action="add",
                                uid="existing", amount="6").model_dump())
    try:
        transport = httpx.ASGITransport(app=isolated_app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver",
                                    headers={"Authorization": "Bearer regression-admin-token"}) as client:
            yield client, core
    finally:
        await core.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["add", "set_payment", "simulate"])
@pytest.mark.parametrize("amount", [
    "1.0000000000000000000000000001", "8999999999999.99999999999999999",
    "1e1000000", "1e999999999",
])
async def test_invalid_payment_http_returns_422_without_changing_state(payment_client, kind, amount):
    client, core = payment_client
    before = await core.snapshot()
    body = {"request_id": "invalid-payment-request", "amount": amount}
    if kind == "simulate":
        path = "/api/admin/simulate"
        body.update(kind="gift", uid="existing", nickname="Test", paid=True)
    else:
        path = "/api/admin/actions"
        body.update(action=kind, uid="new" if kind == "add" else "existing")
        if kind == "set_payment":
            body["cycle_id"] = before["main"][0]["cycle_id"]
    response = await client.post(path, json=body)
    assert response.status_code == 422, response.text
    assert isinstance(response.json()["detail"], str)
    assert await core.snapshot() == before
    # 失败请求没有写入去重记录，修正金额并复用 ID 后应能正常提交。
    body["amount"] = "7.001"
    accepted = await client.post(path, json=body)
    assert accepted.status_code == 200, accepted.text
    assert not accepted.json()["duplicate"]
    expected = 13001 if kind == "simulate" else 7001
    uid = body["uid"]
    row = next(r for r in accepted.json()["snapshot"]["main"] if r["uid"] == uid)
    assert row["raw_amount_milli"] == expected


def launcher_text(filename):
    raw = ROOT.joinpath(filename).read_bytes()
    text = raw.decode("utf-16" if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig")
    return "\n".join(text.splitlines())


def embedded_python(text):
    chunks = re.findall(r'^(?:code = )?"((?:[^"]|"")*)"(?: & vbLf & _)?$', text, re.MULTILINE)
    assert chunks, "启动器未包含可提取的 Python 代码"
    return "\n".join(chunk.replace('""', '"') for chunk in chunks)


def launcher_code(filename):
    """业务逻辑单元测试入口；VBS 转义和命令行边界另由原生 dry-run 测试覆盖。"""
    return compile(embedded_python(launcher_text(filename)), filename, "exec")


@pytest.mark.skipif(sys.platform != "win32", reason="需要 Windows 原生 VBS 解释器和命令行解析器")
@pytest.mark.parametrize("filename", ["启动憨批排队机.vbs", "停止憨批排队机.vbs"])
@pytest.mark.parametrize("with_escape_probe", [False, True])
def test_native_vbs_command_roundtrip_without_running_service(tmp_path, filename, with_escape_probe):
    import ast
    import os
    from ctypes import wintypes

    text = launcher_text(filename)
    expected = embedded_python(text)
    if with_escape_probe:
        # 在临时副本中追加单引号、反斜杠、中文和换行，验证真实的三次 Replace。
        probe = "# escape probe: C:\\主播's folder\\queue\\n\\end"
        marker = 'code = Replace(code, "\\", "\\\\")'
        assert text.count(marker) == 1
        text = text.replace(marker, 'code = code & vbLf & "' + probe + '"\n' + marker)
        expected += "\n" + probe

    # 保留原生 VBS 拼接、Replace 和 cmd 构造；仅拦截最后的进程启动。
    # 不执行生成的 Python，不访问网络、数据库，也不调用启动/停止进程逻辑。
    run = "sh.Run cmd, 0, False"
    assert text.count(run) == 1
    text = text.replace(run, '\n'.join([
        'Set auditOutput = fso.CreateTextFile(WScript.Arguments(0), True, True)',
        'auditOutput.Write cmd',
        'auditOutput.Close',
    ]))
    workdir = tmp_path / "主播's test folder"
    workdir.mkdir()
    script, output = workdir / filename, workdir / "generated-command.txt"
    script.write_text(text, encoding="utf-16")
    cscript = Path(os.environ["SystemRoot"]) / "System32" / "cscript.exe"
    result = subprocess.run([str(cscript), "//nologo", str(script), str(output)],
                            capture_output=True, timeout=10, creationflags=0x08000000)
    assert result.returncode == 0, repr(result.stdout + result.stderr)
    command = output.read_text(encoding="utf-16")

    # 让 Windows 自己解析含空格路径和外层双引号，不使用 POSIX shlex 假装验证。
    shell = ctypes.WinDLL("shell32", use_last_error=True)
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    shell.CommandLineToArgvW.argtypes = [wintypes.LPCWSTR, ctypes.POINTER(ctypes.c_int)]
    shell.CommandLineToArgvW.restype = ctypes.POINTER(wintypes.LPWSTR)
    kernel.LocalFree.argtypes = [ctypes.c_void_p]
    kernel.LocalFree.restype = ctypes.c_void_p
    count = ctypes.c_int()
    arguments = shell.CommandLineToArgvW(command, ctypes.byref(count))
    assert arguments, ctypes.get_last_error()
    try:
        argv = [arguments[index] for index in range(count.value)]
    finally:
        kernel.LocalFree(arguments)
    assert len(argv) == 3 and argv[1] == "-c", argv
    wrapper = ast.parse(argv[2])
    assert len(wrapper.body) == 1 and isinstance(wrapper.body[0], ast.Expr)
    call = wrapper.body[0].value
    assert isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
    assert call.func.id == "exec" and len(call.args) == 1 and not call.keywords
    decoded = ast.literal_eval(call.args[0])
    assert decoded == expected
    compile(decoded, filename, "exec")


@pytest.fixture
def launcher_env(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    default = {"host": "127.0.0.1", "port": 8000, "admin_token": "default-admin-token"}
    custom = {"host": "127.0.0.1", "port": 9123, "admin_token": "custom-admin-token"}
    (tmp_path / "config.json").write_text(json.dumps(default), encoding="utf-8")
    config = tmp_path / "custom config.json"
    config.write_text(json.dumps(custom), encoding="utf-8-sig")
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(config))
    network = Mock(side_effect=AssertionError("禁止真实网络访问"))
    processes = Mock(side_effect=AssertionError("禁止真实进程操作"))
    spawn = Mock(side_effect=AssertionError("禁止启动真实进程"))
    browser = Mock()
    messagebox = Mock()
    proxy_handlers = []

    def fake_build_opener(*handlers):
        proxy_handlers.extend(handlers)
        return SimpleNamespace(open=network)

    monkeypatch.setattr(urllib.request, "urlopen",
                        Mock(side_effect=AssertionError("应通过绕过代理的 opener 发起本机请求")))
    monkeypatch.setattr(urllib.request, "build_opener", fake_build_opener)
    monkeypatch.setattr(subprocess, "run", processes)
    monkeypatch.setattr(subprocess, "Popen", spawn)
    monkeypatch.setattr(webbrowser, "open", browser)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    # 同样支持在非 Windows 上跑测试，绝不弹出真实消息框。
    monkeypatch.setattr(ctypes, "windll", SimpleNamespace(user32=SimpleNamespace(MessageBoxW=messagebox)),
                        raising=False)
    return SimpleNamespace(root=tmp_path, config=config, custom=custom, default=default,
                           network=network, processes=processes, spawn=spawn,
                           browser=browser, messagebox=messagebox, proxy_handlers=proxy_handlers)


def _ok_health():
    return SimpleNamespace(status=200, read=lambda: b'{"status":"ok","service":"live-queue"}')


@pytest.mark.parametrize("config_mode", ["absolute", "relative", "default"])
def test_start_launcher_opens_existing_service_using_selected_config(launcher_env, monkeypatch, config_mode):
    env = launcher_env
    if config_mode == "default":
        monkeypatch.delenv("LIVE_QUEUE_CONFIG")
    elif config_mode == "relative":
        monkeypatch.setenv("LIVE_QUEUE_CONFIG", env.config.name)
    config = env.default if config_mode == "default" else env.custom
    env.network.side_effect = None
    env.network.return_value = _ok_health()
    # 模拟未找到 Edge/Chrome 时回退到默认浏览器
    monkeypatch.setattr("os.path.isfile", lambda _: False)
    monkeypatch.setattr("shutil.which", lambda _: None)
    with pytest.raises(SystemExit) as stopped:
        exec(launcher_code("启动憨批排队机.vbs"), {})
    assert stopped.value.code == 0
    assert env.network.call_args.args[0] == f"http://127.0.0.1:{config['port']}/health"
    env.browser.assert_called_once()
    parsed = urlsplit(env.browser.call_args.args[0])
    assert parsed.port == config["port"] and parsed.path == "/admin"
    assert parse_qs(parsed.query) == {"token": [config["admin_token"]]}
    env.spawn.assert_not_called()
    env.processes.assert_not_called()


def test_start_launcher_prefers_standalone_app_window_when_edge_or_chrome_found(launcher_env, monkeypatch):
    env = launcher_env
    env.network.side_effect = None
    env.network.return_value = _ok_health()
    env.spawn.side_effect = None
    monkeypatch.setattr("os.path.isfile", lambda p: str(p).lower().endswith("msedge.exe"))
    with pytest.raises(SystemExit) as stopped:
        exec(launcher_code("启动憨批排队机.vbs"), {})
    assert stopped.value.code == 0
    env.browser.assert_not_called()
    env.spawn.assert_called_once()
    args = env.spawn.call_args.args[0]
    assert args[0].lower().endswith("msedge.exe")
    assert args[1].startswith(f"--app=http://127.0.0.1:{env.custom['port']}/admin?")
    assert "token=" + env.custom["admin_token"] in args[1]
    assert "--window-size=1320,860" in args


@pytest.mark.parametrize("config_mode", ["absolute", "relative", "default"])
def test_stop_launcher_gracefully_stops_selected_service(launcher_env, monkeypatch, config_mode):
    env = launcher_env
    if config_mode == "default":
        monkeypatch.delenv("LIVE_QUEUE_CONFIG")
    elif config_mode == "relative":
        monkeypatch.setenv("LIVE_QUEUE_CONFIG", env.config.name)
    config = env.default if config_mode == "default" else env.custom
    calls = []

    def respond(request, **kwargs):
        calls.append(request)
        if len(calls) == 3:
            raise OSError("模拟服务已关闭")
        return _ok_health()

    env.network.side_effect = respond
    exec(launcher_code("停止憨批排队机.vbs"), {})
    base = f"http://127.0.0.1:{config['port']}"
    assert calls[0] == calls[2] == base + "/health"
    assert calls[1].full_url == base + "/api/admin/shutdown"
    assert calls[1].get_method() == "POST"
    assert calls[1].get_header("Authorization") == "Bearer " + config["admin_token"]
    env.processes.assert_not_called()
    env.spawn.assert_not_called()


@pytest.mark.parametrize("command_line", [
    'python.exe "F:/unrelated-project/app.py"',
    'python.exe app.py',
    '',
])
def test_stop_launcher_does_not_kill_reused_unrelated_pid(launcher_env, command_line):
    env = launcher_env
    pid_file = env.root / "live-queue.pid"
    pid_file.write_text("12345", encoding="utf-8")
    env.network.side_effect = OSError("模拟服务不在线")
    env.processes.side_effect = None
    env.processes.return_value = SimpleNamespace(stdout=command_line, returncode=0)
    exec(launcher_code("停止憨批排队机.vbs"), {})
    assert pid_file.read_text(encoding="utf-8") == "12345"
    assert [call.args[0][0] for call in env.processes.call_args_list] == ["powershell", "wmic"]


@pytest.mark.parametrize("via_wmic", [False, True])
def test_stop_launcher_recognizes_full_project_path_in_fallback(launcher_env, via_wmic):
    env = launcher_env
    pid_file = env.root / "live-queue.pid"
    pid_file.write_text("12345", encoding="utf-8")
    env.network.side_effect = OSError("模拟优雅关闭不可用")
    target = str((env.root / "app.py").resolve()).upper().replace("\\", "/")

    def process(args, **kwargs):
        if args[0] == "taskkill":
            assert args == ["taskkill", "/PID", "12345", "/T", "/F"]
            return SimpleNamespace(returncode=0)
        output = '' if args[0] == 'powershell' and via_wmic else f'pythonw.exe "{target}"'
        return SimpleNamespace(stdout=output, returncode=0)

    env.processes.side_effect = process
    exec(launcher_code("停止憨批排队机.vbs"), {})
    assert not pid_file.exists()
    expected = ["powershell", "wmic", "taskkill"] if via_wmic else ["powershell", "taskkill"]
    assert [call.args[0][0] for call in env.processes.call_args_list] == expected


def test_stop_launcher_gracefully_stops_with_temp_token_from_log(launcher_env, monkeypatch):
    env = launcher_env
    monkeypatch.delenv("LIVE_QUEUE_CONFIG")
    (env.root / "config.json").unlink()
    (env.root / "live-queue.log").write_text(
        "管理入口：http://127.0.0.1:8000/admin?token=old-temp-token-123456\n"
        "管理入口：http://127.0.0.1:8000/admin?token=latest-temp-token-999999\n",
        encoding="utf-8",
    )
    calls = []

    def respond(request, **kwargs):
        calls.append(request)
        if len(calls) == 3:
            raise OSError("模拟服务已关闭")
        return _ok_health()

    env.network.side_effect = respond
    exec(launcher_code("停止憨批排队机.vbs"), {})
    assert calls[0] == calls[2] == "http://127.0.0.1:8000/health"
    assert calls[1].full_url == "http://127.0.0.1:8000/api/admin/shutdown"
    assert calls[1].get_method() == "POST"
    assert calls[1].get_header("Authorization") == "Bearer latest-temp-token-999999"
    env.processes.assert_not_called()
    assert any(isinstance(h, urllib.request.ProxyHandler) and h.proxies == {}
               for h in env.proxy_handlers)


@pytest.mark.parametrize("filename", ["启动憨批排队机.vbs", "停止憨批排队机.vbs"])
def test_launchers_bypass_system_proxy(launcher_env, filename):
    env = launcher_env
    env.network.side_effect = None
    env.network.return_value = _ok_health()
    if filename == "启动憨批排队机.vbs":
        with pytest.raises(SystemExit):
            exec(launcher_code(filename), {})
    else:
        calls = []
        def respond(request, **kwargs):
            calls.append(request)
            if len(calls) == 3:
                raise OSError("模拟关闭")
            return _ok_health()
        env.network.side_effect = respond
        exec(launcher_code(filename), {})
    assert any(isinstance(h, urllib.request.ProxyHandler) and h.proxies == {}
               for h in env.proxy_handlers)


def test_start_launcher_failure_hints_missing_runtime_or_venv(launcher_env):
    env = launcher_env
    env.network.side_effect = OSError("not running")
    env.spawn.side_effect = None
    env.spawn.return_value = SimpleNamespace(pid=4321, poll=lambda: 1)

    exec(launcher_code("启动憨批排队机.vbs"), {})
    msg_no_env = env.messagebox.call_args.args[1]
    assert "live-queue.log" in msg_no_env and "Source code" in msg_no_env and "-win64.zip" in msg_no_env

    runtime_pyw = env.root / "runtime" / "pythonw.exe"
    runtime_pyw.parent.mkdir(parents=True, exist_ok=True)
    runtime_pyw.write_bytes(b"")
    env.messagebox.reset_mock()
    exec(launcher_code("启动憨批排队机.vbs"), {})
    msg_with_env = env.messagebox.call_args.args[1]
    assert msg_with_env == "排队机启动失败，请查看 live-queue.log"


@pytest.mark.asyncio
async def test_tick_strictly_monotonic_prevents_same_ms_cas_miss(tmp_path, monkeypatch):
    monkeypatch.setattr(time, "time_ns", lambda: 1_700_000_000_000_000_000)
    core = QueueCore(tmp_path / "cas_tick.db", {"min_gift_price": 5})
    await core.open()
    try:
        from adapters.base import Event
        await core.handle_event(Event(
            source="mock", event_id="ev1", kind="gift", uid="u1", nickname="n1",
            paid=True, amount_milli=5000,
        ))
        first = (await core.snapshot())["main"][0]
        await core.handle_event(Event(
            source="mock", event_id="ev2", kind="gift", uid="u1", nickname="n1",
            paid=True, amount_milli=10000,
        ))
        second = (await core.snapshot())["main"][0]
        assert second["updated_at"] > first["updated_at"]
        with pytest.raises(QueueError) as exc_info:
            await core.action(ActionBody(
                request_id="stale-same-ms-cas", action="set_payment",
                uid="u1", cycle_id=first["cycle_id"], amount="5",
                expected_updated_at=first["updated_at"],
            ).model_dump())
        assert exc_info.value.status == 409
    finally:
        await core.close()


@pytest.mark.skipif(sys.platform != "win32", reason="需要 Windows 原生 cscript.exe 验证 VBS 预检")
def test_vbs_preflight_blocks_missing_deps_and_allows_portable_runtime(tmp_path):
    import os

    src_vbs = ROOT / "启动憨批排队机.vbs"
    cscript = Path(os.environ["SystemRoot"]) / "System32" / "cscript.exe"
    clean_env = {"SystemRoot": os.environ["SystemRoot"], "PATH": str(cscript.parent)}

    # 1. 源码目录且既无 runtime/ 也无 .venv/，系统 PATH 无可用 Python 依赖 -> VBS 必须阻止启动并给出白话指引
    src_dir = tmp_path / "src_only"
    src_dir.mkdir()
    (src_dir / "app.py").write_text("", encoding="utf-8")
    (src_dir / "启动憨批排队机.vbs").write_bytes(src_vbs.read_bytes())
    res_fail = subprocess.run(
        [str(cscript), "//nologo", str(src_dir / "启动憨批排队机.vbs"), "--preflight"],
        cwd=str(src_dir), env=clean_env, capture_output=True, timeout=10,
        creationflags=0x08000000,
    )
    out = res_fail.stdout.decode("gbk", errors="replace") + res_fail.stderr.decode("gbk", errors="replace")
    assert res_fail.returncode == 1
    assert "hanpi-live-queue-v*-win64.zip" in out and "requirements.txt" in out

    # 2. 存在 runtime\pythonw.exe（便携版特征） -> 预检直接放行，无需依赖系统 PATH
    portable_dir = tmp_path / "portable"
    (portable_dir / "runtime").mkdir(parents=True)
    (portable_dir / "runtime" / "pythonw.exe").write_bytes(b"")
    (portable_dir / "启动憨批排队机.vbs").write_bytes(src_vbs.read_bytes())
    res_ok = subprocess.run(
        [str(cscript), "//nologo", str(portable_dir / "启动憨批排队机.vbs"), "--preflight"],
        cwd=str(portable_dir), env=clean_env, capture_output=True, timeout=10,
        creationflags=0x08000000,
    )
    assert res_ok.returncode == 0

    # 3. 命中 WindowsApps 微软商店空壳 pythonw.exe 时直接拦截（不得触发 sh.Run 阻塞或拉起商店），且包含 brotli 探测
    assert "import fastapi,uvicorn,httpx,websockets,segno,brotli" in launcher_text("启动憨批排队机.vbs")
    store_dir = tmp_path / "WindowsApps"
    store_dir.mkdir()
    (store_dir / "pythonw.exe").write_bytes(b"")
    store_env = {"SystemRoot": os.environ["SystemRoot"], "PATH": f"{store_dir};{cscript.parent}"}
    res_store = subprocess.run(
        [str(cscript), "//nologo", str(src_dir / "启动憨批排队机.vbs"), "--preflight"],
        cwd=str(src_dir), env=store_env, capture_output=True, timeout=10,
        creationflags=0x08000000,
    )
    out_store = res_store.stdout.decode("gbk", errors="replace") + res_store.stderr.decode("gbk", errors="replace")
    assert res_store.returncode == 1 and "hanpi-live-queue-v*-win64.zip" in out_store


@pytest.mark.skipif(sys.platform != "win32", reason="需要 Windows 原生 cscript.exe 验证 0 参数双击启动路径")
def test_vbs_zero_args_runs_without_subscript_out_of_range(tmp_path):
    import ast
    import os

    text = launcher_text("启动憨批排队机.vbs")
    run_line = "sh.Run cmd, 0, False"
    assert text.count(run_line) == 1
    captured_vbs = text.replace(run_line, '\n'.join([
        'Set outFile = fso.CreateTextFile(dir & "\\captured-cmd.txt", True, True)',
        'outFile.Write cmd',
        'outFile.Close',
    ]))
    workdir = tmp_path / "zero_arg_dir"
    (workdir / "runtime").mkdir(parents=True)
    (workdir / "runtime" / "pythonw.exe").write_bytes(b"")
    vbs_path = workdir / "启动憨批排队机.vbs"
    vbs_path.write_bytes(captured_vbs.encode("utf-16"))

    cscript = Path(os.environ["SystemRoot"]) / "System32" / "cscript.exe"
    res = subprocess.run(
        [str(cscript), "//nologo", str(vbs_path)],
        cwd=str(workdir),
        env={"SystemRoot": os.environ["SystemRoot"], "PATH": str(cscript.parent)},
        capture_output=True,
        timeout=10,
        creationflags=0x08000000,
    )
    assert res.returncode == 0, res.stdout.decode("gbk", errors="replace") + res.stderr.decode("gbk", errors="replace")
    cmd = (workdir / "captured-cmd.txt").read_text(encoding="utf-16")
    assert "exec(" in cmd
    ast.parse(cmd.split(" -c ", 1)[1].strip('"'))
