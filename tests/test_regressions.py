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
            body["expected_updated_at"] = before["main"][0]["updated_at"]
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


def test_dockerignore_keeps_dockerfile_copy_inputs():
    from fnmatch import fnmatch

    rules = [
        line.strip()
        for line in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]

    def is_ignored(rel_path: str) -> bool:
        ignored = False
        parts = rel_path.split("/")
        for rule in rules:
            neg = rule.startswith("!")
            pat = rule[1:] if neg else rule
            clean = pat.rstrip("/")
            matched = (
                fnmatch(rel_path, clean)
                or any(fnmatch(seg, clean) for seg in parts)
                or rel_path.startswith(clean + "/")
            )
            if matched:
                ignored = not neg
        return ignored

    for required in (
        "requirements.txt",
        "app.py",
        "queue_core.py",
        "schema.sql",
        "update_checker.py",
        "version.py",
        "adapters/base.py",
        "static/admin.html",
    ):
        assert (ROOT / required).is_file()
        assert not is_ignored(required), f".dockerignore unexpectedly excludes {required}"


@pytest.mark.asyncio
async def test_migrate_whitespace_uids_preserves_gift_priority_hit_and_pending(tmp_path):
    import sqlite3

    db_path = tmp_path / "ws_migrate.db"
    c = QueueCore(db_path, {"min_gift_price": 50})
    await c.open()
    await c.close()

    # 先测试 accepting=0 时 pending_payments 重插保留 gift_priority_hit
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE app_state SET accepting=0 WHERE id=1")
    # 1) 仅靠指定礼物命中（金额 1 元 < 门槛 50 元）的空白 UID 礼物缓冲
    conn.execute(
        """INSERT INTO pending_payments
           (uid, nickname, raw_amount_milli, captain_pending, guard_level_pending,
            gift_priority_hit, note_pending, first_event_at, updated_at)
           VALUES (' 1001 ', '小白1', 1000, 0, 0, 1, '', 100, 100)"""
    )
    # 2) 同 UID 队列行 + 待合并的空白 UID 队列行 + 同 clean UID 的缓冲均含 gift_priority_hit
    conn.execute(
        """INSERT INTO queue_entries
           (uid, nickname, note, tier, guard_level, raw_amount_milli, gift_priority_hit,
            location, enqueued_at, updated_at)
           VALUES (' 2002', '小白2', '', 'free', 0, 1000, 0, 'main', 100, 100)"""
    )
    conn.execute(
        """INSERT INTO pending_payments
           (uid, nickname, raw_amount_milli, captain_pending, guard_level_pending,
            gift_priority_hit, note_pending, first_event_at, updated_at)
           VALUES ('2002', '小白2', 1000, 0, 0, 1, '', 110, 110)"""
    )
    conn.commit()
    conn.close()

    migrated = QueueCore(db_path, {"min_gift_price": 50})
    await migrated.open()
    try:
        async with migrated._lock:
            p = migrated.db.execute("SELECT * FROM pending_payments WHERE uid='1001'").fetchone()
            assert p is not None and p["gift_priority_hit"] == 1
            q = migrated.db.execute("SELECT * FROM queue_entries WHERE uid='2002'").fetchone()
            assert q is not None and q["gift_priority_hit"] == 1 and q["tier"] == "gift"
            assert q["raw_amount_milli"] == 2000
    finally:
        await migrated.close()

    # 3) P1 升级阻断回归：queue_entries UID 已规范化、但同 UID 的 pending_payments 带空白且命中礼物插队，v1.1.3 开启接收启动不得撞 UNIQUE
    db_clean_entry = tmp_path / "ws_clean_entry_dirty_pending.db"
    c2 = QueueCore(db_clean_entry, {"min_gift_price": 50})
    await c2.open()
    await c2.close()
    conn2 = sqlite3.connect(db_clean_entry)
    conn2.execute(
        """INSERT INTO queue_entries
           (uid, nickname, note, tier, guard_level, raw_amount_milli, gift_priority_hit,
            location, enqueued_at, updated_at)
           VALUES ('3003', '干净队列行', '', 'free', 0, 0, 0, 'main', 100, 100)"""
    )
    conn2.execute(
        """INSERT INTO pending_payments
           (uid, nickname, raw_amount_milli, captain_pending, guard_level_pending,
            gift_priority_hit, note_pending, first_event_at, updated_at)
           VALUES (' 3003 ', '空白缓冲行', 2000, 0, 0, 1, '备注', 110, 110)"""
    )
    conn2.commit()
    conn2.close()

    migrated2 = QueueCore(db_clean_entry, {"min_gift_price": 50})
    await migrated2.open()
    try:
        async with migrated2._lock:
            assert migrated2.db.execute("SELECT * FROM pending_payments WHERE uid='3003'").fetchone() is None
            q3 = migrated2.db.execute("SELECT * FROM queue_entries WHERE uid='3003'").fetchone()
            assert q3 is not None and q3["gift_priority_hit"] == 1 and q3["tier"] == "gift"
            assert q3["raw_amount_milli"] == 2000
    finally:
        await migrated2.close()


@pytest.mark.asyncio
async def test_rules_min_gift_price_validation_zero_guard_and_pending_drain(tmp_path):
    from adapters.base import Event

    c = QueueCore(tmp_path / "rules_drain.db", {"min_gift_price": 10})
    await c.open()
    try:
        # 门槛不能改为 0 或负数
        with pytest.raises(QueueError) as err0:
            await c.action(ActionBody(
                request_id="zero-thresh", action="rules", min_gift_price="0"
            ).model_dump())
        assert err0.value.status == 422

        # 0 元付费礼物在任何规则下也不应按金额触发插队或压倒舰长排序
        assert not c._is_amount_priority_hit({"gift_priority_enabled": 1, "gift_amount_enabled": 1, "min_gift_price_milli": 0}, 0)
        key_free_zero = c._sort_key(
            {"id": 1, "restore_seq": None, "manual_top_seq": None, "tier": "free",
             "gift_priority_hit": 0, "guard_level": 0, "raw_amount_milli": 0, "enqueued_at": 10},
            state={"guard_priority_enabled": 1, "gift_priority_enabled": 1, "priority_order": "gift_first",
                   "gift_amount_enabled": 1, "min_gift_price_milli": 0},
        )
        key_cap = c._sort_key(
            {"id": 2, "restore_seq": None, "manual_top_seq": None, "tier": "captain",
             "gift_priority_hit": 0, "guard_level": 3, "raw_amount_milli": 0, "enqueued_at": 20},
            state={"guard_priority_enabled": 1, "gift_priority_enabled": 1, "priority_order": "gift_first",
                   "gift_amount_enabled": 1, "min_gift_price_milli": 0},
        )
        assert key_cap < key_free_zero

        # 未达旧门槛(10元)的 3 元礼物进入 pending_payments
        await c.handle_event(Event(
            source="mock", event_id="ev-low", kind="gift", uid="u_low", nickname="小礼物",
            paid=True, amount_milli=3000,
        ))
        snap_before = await c.snapshot()
        assert snap_before["main"] == []

        # 下调门槛到 2 元后，accepting=True 时应立即排空并入队
        await c.action(ActionBody(
            request_id="lower-thresh", action="rules", min_gift_price="2"
        ).model_dump())
        snap_after = await c.snapshot()
        assert [e["uid"] for e in snap_after["main"]] == ["u_low"]
        assert snap_after["main"][0]["tier"] == "gift"

        # 撤销应同时回滚队列与门槛
        await c.action(ActionBody(request_id="undo-thresh", action="undo").model_dump())
        snap_undo = await c.snapshot()
        assert snap_undo["main"] == []
        assert snap_undo["rules"]["min_gift_price"] == "10"
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_legacy_zero_min_gift_price_normalized_on_open(tmp_path):
    import sqlite3

    db_path = tmp_path / "legacy_zero_thresh.db"
    c = QueueCore(db_path, {"min_gift_price": 8})
    await c.open()
    await c.close()

    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE app_state SET min_gift_price_milli=0 WHERE id=1")
    conn.commit()
    conn.close()

    c2 = QueueCore(db_path, {"min_gift_price": 8})
    await c2.open()
    try:
        assert (await c2.snapshot())["rules"]["min_gift_price"] == "8"
    finally:
        await c2.close()


@pytest.mark.asyncio
async def test_http_set_payment_requires_expected_updated_at(payment_client):
    client, core = payment_client
    before = await core.snapshot()
    resp = await client.post("/api/admin/actions", json={
        "request_id": "missing-cas",
        "action": "set_payment",
        "uid": "existing",
        "cycle_id": before["main"][0]["cycle_id"],
        "amount": "12",
    })
    assert resp.status_code == 422
    assert "expected_updated_at" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_save_setup_failure_preserves_config_qr_session_and_adapter(tmp_path, monkeypatch):
    cfg_path = tmp_path / "setup_fail.json"
    cfg_path.write_text(json.dumps({
        "host": "127.0.0.1",
        "port": 8000,
        "adapter": "mock",
        "database_path": str(tmp_path / "setup_fail.db"),
        "admin_token": "setup-admin-tok-1234",
        "overlay_token": "setup-overlay-tok-1234",
    }), encoding="utf-8")
    monkeypatch.setenv("LIVE_QUEUE_CONFIG", str(cfg_path))
    monkeypatch.setenv("LIVE_QUEUE_DISABLE_UPDATE_CHECK", "1")
    from app import load_config

    saved_bootstrap = getattr(app.state, "bootstrap_config", None)
    app.state.bootstrap_config = load_config()
    try:
        async with app.router.lifespan_context(app):
            app.state.qr_sessions["qr-retry-1"] = {
                "qrcode_key": "qk",
                "created_at": time.monotonic(),
                "status": "confirmed",
                "sessdata": "qr-sess",
                "buvid3": "qr-b3",
                "uid": 999,
            }

            # 先插入兼容旧模式的数字 UID 队列/缓冲/撤销记录：若 _persist_config 失败，数据必须零损失
            from adapters.base import Event
            await app.state.core.handle_event(Event(
                source="mock", event_id="ev-keep-1", kind="danmaku", uid="12345", nickname="旧观众",
                text="排队 测试",
            ))
            assert len((await app.state.core.snapshot())["main"]) == 1

            import app as app_mod
            orig_persist = app_mod._persist_config

            def fail_persist(_cfg):
                raise OSError("disk full")

            monkeypatch.setattr(app_mod, "_persist_config", fail_persist)
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://testserver",
                headers={"Authorization": "Bearer setup-admin-tok-1234"},
            ) as client:
                r1 = await client.post("/api/admin/setup", json={
                    "adapter": "bilibili_web",
                    "room_id": "101",
                    "qr_id": "qr-retry-1",
                    "clear_legacy_uids": True,
                })
                assert r1.status_code == 500
                # 配置、qr_id、原适配器及队列行必须全部原样保留
                assert len((await app.state.core.snapshot())["main"]) == 1
                assert app.state.config["adapter"] == "mock"
                assert json.loads(cfg_path.read_text(encoding="utf-8"))["adapter"] == "mock"
                assert "qr-retry-1" in app.state.qr_sessions

                # 2) 若配置持久化成功但 set_adapter_status 在清理前失败，数据、配置和 qr_id 也必须全部保留
                monkeypatch.setattr(app_mod, "_persist_config", orig_persist)
                orig_status = app.state.core.set_adapter_status

                async def boom_status(_status):
                    raise RuntimeError("injected status error")

                monkeypatch.setattr(app.state.core, "set_adapter_status", boom_status)
                r2 = await client.post("/api/admin/setup", json={
                    "adapter": "bilibili_web",
                    "room_id": "101",
                    "qr_id": "qr-retry-1",
                    "clear_legacy_uids": True,
                })
                assert r2.status_code == 500
                assert len((await app.state.core.snapshot())["main"]) == 1
                assert app.state.config["adapter"] == "mock"
                assert json.loads(cfg_path.read_text(encoding="utf-8"))["adapter"] == "mock"
                assert "qr-retry-1" in app.state.qr_sessions

                # 3) 若清理 UID 本身失败，事务回滚且配置、qr_id 和原适配器全部恢复
                monkeypatch.setattr(app.state.core, "set_adapter_status", orig_status)

                async def boom_clear(_adapter):
                    raise RuntimeError("injected db error")

                monkeypatch.setattr(app.state.core, "clear_mismatched_adapter_uids", boom_clear)
                r3 = await client.post("/api/admin/setup", json={
                    "adapter": "bilibili_web",
                    "room_id": "101",
                    "qr_id": "qr-retry-1",
                    "clear_legacy_uids": True,
                })
                assert r3.status_code == 500

            assert len((await app.state.core.snapshot())["main"]) == 1
            assert app.state.config["adapter"] == "mock"
            assert json.loads(cfg_path.read_text(encoding="utf-8"))["adapter"] == "mock"
            assert "qr-retry-1" in app.state.qr_sessions
            assert app.state.adapter_task is not None and not app.state.adapter_task.done()

            # 4) 若等待旧任务退出期间 / 持久化线程执行期间 / 清理期间请求被取消（CancelledError），均须中断且完整回滚
            import asyncio
            import threading

            # 4a) 等待 old_task 退出时被取消：外层 CancelledError 不得被吞掉
            monkeypatch.setattr(app.state.core, "set_adapter_status", orig_status)
            clear_called = False

            async def track_clear(_adapter):
                nonlocal clear_called
                clear_called = True
                return 0

            monkeypatch.setattr(app.state.core, "clear_mismatched_adapter_uids", track_clear)
            old_running = app.state.adapter_task
            if old_running is not None:
                old_running.cancel()
                try:
                    await old_running
                except BaseException:
                    pass

            slow_stop_entered = asyncio.Event()
            slow_stop_release = asyncio.Event()

            async def stubborn_old_adapter():
                try:
                    await asyncio.Event().wait()
                finally:
                    slow_stop_entered.set()
                    await slow_stop_release.wait()

            app.state.adapter_task = asyncio.create_task(stubborn_old_adapter())
            setup_task_a = asyncio.create_task(app_mod.save_setup(
                app_mod.SetupBody(
                    adapter="bilibili_web", room_id="101", qr_id="qr-retry-1", clear_legacy_uids=True
                ),
                SimpleNamespace(app=app),
            ))
            await slow_stop_entered.wait()
            setup_task_a.cancel()
            with pytest.raises(asyncio.CancelledError):
                await setup_task_a
            slow_stop_release.set()
            assert not clear_called
            assert app.state.config["adapter"] == "mock"
            assert json.loads(cfg_path.read_text(encoding="utf-8"))["adapter"] == "mock"
            assert "qr-retry-1" in app.state.qr_sessions
            assert app.state.adapter_task is not None and not app.state.adapter_task.done()

            # 4b) _persist_config 线程仍在执行时请求被取消：回滚必须等待写线程结束再恢复，不被后落盘的新配置覆写
            persist_entered = threading.Event()
            persist_release = threading.Event()

            def slow_persist(cfg):
                persist_entered.set()
                persist_release.wait(timeout=2.0)
                orig_persist(cfg)

            monkeypatch.setattr(app_mod, "_persist_config", slow_persist)
            setup_task_b = asyncio.create_task(app_mod.save_setup(
                app_mod.SetupBody(
                    adapter="bilibili_web", room_id="101", qr_id="qr-retry-1", clear_legacy_uids=True
                ),
                SimpleNamespace(app=app),
            ))
            while not persist_entered.is_set():
                await asyncio.sleep(0.01)
            setup_task_b.cancel()
            # 稍后放行后台写线程，模拟线程晚于 CancelledError 触发结束的场景
            loop = asyncio.get_running_loop()
            loop.call_later(0.05, persist_release.set)
            with pytest.raises(asyncio.CancelledError):
                await setup_task_b
            assert app.state.config["adapter"] == "mock"
            assert json.loads(cfg_path.read_text(encoding="utf-8"))["adapter"] == "mock"
            assert "qr-retry-1" in app.state.qr_sessions
            assert app.state.adapter_task is not None and not app.state.adapter_task.done()

            # 4c) clear_mismatched_adapter_uids 期间被取消
            monkeypatch.setattr(app_mod, "_persist_config", orig_persist)

            async def cancel_mid_clear(_adapter):
                raise asyncio.CancelledError

            monkeypatch.setattr(app.state.core, "clear_mismatched_adapter_uids", cancel_mid_clear)
            with pytest.raises(asyncio.CancelledError):
                await app_mod.save_setup(
                    app_mod.SetupBody(
                        adapter="bilibili_web", room_id="101", qr_id="qr-retry-1", clear_legacy_uids=True
                    ),
                    SimpleNamespace(app=app),
                )
            assert app.state.config["adapter"] == "mock"
            assert json.loads(cfg_path.read_text(encoding="utf-8"))["adapter"] == "mock"
            assert "qr-retry-1" in app.state.qr_sessions
            assert app.state.adapter_task is not None and not app.state.adapter_task.done()

            # 5) 若全部生效后刷新 UID 统计失败，接口仍应返回 200（不再误报 500）
            async def ok_clear(_adapter):
                return 0

            async def boom_counts():
                raise RuntimeError("transient count fail")

            monkeypatch.setattr(app.state.core, "clear_mismatched_adapter_uids", ok_clear)
            monkeypatch.setattr(app.state.core, "adapter_uid_counts", boom_counts)
            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://testserver",
                headers={"Authorization": "Bearer setup-admin-tok-1234"},
            ) as client:
                r4 = await client.post("/api/admin/setup", json={
                    "adapter": "bilibili_web",
                    "room_id": "101",
                    "qr_id": "qr-retry-1",
                })
                assert r4.status_code == 200
                assert "qr-retry-1" not in app.state.qr_sessions
    finally:
        app.state.bootstrap_config = saved_bootstrap


def test_stop_launcher_headless_error_avoids_messagebox_and_skips_windowsapps(launcher_env, monkeypatch):
    env = launcher_env
    monkeypatch.setenv("LIVE_QUEUE_HEADLESS", "1")
    env.config.write_text("{bad-json", encoding="utf-8")
    with pytest.raises(SystemExit) as stopped:
        exec(launcher_code("停止憨批排队机.vbs"), {})
    assert stopped.value.code == 1
    env.messagebox.assert_not_called()
    assert "config.json 格式错误" in (env.root / "live-queue.log").read_text(encoding="utf-8")


@pytest.mark.skipif(sys.platform != "win32", reason="需要 Windows 原生 cscript.exe 验证 WindowsApps 路径段规则")
def test_vbs_windowsapps_segment_matching_allows_custom_folder_and_skips_store_stub(tmp_path):
    import os

    cscript = Path(os.environ["SystemRoot"]) / "System32" / "cscript.exe"
    src_vbs = ROOT / "启动憨批排队机.vbs"
    store_dir = tmp_path / "WindowsApps"
    store_dir.mkdir()
    (store_dir / "pythonw.exe").write_bytes(b"")

    safe_dir = tmp_path / "my-windowsapps-backup"
    safe_dir.mkdir()
    # 使用真实 python.exe 复制伪装名仅验证 ResolvePythonwPath 放行自定义目录段、同时跳过 \WindowsApps\ 空壳
    fake_safe_pyw = safe_dir / "pythonw.exe"
    fake_safe_pyw.write_bytes(b"")
    src_dir = tmp_path / "app_dir"
    src_dir.mkdir()
    captured_probe_vbs = launcher_text("启动憨批排队机.vbs").replace(
        'CanRunSourceDeps = False\nEnd Function',
        'CanRunSourceDeps = False\n  WScript.StdErr.WriteLine "RESOLVED=" & resolvedPyw\nEnd Function',
    )
    (src_dir / "启动憨批排队机.vbs").write_bytes(captured_probe_vbs.encode("utf-16"))
    res_safe = subprocess.run(
        [str(cscript), "//nologo", str(src_dir / "启动憨批排队机.vbs"), "--preflight"],
        cwd=str(src_dir),
        env={"SystemRoot": os.environ["SystemRoot"], "PATH": f"{store_dir};{safe_dir};{cscript.parent}"},
        capture_output=True, timeout=10, creationflags=0x08000000,
    )
    err_txt = res_safe.stderr.decode("gbk", errors="replace")
    assert res_safe.returncode == 1
    assert f"RESOLVED={fake_safe_pyw}" in err_txt

    # 验证停止脚本无依赖隔离环境下 headless 返回 1 并输出明确提示
    stop_dir = tmp_path / "stop_no_env"
    stop_dir.mkdir()
    (stop_dir / "停止憨批排队机.vbs").write_bytes((ROOT / "停止憨批排队机.vbs").read_bytes())
    res_stop = subprocess.run(
        [str(cscript), "//nologo", str(stop_dir / "停止憨批排队机.vbs")],
        cwd=str(stop_dir),
        env={"SystemRoot": os.environ["SystemRoot"], "PATH": f"{store_dir};{cscript.parent}", "LIVE_QUEUE_HEADLESS": "1"},
        capture_output=True, timeout=10, creationflags=0x08000000,
    )
    stop_out = res_stop.stdout.decode("gbk", errors="replace") + res_stop.stderr.decode("gbk", errors="replace")
    assert res_stop.returncode == 1 and "pythonw.exe" in stop_out


@pytest.mark.asyncio
async def test_promote_and_resolve_mod_target_read_app_state_once(tmp_path):
    from adapters.base import Event

    c = QueueCore(tmp_path / "sort_state_once.db", {"min_gift_price": 5})
    await c.open()
    try:
        for i in range(25):
            await c.handle_event(Event(
                source="mock", event_id=f"ev-{i}", kind="danmaku",
                uid=f"u{i}", nickname=f"N{i}", text="排队",
            ))

        calls = 0
        orig_state = c._state

        def counted_state():
            nonlocal calls
            calls += 1
            return orig_state()

        c._state = counted_state
        async with c._lock:
            calls = 0
            c.db.execute("BEGIN IMMEDIATE")
            c._next_serving()
            c.db.execute("COMMIT")
            # 1 次用于 _promote() 排序预取 state，1 次用于 _tick()，不随 25 名等待用户放大
            assert calls == 2

            calls = 0
            c.db.execute("BEGIN")
            row, err = c._resolve_mod_target("top", "5")
            c.db.execute("COMMIT")
            assert row is not None and err == ""
            assert calls == 1

        # set_adapter_status 放行并截断 health_note 到 120 字符
        snap = await c.set_adapter_status({
            "state": "connected",
            "label": "已连接（网页直连）",
            "detail": "",
            "health_note": "x" * 200,
        })
        assert snap["adapter_status"]["state"] == "connected"
        assert len(snap["adapter_status"]["health_note"]) == 120
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_legacy_db_migrates_manual_order_and_issue2_display_columns(tmp_path):
    import sqlite3

    db_path = tmp_path / "legacy_pre_v115.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE app_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            schema_version INTEGER NOT NULL DEFAULT 1,
            accepting INTEGER NOT NULL DEFAULT 1,
            announcement TEXT NOT NULL DEFAULT '',
            revision INTEGER NOT NULL DEFAULT 0,
            operation_seq INTEGER NOT NULL DEFAULT 0,
            min_gift_price_milli INTEGER,
            last_time_ms INTEGER NOT NULL DEFAULT 0
        );
        INSERT INTO app_state (id, min_gift_price_milli) VALUES (1, 20000);
        CREATE TABLE queue_entries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uid TEXT NOT NULL UNIQUE,
            nickname TEXT NOT NULL,
            note TEXT NOT NULL DEFAULT '',
            tier TEXT NOT NULL CHECK (tier IN ('free', 'gift', 'captain')),
            location TEXT NOT NULL CHECK (location IN ('main', 'serving', 'hold')),
            enqueued_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            hold_at INTEGER,
            hold_seq INTEGER,
            restored_at INTEGER,
            restore_seq INTEGER,
            manual_top_seq INTEGER,
            raw_amount_milli INTEGER NOT NULL DEFAULT 0
        );
        INSERT INTO queue_entries (uid, nickname, tier, location, enqueued_at, updated_at)
        VALUES ('u1', '老用户', 'free', 'main', 1000, 1000);
        INSERT INTO queue_entries (uid, nickname, tier, location, enqueued_at, updated_at)
        VALUES ('u2', '已删用户', 'free', 'main', 1001, 1001);
        DELETE FROM queue_entries WHERE uid='u2';
    """)
    conn.close()

    c = QueueCore(db_path, {"min_gift_price": 5})
    await c.open()
    try:
        # 1) 模拟 v1.1.4 留存的有效 undo_action（启动门槛 5000，DB 运行时门槛 20000，无 threshold_scope）
        old_row = dict(c.db.execute(
            "SELECT id, uid, nickname, note, tier, location, enqueued_at, updated_at, "
            "hold_at, hold_seq, restored_at, restore_seq, manual_top_seq, raw_amount_milli "
            "FROM queue_entries WHERE uid='u1'"
        ).fetchone())
        c.db.execute("BEGIN IMMEDIATE")
        c.db.execute("INSERT OR REPLACE INTO undo_action VALUES (1, ?)", (json.dumps({
            "action": "add",
            "threshold": 5000,
            "state": {},
            "pending_payments": {},
            "manual_guards": {},
            "pending_guard": {},
            "uid_versions": {"u1": 1},
            "queue_entries": {"u1": [None, old_row]},
        }, ensure_ascii=False),))
        c.db.execute("INSERT OR REPLACE INTO uid_versions VALUES ('u1', 1)")
        c.db.execute("COMMIT")
        c._undo_cache = None

        snap0 = await c.snapshot()
        assert snap0["undo"]["available"] is True
        assert snap0["display"]["min_gift_price"] == "20"
        await c.action({"request_id": "mig-undo-1", "action": "undo"})
        assert (await c.snapshot())["main"] == []

        # 升级后的 queue_entries 必须同样强制 CHECK：非 main 行不得带 manual_order
        with pytest.raises(sqlite3.IntegrityError):
            c.db.execute("""
                INSERT INTO queue_entries (uid, nickname, tier, location, enqueued_at, updated_at, manual_order)
                VALUES ('bad', 'Bad', 'free', 'serving', 1, 1, 1)
            """)

        add_res = await c.action({
            "request_id": "mig-add-u1", "action": "add", "uid": "u1", "nickname": "老用户", "note": "",
        })
        # 迁移重建表绝不能回退 sqlite_sequence，曾用周期 2 已删时新周期必须从 3 起
        assert add_res["snapshot"]["main"][0]["cycle_id"] == 3
        res = await c.action({
            "request_id": "mig-move-1",
            "action": "move",
            "uid": "u1",
            "cycle_id": add_res["snapshot"]["main"][0]["cycle_id"],
            "target_position": 1,
            "expected_revision": add_res["snapshot"]["revision"],
        })
        assert snap0["display"]["announcement_scroll"] == "auto"
        assert snap0["display"]["show_stats"] is True
        assert snap0["display"]["show_badge"] is True
        assert snap0["display"]["show_note_prefix"] is False
        assert res["snapshot"]["main"][0]["uid"] == "u1"
    finally:
        await c.close()


@pytest.mark.asyncio
async def test_v114_upgrade_undo_restore_and_hold_preserved_gift(tmp_path):
    import json
    import sqlite3

    v114_ddl = """
        CREATE TABLE app_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            schema_version INTEGER NOT NULL DEFAULT 1,
            accepting INTEGER NOT NULL DEFAULT 1,
            guard_priority_enabled INTEGER NOT NULL DEFAULT 1,
            gift_priority_enabled INTEGER NOT NULL DEFAULT 1,
            priority_order TEXT NOT NULL DEFAULT 'guard_first',
            gift_amount_enabled INTEGER NOT NULL DEFAULT 1,
            min_gift_price_milli INTEGER DEFAULT 20000,
            gift_name_enabled INTEGER NOT NULL DEFAULT 0,
            priority_gift_names TEXT NOT NULL DEFAULT '[]',
            blind_box_mode TEXT NOT NULL DEFAULT 'cost',
            allow_free_hold INTEGER NOT NULL DEFAULT 1,
            dm_control_enabled INTEGER NOT NULL DEFAULT 0,
            dm_control_uids TEXT NOT NULL DEFAULT '[]',
            announcement TEXT NOT NULL DEFAULT '',
            hold_title TEXT NOT NULL DEFAULT '过号保留区',
            overlay_font_size INTEGER NOT NULL DEFAULT 23,
            overlay_ui_scale INTEGER NOT NULL DEFAULT 100,
            overlay_visible_count INTEGER NOT NULL DEFAULT 12,
            overlay_hold_visible_count INTEGER NOT NULL DEFAULT 4,
            overlay_scroll_speed INTEGER NOT NULL DEFAULT 24,
            overlay_theme TEXT NOT NULL DEFAULT 'starlight',
            overlay_opacity INTEGER NOT NULL DEFAULT 90,
            revision INTEGER NOT NULL DEFAULT 3,
            operation_seq INTEGER NOT NULL DEFAULT 5,
            last_time_ms INTEGER NOT NULL DEFAULT 1000
        );
        INSERT INTO app_state (id) VALUES (1);
        CREATE TABLE queue_entries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uid TEXT NOT NULL UNIQUE,
            nickname TEXT NOT NULL,
            note TEXT NOT NULL DEFAULT '',
            tier TEXT NOT NULL CHECK (tier IN ('free', 'gift', 'captain')),
            guard_level INTEGER NOT NULL DEFAULT 0,
            raw_amount_milli INTEGER NOT NULL DEFAULT 0,
            gift_priority_hit INTEGER NOT NULL DEFAULT 0,
            location TEXT NOT NULL CHECK (location IN ('main', 'serving', 'hold')),
            enqueued_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            served_at INTEGER,
            hold_at INTEGER,
            hold_seq INTEGER,
            restored_at INTEGER,
            restore_seq INTEGER,
            manual_top_seq INTEGER
        );
        CREATE TABLE pending_payments (
            uid TEXT PRIMARY KEY,
            nickname TEXT NOT NULL DEFAULT '',
            raw_amount_milli INTEGER NOT NULL DEFAULT 0,
            captain_pending INTEGER NOT NULL DEFAULT 0,
            guard_level_pending INTEGER NOT NULL DEFAULT 0,
            gift_priority_hit INTEGER NOT NULL DEFAULT 0,
            note_pending TEXT NOT NULL DEFAULT '',
            first_event_at INTEGER NOT NULL DEFAULT 0,
            updated_at INTEGER NOT NULL
        );
        CREATE TABLE manual_guards (
            uid TEXT PRIMARY KEY,
            guard_level INTEGER NOT NULL DEFAULT 0,
            expires_at INTEGER,
            updated_at INTEGER NOT NULL
        );
        CREATE TABLE processed_events (
            source TEXT NOT NULL,
            event_id TEXT NOT NULL,
            processed_at INTEGER NOT NULL,
            PRIMARY KEY (source, event_id)
        );
        CREATE TABLE undo_action (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            payload TEXT NOT NULL
        );
    """

    # 场景 A：v1.1.4 刚执行 restore（主队列已有 restored_at!=NULL, tier='gift'），升级后仍可 undo 回 hold
    db_restore = tmp_path / "v114_restore_undo.db"
    conn = sqlite3.connect(db_restore)
    try:
        conn.executescript(v114_ddl)
        after_row = {
            "id": 1, "uid": "u_r", "nickname": "R", "note": "",
            "tier": "gift", "guard_level": 0, "raw_amount_milli": 5000,
            "gift_priority_hit": 0, "location": "main",
            "enqueued_at": 100, "updated_at": 1000, "served_at": None,
            "hold_at": None, "hold_seq": None,
            "restored_at": 1000, "restore_seq": 5, "manual_top_seq": None,
        }
        before_row = {
            "id": 1, "uid": "u_r", "nickname": "R", "note": "",
            "tier": "gift", "guard_level": 0, "raw_amount_milli": 5000,
            "gift_priority_hit": 0, "location": "hold",
            "enqueued_at": 100, "updated_at": 500, "served_at": None,
            "hold_at": 500, "hold_seq": 2,
            "restored_at": None, "restore_seq": None, "manual_top_seq": None,
        }
        conn.execute(
            "INSERT INTO queue_entries VALUES (1,'u_r','R','','gift',0,5000,0,'main',100,1000,NULL,NULL,NULL,1000,5,NULL)"
        )
        conn.execute(
            "INSERT INTO undo_action (id, payload) VALUES (1, ?)",
            (json.dumps({
                "action": "restore",
                "threshold": 20000,
                "state": {},
                "queue_entries": {"u_r": [before_row, after_row]},
                "pending_payments": {},
                "manual_guards": {},
            }),),
        )
        conn.commit()
    finally:
        conn.close()

    c1 = QueueCore(str(db_restore), {"min_gift_price": 20})
    await c1.open()
    try:
        assert (await c1.snapshot())["undo"]["available"]
        await c1.action({"request_id": "v114-undo-restore", "action": "undo"})
        hold_rows = (await c1.snapshot())["hold"]
        assert len(hold_rows) == 1 and hold_rows[0]["uid"] == "u_r"
    finally:
        await c1.close()

    # 场景 B：v1.1.4 刚对恢复后的礼物用户执行 hold，升级后 undo 回主队列仍保留 preserved_gift=1，调门槛也不降级
    db_hold = tmp_path / "v114_hold_undo.db"
    conn = sqlite3.connect(db_hold)
    try:
        conn.executescript(v114_ddl)
        before_main = {
            "id": 1, "uid": "u_h", "nickname": "H", "note": "",
            "tier": "gift", "guard_level": 0, "raw_amount_milli": 5000,
            "gift_priority_hit": 0, "location": "main",
            "enqueued_at": 100, "updated_at": 800, "served_at": None,
            "hold_at": None, "hold_seq": None,
            "restored_at": 800, "restore_seq": 3, "manual_top_seq": None,
        }
        after_hold = {
            "id": 1, "uid": "u_h", "nickname": "H", "note": "",
            "tier": "gift", "guard_level": 0, "raw_amount_milli": 5000,
            "gift_priority_hit": 0, "location": "hold",
            "enqueued_at": 100, "updated_at": 1000, "served_at": None,
            "hold_at": 1000, "hold_seq": 5,
            "restored_at": None, "restore_seq": None, "manual_top_seq": None,
        }
        conn.execute(
            "INSERT INTO queue_entries VALUES (1,'u_h','H','','gift',0,5000,0,'hold',100,1000,NULL,1000,5,NULL,NULL,NULL)"
        )
        conn.execute(
            "INSERT INTO undo_action (id, payload) VALUES (1, ?)",
            (json.dumps({
                "action": "hold",
                "threshold": 20000,
                "state": {},
                "queue_entries": {"u_h": [before_main, after_hold]},
                "pending_payments": {},
                "manual_guards": {},
            }),),
        )
        conn.commit()
    finally:
        conn.close()

    c2 = QueueCore(str(db_hold), {"min_gift_price": 20})
    await c2.open()
    try:
        assert (await c2.snapshot())["undo"]["available"]
        await c2.action({"request_id": "v114-undo-hold", "action": "undo"})
        # 撤销回到 main 后即使提高门槛重算，依然保留历史礼物身份
        await c2.action({"request_id": "v114-raise-rules", "action": "rules", "min_gift_price": "30"})
        main_rows = (await c2.snapshot())["main"]
        assert len(main_rows) == 1 and main_rows[0]["uid"] == "u_h"
        assert main_rows[0]["tier"] == "gift"
    finally:
        await c2.close()
