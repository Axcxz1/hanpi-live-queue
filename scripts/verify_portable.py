"""End-to-end verification of a built Windows portable ZIP using only its embedded Python."""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import zipfile


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_portable_server(app_dir: pathlib.Path, py: pathlib.Path, env: dict[str, str], port: int, log_path: pathlib.Path):
    boot = (
        "import app, uvicorn; "
        "cfg = app.load_config(); "
        f"cfg['port'] = {port}; "
        "app.app.state.bootstrap_config = cfg; "
        "server = uvicorn.Server(uvicorn.Config(app.app, host='127.0.0.1', port=cfg['port'], access_log=False)); "
        "app.app.state.shutdown_callback = lambda: setattr(server, 'should_exit', True); "
        "server.run()"
    )
    lf = log_path.open("w", encoding="utf-8")
    flags = 0x08000000 if os.name == "nt" else 0
    proc = subprocess.Popen(
        [str(py), "-c", boot],
        cwd=str(app_dir),
        env=env,
        stdout=lf,
        stderr=subprocess.STDOUT,
        creationflags=flags,
    )
    return proc, lf


def wait_ready(opener, port: int, proc: subprocess.Popen, log_path: pathlib.Path) -> None:
    for _ in range(60):
        if proc.poll() is not None:
            break
        try:
            with opener.open(f"http://127.0.0.1:{port}/health", timeout=1) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.25)
    log_text = log_path.read_text("utf-8", errors="ignore") if log_path.is_file() else ""
    raise AssertionError(f"Portable server failed to start:\n{log_text}")


def api_json(opener, url: str, headers: dict[str, str], payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req_headers = dict(headers)
    if payload is not None:
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        url, data=data, headers=req_headers, method="POST" if payload is not None else "GET",
    )
    with opener.open(req, timeout=3) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def verify_zip(zip_path: pathlib.Path, port: int = 0) -> None:
    assert zip_path.is_file(), f"Archive not found: {zip_path}"
    target_port = port or free_port()

    with tempfile.TemporaryDirectory(prefix="hanpi-e2e-") as tmp:
        tmp_dir = pathlib.Path(tmp)
        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(tmp_dir)

        app_dir = tmp_dir / "憨批排队机"
        py = app_dir / "runtime" / "python.exe"
        assert py.is_file(), "runtime/python.exe missing"
        assert (app_dir / "使用说明.txt").is_file(), "使用说明.txt missing"
        assert (app_dir / "static" / "overlay-boot.html").is_file(), "overlay-boot.html missing"
        assert not (app_dir / "config.json").exists(), "config.json must not exist in portable zip"
        assert not (app_dir / "tests").exists(), "tests/ must not be packaged in portable zip"

        env = {
            "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
            "PATH": r"C:\Windows\System32",
            "PYTHONIOENCODING": "utf-8",
            "PYTHONUTF8": "1",
            "LIVE_QUEUE_DISABLE_UPDATE_CHECK": "1",
        }
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        # Phase 1: first launch -> setup persistence -> persistent overlay link -> simulate danmaku -> shutdown
        log1 = app_dir / "e2e_run1.log"
        proc1, lf1 = start_portable_server(app_dir, py, env, target_port, log1)
        try:
            wait_ready(opener, target_port, proc1, log1)
            m = None
            log_text = ""
            for _ in range(30):
                log_text = log1.read_text("utf-8", errors="ignore")
                m = re.search(rf"http://127\.0\.0\.1:{target_port}/admin\?token=([A-Za-z0-9_\-]+)", log_text)
                if m:
                    break
                time.sleep(0.1)
            assert m, f"Admin token URL not found in log:\n{log_text}"
            admin_tok = m.group(1)
            admin_headers = {"Authorization": f"Bearer {admin_tok}"}

            _, setup_data = api_json(opener, f"http://127.0.0.1:{target_port}/api/admin/setup", admin_headers)
            assert setup_data["needs_setup"] is True and setup_data["adapter"] == "mock"

            st_upd, upd_data = api_json(opener, f"http://127.0.0.1:{target_port}/api/admin/update", admin_headers)
            assert st_upd == 200 and upd_data["enabled"] is True and upd_data["current_version"].startswith("v")
            assert upd_data["should_notify"] is False and upd_data["status"] == "idle"

            _, link_before = api_json(opener, f"http://127.0.0.1:{target_port}/api/admin/overlay-link", admin_headers)
            assert link_before["persistent"] is False and link_before["boot_url"] == ""

            status, saved = api_json(opener, f"http://127.0.0.1:{target_port}/api/admin/setup", admin_headers, {"adapter": "mock"})
            assert status == 200 and saved["needs_setup"] is False
            assert (app_dir / "config.json").is_file()

            _, link_after = api_json(opener, f"http://127.0.0.1:{target_port}/api/admin/overlay-link", admin_headers)
            assert link_after["persistent"] is True and "overlay-boot.html?" in link_after["boot_url"]
            ov_token = urllib.parse.parse_qs(urllib.parse.urlsplit(link_after["url"]).query)["token"][0]

            _, sim_res = api_json(opener, f"http://127.0.0.1:{target_port}/api/admin/simulate", admin_headers, {
                "request_id": "e2e-sim-dm-1",
                "kind": "danmaku",
                "uid": "10086",
                "nickname": "便携测试观众",
                "text": "排队 便携版测试",
            })
            assert any(e["uid"] == "10086" and e["note"] == "便携版测试" for e in sim_res["snapshot"]["main"])
            assert sim_res["snapshot"]["adapter_status"]["state"] == "connected"

            sd_req = urllib.request.Request(f"http://127.0.0.1:{target_port}/api/admin/shutdown", method="POST", headers=admin_headers)
            with opener.open(sd_req, timeout=2) as sd_resp:
                assert sd_resp.status == 200
            rc1 = proc1.wait(timeout=15)
            assert rc1 == 0, f"proc1 rc={rc1}"
        finally:
            if proc1.poll() is None:
                proc1.terminate()
                proc1.wait(timeout=5)
            lf1.close()

        # Phase 2: restart with persisted config.json -> overlay auth & retained queue verification
        log2 = app_dir / "e2e_run2.log"
        proc2, lf2 = start_portable_server(app_dir, py, env, target_port, log2)
        try:
            wait_ready(opener, target_port, proc2, log2)
            _, link_restarted = api_json(opener, f"http://127.0.0.1:{target_port}/api/admin/overlay-link", admin_headers)
            assert link_restarted["persistent"] is True
            ov_token_2 = urllib.parse.parse_qs(urllib.parse.urlsplit(link_restarted["url"]).query)["token"][0]
            assert ov_token_2 == ov_token

            ov_page_req = urllib.request.Request(f"http://127.0.0.1:{target_port}/overlay?{urllib.parse.urlencode({'token': ov_token})}")
            with opener.open(ov_page_req, timeout=2) as page_resp:
                assert page_resp.status == 200

            st, ov_snap = api_json(opener, f"http://127.0.0.1:{target_port}/api/snapshot", {"Authorization": f"Bearer {ov_token}"})
            assert st == 200
            assert "adapter_status" not in ov_snap and "live_seq" in ov_snap
            assert any(
                e["nickname"] == "便携测试观众" and e["note"] == "便携版测试" and "uid" not in e
                for e in ov_snap["main"]
            )

            sd_req2 = urllib.request.Request(f"http://127.0.0.1:{target_port}/api/admin/shutdown", method="POST", headers=admin_headers)
            with opener.open(sd_req2, timeout=2) as sd_resp2:
                assert sd_resp2.status == 200
            rc2 = proc2.wait(timeout=15)
            assert rc2 == 0, f"proc2 rc={rc2}"
            print(f"PORTABLE_E2E_PASS: setup_persisted=True, overlay_auth_after_restart=200, danmaku_enqueued=True, clean_exit_rc={rc2}")
        finally:
            if proc2.poll() is None:
                proc2.terminate()
                proc2.wait(timeout=5)
            lf2.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run end-to-end verification on a built portable archive.")
    parser.add_argument("zip_path", type=pathlib.Path)
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    verify_zip(args.zip_path.resolve(), port=args.port)


if __name__ == "__main__":
    main()
