"""Build a clean Windows x64 portable ZIP and SHA256 checksum for Live Queue."""
from __future__ import annotations

import argparse
import hashlib
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
EMBED_VERSION = "3.12.10"
EMBED_FILENAME = f"python-{EMBED_VERSION}-embed-amd64.zip"
EMBED_SHA256 = "4acbed6dd1c744b0376e3b1cf57ce906f9dc9e95e68824584c8099a63025a3c3"
EMBED_URLS = (
    f"https://www.python.org/ftp/python/{EMBED_VERSION}/{EMBED_FILENAME}",
    f"https://mirrors.huaweicloud.com/python/{EMBED_VERSION}/{EMBED_FILENAME}",
)


def file_sha256(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest().lower()


def download_embed(cache_dir: pathlib.Path) -> pathlib.Path:
    cache_dir.mkdir(parents=True, exist_ok=True)
    target = cache_dir / EMBED_FILENAME
    if target.is_file() and file_sha256(target) == EMBED_SHA256:
        print(f"Using cached {target}")
        return target
    last_err: Exception | None = None
    for url in EMBED_URLS:
        try:
            print(f"Downloading {url} ...")
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                data = resp.read()
            actual = hashlib.sha256(data).hexdigest().lower()
            if actual != EMBED_SHA256:
                raise RuntimeError(f"SHA256 mismatch for {url}: got {actual}, expected {EMBED_SHA256}")
            target.write_bytes(data)
            print(f"Downloaded and verified {len(data)} bytes -> {target}")
            return target
        except Exception as exc:
            print(f"Failed {url}: {exc}")
            last_err = exc
    raise RuntimeError(f"All embed download URLs failed: {last_err}")


def verify_vbs_scripts() -> None:
    for name in ("启动憨批排队机.vbs", "停止憨批排队机.vbs"):
        raw = (ROOT / name).read_bytes()
        text = raw.decode("utf-16") if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else raw.decode("utf-8-sig")
        assert "runtime\\pythonw.exe" in text, f"{name} missing runtime\\pythonw.exe support"


def normalize_version(version: str) -> str:
    """Normalize release labels so uppercase tags like V1.2.0 map cleanly to v1.2.0."""
    clean = version.strip().lstrip("/")
    if not clean:
        return "dev"
    if len(clean) >= 2 and clean[0] == "V" and clean[1].isdigit():
        clean = "v" + clean[1:]
    return "".join(ch if ch.isalnum() or ch in ".-_" else "-" for ch in clean)


def build_portable(version: str, output_dir: pathlib.Path, cache_dir: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path]:
    verify_vbs_scripts()
    embed_zip = download_embed(cache_dir)

    safe_version = normalize_version(version)
    output_dir.mkdir(parents=True, exist_ok=True)
    out_zip = output_dir / f"hanpi-live-queue-{safe_version}-win64.zip"
    out_sha = output_dir / f"hanpi-live-queue-{safe_version}-win64.zip.sha256"

    with tempfile.TemporaryDirectory(prefix="hanpi-stage-") as tmp:
        stage = pathlib.Path(tmp) / "憨批排队机"
        runtime = stage / "runtime"
        runtime.mkdir(parents=True, exist_ok=True)

        with zipfile.ZipFile(embed_zip, "r") as zf:
            zf.extractall(runtime)

        pth_files = list(runtime.glob("python*._pth"))
        assert len(pth_files) == 1, f"expected 1 ._pth file, got {pth_files}"
        zip_name = next(runtime.glob("python*.zip")).name
        pth_files[0].write_text(f"{zip_name}\n.\n..\nLib\\site-packages\nimport site\n", encoding="utf-8")

        site_pkgs = runtime / "Lib" / "site-packages"
        site_pkgs.mkdir(parents=True, exist_ok=True)
        runtime_reqs = [
            line.strip()
            for line in (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")
            and not line.strip().lower().startswith("pytest")
        ]
        if "brotli" not in [r.split(">")[0].split("=")[0].strip().lower() for r in runtime_reqs]:
            runtime_reqs.append("brotli")

        pip_cmd = [
            sys.executable, "-m", "pip", "install",
            "--only-binary=:all:",
            "--python-version", "3.12",
            "--platform", "win_amd64",
            "--target", str(site_pkgs),
            "--no-compile",
            *runtime_reqs,
        ]
        print("Installing runtime dependencies into portable runtime...")
        r = subprocess.run(pip_cmd, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(f"pip install failed:\n{r.stdout}\n{r.stderr}")

        root_files = [
            "LICENSE", "README.md", "使用说明.txt", "CHANGELOG.md",
            "app.py", "config.example.json", "queue_core.py",
            "schema.sql", "update_checker.py", "version.py",
            "requirements.txt",
            "启动憨批排队机.vbs", "停止憨批排队机.vbs",
        ]
        for rel in root_files:
            shutil.copy2(ROOT / rel, stage / rel)

        rules_doc = ROOT / "docs" / "rules.md"
        if rules_doc.is_file():
            (stage / "docs").mkdir(parents=True, exist_ok=True)
            shutil.copy2(rules_doc, stage / "docs" / "rules.md")

        for folder in ("adapters", "static"):
            for p in sorted((ROOT / folder).rglob("*")):
                if not p.is_file():
                    continue
                if "__pycache__" in p.parts or p.suffix in (".pyc", ".pyo"):
                    continue
                dest = stage / p.relative_to(ROOT)
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(p, dest)

        shutil.rmtree(site_pkgs / "bin", ignore_errors=True)
        for cache in list(stage.rglob("__pycache__")):
            shutil.rmtree(cache, ignore_errors=True)

        smoke_env = {
            "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
            "PATH": r"C:\Windows\System32",
            "PYTHONUTF8": "1",
            "PYTHONIOENCODING": "utf-8",
        }
        smoke = subprocess.run(
            [
                str(runtime / "python.exe"), "-B", "-c",
                "import sys, fastapi, uvicorn, sqlite3, httpx, websockets, segno, brotli, "
                "app, queue_core, update_checker, version, adapters.bilibili, adapters.bilibili_web; "
                "print('PORTABLE_IMPORT_OK', sys.executable)",
            ],
            cwd=str(stage),
            env=smoke_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        print(smoke.stdout.strip())
        if smoke.returncode != 0:
            raise RuntimeError(f"Portable smoke import failed:\n{smoke.stdout}\n{smoke.stderr}")

        for cache in list(stage.rglob("__pycache__")):
            shutil.rmtree(cache, ignore_errors=True)

        with zipfile.ZipFile(out_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            for p in sorted(stage.rglob("*")):
                if p.is_file():
                    zf.write(p, f"憨批排队机/{p.relative_to(stage).as_posix()}")

    # Verify archive integrity & zero secret / host path leaks
    markers = [
        str(ROOT).lower().encode("utf-8"),
        ROOT.as_posix().lower().encode("utf-8"),
    ]
    user = os.environ.get("USERNAME", "").strip()
    if len(user) >= 5 and user.lower() not in ("admin", "runneradmin"):
        markers.append(user.lower().encode("utf-8"))

    with zipfile.ZipFile(out_zip, "r") as zf:
        names = zf.namelist()
        bad = [
            n for n in names
            if any(k in n.lower() for k in ("config.json", ".db", ".log", ".venv", "__pycache__", "/site-packages/bin/"))
            or n.lower().startswith("憨批排队机/tests/")
        ]
        assert not bad, f"SENSITIVE/UNWANTED FILES FOUND: {bad}"
        leaked = []
        for n in names:
            raw_lower = zf.read(n).lower()
            if any(m in raw_lower for m in markers):
                leaked.append(n)
        assert not leaked, f"HOST PATH LEAKED IN: {leaked}"

    digest = file_sha256(out_zip)
    out_sha.write_text(f"{digest} *{out_zip.name}\n", encoding="ascii")
    mb = out_zip.stat().st_size / (1024 * 1024)
    print(f"PORTABLE_ZIP_OK: {out_zip} ({mb:.2f} MB, {len(names)} files, SHA256={digest})")
    return out_zip, out_sha


def main() -> None:
    parser = argparse.ArgumentParser(description="Build portable Windows x64 archive for Live Queue.")
    parser.add_argument("--version", default=os.environ.get("GITHUB_REF_NAME") or "dev")
    parser.add_argument("--output-dir", type=pathlib.Path, default=ROOT / "dist")
    parser.add_argument(
        "--cache-dir",
        type=pathlib.Path,
        default=pathlib.Path(tempfile.gettempdir()) / "hanpi-live-queue-build",
    )
    args = parser.parse_args()
    build_portable(args.version, args.output_dir.resolve(), args.cache_dir.resolve())


if __name__ == "__main__":
    main()
