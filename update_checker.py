"""Asynchronous, privacy-preserving GitHub Releases update checker for Live Queue."""
from __future__ import annotations

import asyncio
import re
import time
from typing import Any, Awaitable, Callable
from urllib.parse import unquote, urlsplit

import httpx

from version import APP_VERSION, GITHUB_REPO, RELEASES_API_URL, RELEASES_PAGE_URL, normalize_tag

_SEMVER_RE = re.compile(r"^[vV]?(\d+)\.(\d+)(?:\.(\d+))?(?:-([0-9A-Za-z.-]+))?$")
_EXPECTED_PATH_PREFIX = f"/{GITHUB_REPO}/releases"


def parse_semver(tag: str) -> tuple[tuple[int, int, int], bool] | None:
    """Parse a release tag into ((major, minor, patch), is_prerelease) or None."""
    text = str(tag or "").strip()
    if not text:
        return None
    m = _SEMVER_RE.match(text)
    if not m:
        return None
    major, minor, patch = int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)
    is_prerelease = bool(m.group(4))
    return (major, minor, patch), is_prerelease


def is_newer_version(candidate: str, current: str = APP_VERSION) -> bool:
    """Return True only when candidate is a stable SemVer strictly greater than current."""
    cand_parsed = parse_semver(candidate)
    curr_parsed = parse_semver(current)
    if cand_parsed is None or curr_parsed is None:
        return False
    cand_ver, cand_pre = cand_parsed
    curr_ver, _ = curr_parsed
    if cand_pre:
        return False
    return cand_ver > curr_ver


def safe_release_url(url: str) -> str:
    """Accept only HTTPS GitHub release URLs belonging to this repository."""
    raw = str(url or "").strip()
    if not raw or "\\" in raw:
        return RELEASES_PAGE_URL
    parts = urlsplit(raw)
    decoded_segments = [unquote(seg) for seg in parts.path.replace("\\", "/").split("/")]
    clean_path = parts.path.rstrip("/")
    valid_path = (
        (clean_path == _EXPECTED_PATH_PREFIX or parts.path.startswith(_EXPECTED_PATH_PREFIX + "/"))
        and not any(seg in (".", "..") or "\\" in seg for seg in decoded_segments)
    )
    if (
        parts.scheme == "https"
        and parts.netloc.lower() == "github.com"
        and valid_path
        and not parts.query
        and not parts.fragment
        and not parts.username
        and not parts.password
    ):
        return raw
    return RELEASES_PAGE_URL


def clean_release_notes(body: str, limit: int = 320) -> str:
    """Extract a concise plaintext summary from markdown release notes."""
    lines = []
    for raw in str(body or "").splitlines():
        line = raw.strip()
        if not line or line == "---":
            continue
        if line.startswith(">"):
            line = line.lstrip(">").strip()
        if line.startswith("#"):
            line = line.lstrip("#").strip()
        line = re.sub(r"`([^`]+)`", r"\1", line)
        line = re.sub(r"\*\*([^*]+)\*\*", r"\1", line)
        if line:
            lines.append(line)
    summary = " · ".join(lines)
    if len(summary) > limit:
        return summary[: max(1, limit - 1)].rstrip() + "…"
    return summary


async def fetch_latest_release(timeout_sec: float = 4.0) -> dict[str, Any]:
    """Perform an anonymous read-only GET request to GitHub Releases latest endpoint."""
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": f"hanpi-live-queue/{APP_VERSION}",
    }
    async with httpx.AsyncClient(timeout=timeout_sec, follow_redirects=True) as client:
        resp = await client.get(RELEASES_API_URL, headers=headers)
        if resp.status_code in (403, 429):
            raise RuntimeError("GitHub 请求过于频繁，已触发匿名限流")
        if resp.status_code == 404:
            raise RuntimeError("暂未检测到已发布的 Release 记录")
        if resp.status_code >= 400:
            raise RuntimeError(f"GitHub 返回状态码 HTTP {resp.status_code}")
        data = resp.json()
    if not isinstance(data, dict):
        raise ValueError("GitHub Release 响应格式无效")
    return data


class UpdateManager:
    """Track startup and manual update checks for admin notifications."""

    def __init__(
        self,
        current_version: str = APP_VERSION,
        fetcher: Callable[[], Awaitable[dict[str, Any]]] | None = None,
        total_timeout_sec: float = 4.5,
    ) -> None:
        self.current_version = normalize_tag(current_version) or APP_VERSION
        self.fetcher = fetcher or fetch_latest_release
        self.total_timeout_sec = float(total_timeout_sec)
        self._lock = asyncio.Lock()
        self.status = "idle"
        self.latest_version = ""
        self.release_url = RELEASES_PAGE_URL
        self.published_at = ""
        self.notes_preview = ""
        self.checked_at = 0
        self.error = ""

    def state_dict(self, *, enabled: bool, ignored_version: str) -> dict[str, Any]:
        norm_ignored = normalize_tag(ignored_version)
        norm_latest = normalize_tag(self.latest_version)
        has_update = bool(norm_latest and is_newer_version(norm_latest, self.current_version))
        is_ignored = bool(has_update and norm_ignored and norm_latest == norm_ignored)
        should_notify = bool(enabled and has_update and not is_ignored)
        display_status = self.status
        if not enabled and self.status == "idle":
            display_status = "disabled"
        return {
            "current_version": self.current_version,
            "enabled": bool(enabled),
            "ignored_version": norm_ignored,
            "status": display_status,
            "has_update": has_update,
            "is_ignored": is_ignored,
            "should_notify": should_notify,
            "latest_version": norm_latest,
            "release_url": self.release_url,
            "published_at": self.published_at,
            "notes_preview": self.notes_preview,
            "checked_at": self.checked_at,
            "error": self.error,
        }

    def mark_checking(self) -> None:
        """Pre-mark state as checking before launching a background update task."""
        self.status = "checking"
        self.error = ""

    async def check_once(self) -> None:
        """Run one read-only update check bounded by total_timeout_sec including lock wait."""
        deadline = time.monotonic() + max(0.0, self.total_timeout_sec)
        acquired = False
        try:
            await asyncio.wait_for(
                self._lock.acquire(),
                timeout=max(0.0, deadline - time.monotonic()),
            )
            acquired = True
            self.status = "checking"
            self.error = ""
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError
            payload = await asyncio.wait_for(self.fetcher(), timeout=remaining)
            if not isinstance(payload, dict):
                raise ValueError("更新响应无效")
            self.checked_at = int(time.time() * 1000)
            if payload.get("draft") or payload.get("prerelease"):
                self.latest_version = ""
                self.status = "up_to_date"
                return
            tag = normalize_tag(str(payload.get("tag_name") or ""))
            if not tag or parse_semver(tag) is None:
                self.latest_version = ""
                self.status = "up_to_date"
                return
            self.latest_version = tag
            self.release_url = safe_release_url(str(payload.get("html_url") or ""))
            self.published_at = str(payload.get("published_at") or "")
            self.notes_preview = clean_release_notes(str(payload.get("body") or ""))
            self.status = (
                "available" if is_newer_version(tag, self.current_version) else "up_to_date"
            )
        except asyncio.CancelledError:
            if acquired or not self._lock.locked():
                self.status = "idle"
            raise
        except (asyncio.TimeoutError, TimeoutError):
            if acquired:
                self.checked_at = int(time.time() * 1000)
                self.error = "检查更新超时，请稍后再试"
                self.status = "error"
            elif self.status == "idle":
                self.error = "检查更新超时，请稍后再试"
                self.status = "error"
        except Exception as exc:
            if acquired:
                self.checked_at = int(time.time() * 1000)
                self.error = str(exc).strip() or type(exc).__name__
                self.status = "error"
        finally:
            if acquired:
                self._lock.release()
