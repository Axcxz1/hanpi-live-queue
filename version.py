"""Single source of truth for Live Queue application version and release metadata."""
from __future__ import annotations

APP_VERSION = "v1.1.0"
GITHUB_REPO = "Axcxz1/hanpi-live-queue"
RELEASES_API_URL = f"https://api.github.com/repos/{GITHUB_REPO}/releases/latest"
RELEASES_PAGE_URL = f"https://github.com/{GITHUB_REPO}/releases/latest"


def normalize_tag(tag: str) -> str:
    """Normalize a tag like 'V1.2.0' or '1.2.0' into canonical 'v1.2.0'."""
    clean = str(tag or "").strip().lstrip("/")
    if not clean:
        return ""
    if clean[0] in ("v", "V") and len(clean) >= 2 and clean[1].isdigit():
        return "v" + clean[1:]
    if clean[0].isdigit():
        return "v" + clean
    return clean


def tag_matches_app_version(tag: str) -> bool:
    """Return True when a release tag matches APP_VERSION (case-insensitive on leading v/V)."""
    return normalize_tag(tag) == normalize_tag(APP_VERSION)
