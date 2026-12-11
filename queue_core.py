from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import sys
import time
import unicodedata
import uuid
from pathlib import Path

from adapters.base import (
    Event, MAX_MILLI, format_yuan, parse_cancel_command, parse_mod_command,
    parse_queue_command, yuan_to_milli,
)

log = logging.getLogger(__name__)
DEFAULT_HOLD_TITLE = "过号保留区"
PRUNE_INTERVAL_MS = 6 * 3600 * 1000
EVENT_RETENTION_MS = 7 * 86400 * 1000
MANUAL_GUARD_DURATION_MS = {
    1: None,                  # 总督：永久维持
    2: 180 * 86400 * 1000,    # 提督：180 天
    3: 30 * 86400 * 1000,     # 舰长：30 天
}

class QueueError(Exception):
    def __init__(self, message: str, status: int = 409):
        super().__init__(message)
        self.status = status


class QueueCore:
    """单进程、单实例。所有 SQLite 调用与订阅表修改都在实例锁内。"""

    def __init__(self, database: str | Path, config: dict):
        self._lock = asyncio.Lock()
        self.database = str(database)
        self.threshold = yuan_to_milli(config.get("min_gift_price", 5))
        if self.threshold <= 0:
            raise ValueError("min_gift_price 必须大于 0")
        self.note_limit = config.get("max_note_length", 15)
        self.main_limit = config.get("overlay_main_limit", 12)
        self.show_hold = config.get("show_hold_queue_on_overlay", True)
        if type(self.note_limit) is not int or not 1 <= self.note_limit <= 1000:
            raise ValueError("max_note_length 必须为 1 至 1000")
        if type(self.main_limit) is not int or not 1 <= self.main_limit <= 50:
            raise ValueError("overlay_main_limit 必须为 1 至 50")
        if type(self.show_hold) is not bool:
            raise ValueError("show_hold_queue_on_overlay 必须为布尔值")
        self.instance_id = uuid.uuid4().hex
        self.db: sqlite3.Connection | None = None
        self._lock_fd: int | None = None
        self.subscribers: set[asyncio.Queue] = set()
        self._undo_cache: tuple[str, dict] | None = None
        self._last_prune_ms: int = 0
        self._last_mod_action: dict | None = None
        self._live_seq: int = 0
        self._adapter_status: dict = {
            "state": "connecting",
            "label": "连接初始化中",
            "detail": "",
            "health_note": "",
            "updated_at": 0,
        }

    def _acquire_process_lock(self) -> None:
        if self.database == ":memory:":
            return
        lock_path = Path(f"{self.database}.lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
        try:
            if sys.platform == "win32":
                import msvcrt
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise RuntimeError(
                f"数据库 {self.database} 已被其他排队机实例占用，请勿同时启动多个实例"
            ) from exc
        self._lock_fd = fd

    def _release_process_lock(self) -> None:
        fd = self._lock_fd
        if fd is None:
            return
        self._lock_fd = None
        try:
            if sys.platform == "win32":
                import msvcrt
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    async def open(self) -> None:
        schema = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
        async with self._lock:
            if self.db is not None:
                raise RuntimeError("数据库已打开")
            self._undo_cache = None
            if self.database != ":memory:":
                Path(self.database).parent.mkdir(parents=True, exist_ok=True)
            self._acquire_process_lock()
            try:
                self.db = sqlite3.connect(self.database, isolation_level=None, timeout=5)
                self.db.row_factory = sqlite3.Row
                self.db.execute("PRAGMA foreign_keys=ON")
                self.db.execute("PRAGMA journal_mode=WAL")
                self.db.execute("PRAGMA synchronous=FULL")
                self.db.executescript("BEGIN IMMEDIATE;\n" + schema + "\nCOMMIT;")
                self.db.execute("BEGIN IMMEDIATE")
                columns = {row["name"] for row in self.db.execute("PRAGMA table_info(app_state)")}
                if "announcement" not in columns:
                    self.db.execute(
                        "ALTER TABLE app_state ADD COLUMN announcement TEXT NOT NULL DEFAULT ''"
                    )
                if self._state()["schema_version"] != 1:
                    raise RuntimeError("不支持此数据库版本")
                for name, col_def in (
                    ("queue_requirement", "TEXT NOT NULL DEFAULT 'all'"),
                    ("require_follow", "INTEGER NOT NULL DEFAULT 0"),
                    ("require_medal", "INTEGER NOT NULL DEFAULT 0"),
                    ("require_medal_wearing", "INTEGER NOT NULL DEFAULT 0"),
                    ("require_medal_level", "INTEGER NOT NULL DEFAULT 0"),
                    ("require_guard", "INTEGER NOT NULL DEFAULT 0"),
                    ("guard_priority_enabled", "INTEGER NOT NULL DEFAULT 1"),
                    ("gift_priority_enabled", "INTEGER NOT NULL DEFAULT 1"),
                    ("priority_order", "TEXT NOT NULL DEFAULT 'guard_first'"),
                    ("gift_amount_enabled", "INTEGER NOT NULL DEFAULT 1"),
                    ("min_gift_price_milli", "INTEGER"),
                    ("gift_name_enabled", "INTEGER NOT NULL DEFAULT 0"),
                    ("priority_gift_names", "TEXT NOT NULL DEFAULT '[]'"),
                    ("blind_box_mode", "TEXT NOT NULL DEFAULT 'cost'"),
                    ("allow_free_hold", "INTEGER NOT NULL DEFAULT 1"),
                    ("dm_control_enabled", "INTEGER NOT NULL DEFAULT 0"),
                    ("dm_control_uids", "TEXT NOT NULL DEFAULT '[]'"),
                    ("hold_title", "TEXT NOT NULL DEFAULT '过号保留区'"),
                    ("overlay_font_size", "INTEGER NOT NULL DEFAULT 23"),
                    ("overlay_name_font_size", "INTEGER NOT NULL DEFAULT 23"),
                    ("overlay_badge_font_size", "INTEGER NOT NULL DEFAULT 14"),
                    ("overlay_stats_font_size", "INTEGER NOT NULL DEFAULT 22"),
                    ("overlay_announcement_font_size", "INTEGER NOT NULL DEFAULT 22"),
                    ("overlay_announcement_scroll", "TEXT NOT NULL DEFAULT 'auto'"),
                    ("overlay_show_stats", "INTEGER NOT NULL DEFAULT 1"),
                    ("overlay_show_badge", "INTEGER NOT NULL DEFAULT 1"),
                    ("overlay_show_note_prefix", "INTEGER NOT NULL DEFAULT 0"),
                    ("overlay_ui_scale", "INTEGER NOT NULL DEFAULT 100"),
                    ("overlay_visible_count", f"INTEGER NOT NULL DEFAULT {min(50, self.main_limit)}"),
                    ("overlay_hold_visible_count", "INTEGER NOT NULL DEFAULT 4"),
                    ("overlay_scroll_speed", "INTEGER NOT NULL DEFAULT 24"),
                    ("overlay_theme", "TEXT NOT NULL DEFAULT 'starlight'"),
                    ("overlay_opacity", "INTEGER NOT NULL DEFAULT 90"),
                    ("update_check_enabled", "INTEGER NOT NULL DEFAULT 1"),
                    ("ignored_update_version", "TEXT NOT NULL DEFAULT ''"),
                ):
                    if name not in columns:
                        self.db.execute(f"ALTER TABLE app_state ADD COLUMN {name} {col_def}")
                if "require_medal" not in columns:
                    old_req = self._state()["queue_requirement"]
                    if old_req == "medal":
                        self.db.execute("UPDATE app_state SET require_medal=1 WHERE id=1")
                    elif old_req == "medal_wearing":
                        self.db.execute(
                            "UPDATE app_state SET require_medal=1, require_medal_wearing=1 WHERE id=1"
                        )
                    elif old_req == "guard":
                        self.db.execute("UPDATE app_state SET require_guard=1 WHERE id=1")
                if "allow_free_hold" not in columns:
                    self.db.execute(
                        "UPDATE app_state SET hold_title=? WHERE id=1 AND hold_title='付费保留队列'",
                        (DEFAULT_HOLD_TITLE,),
                    )
                entry_columns = {row["name"] for row in self.db.execute("PRAGMA table_info(queue_entries)")}
                if "guard_level" not in entry_columns:
                    self.db.execute(
                        "ALTER TABLE queue_entries ADD COLUMN guard_level INTEGER NOT NULL DEFAULT 0"
                    )
                if "gift_priority_hit" not in entry_columns:
                    self.db.execute(
                        "ALTER TABLE queue_entries ADD COLUMN gift_priority_hit INTEGER NOT NULL DEFAULT 0"
                    )
                self.db.execute("""
                    UPDATE queue_entries SET guard_level = 3
                    WHERE tier = 'captain' AND guard_level = 0
                """)
                if "served_at" not in entry_columns:
                    self.db.execute("ALTER TABLE queue_entries ADD COLUMN served_at INTEGER")
                self.db.execute("""
                    UPDATE queue_entries SET served_at = updated_at
                    WHERE location = 'serving' AND served_at IS NULL
                """)
                if "manual_order" not in entry_columns:
                    self.db.execute("ALTER TABLE queue_entries ADD COLUMN manual_order INTEGER")
                self.db.execute("""
                    UPDATE queue_entries SET manual_order = NULL
                    WHERE location <> 'main' AND manual_order IS NOT NULL
                """)
                if "preserved_gift" not in entry_columns:
                    self.db.execute(
                        "ALTER TABLE queue_entries ADD COLUMN preserved_gift INTEGER NOT NULL DEFAULT 0"
                    )
                    self.db.execute(
                        "UPDATE queue_entries SET preserved_gift=1 "
                        "WHERE location='main' AND restored_at IS NOT NULL AND tier='gift'"
                    )
                qe_sql_row = self.db.execute(
                    "SELECT sql FROM sqlite_master WHERE type='table' AND name='queue_entries'"
                ).fetchone()
                qe_sql = (qe_sql_row["sql"] or "") if qe_sql_row else ""
                if qe_sql and (
                    "tier IN ('captain', 'gift')" in qe_sql
                    or "manual_order IS NULL" not in qe_sql
                    or "preserved_gift" not in qe_sql
                ):
                    self._migrate_queue_entries_hold_check()
                pending_columns = {row["name"] for row in self.db.execute("PRAGMA table_info(pending_payments)")}
                if "guard_level_pending" not in pending_columns:
                    self.db.execute(
                        "ALTER TABLE pending_payments ADD COLUMN guard_level_pending INTEGER NOT NULL DEFAULT 0"
                    )
                if "gift_priority_hit" not in pending_columns:
                    self.db.execute(
                        "ALTER TABLE pending_payments ADD COLUMN gift_priority_hit INTEGER NOT NULL DEFAULT 0"
                    )
                self.db.execute("""
                    UPDATE pending_payments SET guard_level_pending = 3
                    WHERE captain_pending = 1 AND guard_level_pending = 0
                """)
                if "note_pending" not in pending_columns:
                    self.db.execute(
                        "ALTER TABLE pending_payments ADD COLUMN note_pending TEXT NOT NULL DEFAULT ''"
                    )
                now, _ = self._tick()
                self._prune_expired(now)
                if self._migrate_whitespace_uids():
                    self.db.execute("DELETE FROM undo_action WHERE id=1")
                    self._undo_cache = None
                self.db.execute(
                    "UPDATE app_state SET min_gift_price_milli=NULL WHERE id=1 AND min_gift_price_milli IS NOT NULL AND min_gift_price_milli <= 0"
                )
                # 历史 hold 付费身份与指定礼物插队保留，避免提高门槛后被降级并违反 CHECK。
                self._recompute_gift_tiers()
                if self._state()["accepting"]:
                    self._drain_pending()
                self.db.execute("UPDATE app_state SET revision=revision+1 WHERE id=1")
                self.db.execute("COMMIT")
            except BaseException:
                if self.db is not None:
                    if self.db.in_transaction:
                        self.db.execute("ROLLBACK")
                    self.db.close()
                    self.db = None
                self._release_process_lock()
                raise

    async def close(self) -> None:
        async with self._lock:
            if self.db is not None:
                self.db.close()
                self.db = None
            self._release_process_lock()
            self._undo_cache = None
            self.subscribers.clear()

    def _prune_expired(self, now_ms: int) -> None:
        """清理超过 7 天的事件去重记录与已过期的大航海有效期记录。"""
        self.db.execute(
            "DELETE FROM processed_events WHERE processed_at < ?",
            (now_ms - EVENT_RETENTION_MS,),
        )
        self.db.execute(
            "DELETE FROM manual_guards WHERE expires_at IS NOT NULL AND expires_at <= ?",
            (now_ms,),
        )
        self._last_prune_ms = now_ms

    def _migrate_queue_entries_hold_check(self):
        """升级旧库 queue_entries 表结构：移除 hold 行必须为付费身份的静态 CHECK，改由 allow_free_hold 控制。"""
        cols = (
            "id, uid, nickname, note, tier, guard_level, raw_amount_milli, "
            "gift_priority_hit, preserved_gift, location, enqueued_at, updated_at, served_at, "
            "hold_at, hold_seq, restored_at, restore_seq, manual_top_seq, manual_order"
        )
        has_seq_table = self.db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
        ).fetchone() is not None
        old_seq = 0
        if has_seq_table:
            seq_row = self.db.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='queue_entries'"
            ).fetchone()
            old_seq = int(seq_row["seq"]) if seq_row and seq_row["seq"] is not None else 0
        self.db.execute("ALTER TABLE queue_entries RENAME TO _queue_entries_old")
        self.db.execute("""
            CREATE TABLE queue_entries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                uid TEXT NOT NULL UNIQUE,
                nickname TEXT NOT NULL,
                note TEXT NOT NULL DEFAULT '',
                tier TEXT NOT NULL CHECK (tier IN ('free', 'gift', 'captain')),
                guard_level INTEGER NOT NULL DEFAULT 0 CHECK (guard_level BETWEEN 0 AND 3),
                raw_amount_milli INTEGER NOT NULL DEFAULT 0
                    CHECK (typeof(raw_amount_milli) = 'integer' AND raw_amount_milli >= 0),
                gift_priority_hit INTEGER NOT NULL DEFAULT 0 CHECK (gift_priority_hit IN (0, 1)),
                preserved_gift INTEGER NOT NULL DEFAULT 0 CHECK (preserved_gift IN (0, 1)),
                location TEXT NOT NULL CHECK (location IN ('main', 'serving', 'hold')),
                enqueued_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                served_at INTEGER,
                hold_at INTEGER,
                hold_seq INTEGER,
                restored_at INTEGER,
                restore_seq INTEGER,
                manual_top_seq INTEGER,
                manual_order INTEGER,
                CHECK (
                    (location = 'hold' AND hold_at IS NOT NULL AND hold_seq IS NOT NULL)
                    OR (location <> 'hold' AND hold_at IS NULL AND hold_seq IS NULL)
                ),
                CHECK ((restored_at IS NULL AND restore_seq IS NULL)
                    OR (restored_at IS NOT NULL AND restore_seq IS NOT NULL)),
                CHECK (location = 'main' OR
                    (restored_at IS NULL AND restore_seq IS NULL AND manual_top_seq IS NULL AND manual_order IS NULL)),
                CHECK (restore_seq IS NULL OR manual_top_seq IS NULL)
            )
        """)
        self.db.execute(f"INSERT INTO queue_entries ({cols}) SELECT {cols} FROM _queue_entries_old")
        self.db.execute("DROP TABLE _queue_entries_old")
        if has_seq_table and old_seq > 0:
            cur_seq_row = self.db.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='queue_entries'"
            ).fetchone()
            cur_seq = int(cur_seq_row["seq"]) if cur_seq_row and cur_seq_row["seq"] is not None else 0
            target_seq = max(old_seq, cur_seq)
            if cur_seq_row is None:
                self.db.execute(
                    "INSERT INTO sqlite_sequence (name, seq) VALUES ('queue_entries', ?)",
                    (target_seq,),
                )
            elif target_seq > cur_seq:
                self.db.execute(
                    "UPDATE sqlite_sequence SET seq=? WHERE name='queue_entries'",
                    (target_seq,),
                )
        self.db.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_single_serving "
            "ON queue_entries(location) WHERE location = 'serving'"
        )
        self.db.execute("CREATE INDEX IF NOT EXISTS idx_queue_location ON queue_entries(location)")
        self.db.execute("""
            CREATE TRIGGER IF NOT EXISTS trg_qe_ins AFTER INSERT ON queue_entries
            BEGIN
                INSERT INTO uid_versions(uid, version) VALUES (NEW.uid, 1)
                ON CONFLICT(uid) DO UPDATE SET version = version + 1;
            END
        """)
        self.db.execute("""
            CREATE TRIGGER IF NOT EXISTS trg_qe_del AFTER DELETE ON queue_entries
            BEGIN
                INSERT INTO uid_versions(uid, version) VALUES (OLD.uid, 1)
                ON CONFLICT(uid) DO UPDATE SET version = version + 1;
            END
        """)

    def _state(self):
        return self.db.execute("SELECT * FROM app_state WHERE id=1").fetchone()

    def _tick(self) -> tuple[int, int]:
        state = self._state()
        now = max(time.time_ns() // 1_000_000, state["last_time_ms"] + 1)
        seq = state["operation_seq"] + 1
        self.db.execute(
            "UPDATE app_state SET last_time_ms=?, operation_seq=? WHERE id=1", (now, seq)
        )
        return now, seq

    @staticmethod
    def _clean_text(text: str, limit: int) -> str:
        # 数据库存纯文本；HTML 前端必须使用文本插值，禁止 v-html/innerHTML。
        # 保留 ZWJ(U+200D) / ZWNJ(U+200C) 以免拆散复合 Emoji，其余 C 类控制字符全部剥除。
        text = "".join(
            c for c in text
            if not unicodedata.category(c).startswith("C") or c in "\u200c\u200d"
        )
        return " ".join(text.split())[:limit]

    def _note(self, text: str) -> str:
        return self._clean_text(text, self.note_limit)

    def _nickname(self, text: str, uid: str) -> str:
        cleaned = self._clean_text(text, 128)
        return cleaned if cleaned.strip("\u200c\u200d") else uid

    @staticmethod
    def _merge_guard(current: int, incoming: int) -> int:
        # B 站大航海等级：1=总督 > 2=提督 > 3=舰长 > 0=无；同周期内只升不降。
        if current not in (1, 2, 3):
            return incoming if incoming in (1, 2, 3) else 0
        if incoming not in (1, 2, 3):
            return current
        return min(current, incoming)

    @staticmethod
    def _resolve_action_guard(action: dict) -> int:
        gl = action.get("guard_level")
        if gl is not None:
            if type(gl) is not int or not 0 <= gl <= 3:
                raise QueueError("guard_level 必须为 0 至 3 的整数", 422)
            return gl
        return 3 if action.get("captain") else 0

    def _sc_note(self, text: str) -> str:
        cmd = parse_queue_command(text)
        if cmd is not None and cmd[0]:
            return self._note(cmd[1])
        return self._note(text)

    def _current_threshold(self, state=None) -> int:
        st = self._state() if state is None else state
        val = st["min_gift_price_milli"]
        return self.threshold if val is None else val

    @staticmethod
    def _parse_string_list(raw, *, max_items: int = 50, max_len: int = 64, case_insensitive: bool = True) -> list[str]:
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except Exception:
                raw = []
        if not isinstance(raw, list):
            return []
        result: list[str] = []
        seen: set[str] = set()
        for item in raw:
            if not isinstance(item, str):
                continue
            cleaned = item.strip()
            if not cleaned or len(cleaned) > max_len:
                continue
            key = cleaned.lower() if case_insensitive else cleaned
            if key not in seen:
                seen.add(key)
                result.append(cleaned)
            if len(result) >= max_items:
                break
        return result

    @classmethod
    def _parse_gift_names(cls, raw) -> list[str]:
        return cls._parse_string_list(raw, max_items=50, max_len=64, case_insensitive=True)

    @classmethod
    def _parse_uid_list(cls, raw) -> list[str]:
        return cls._parse_string_list(raw, max_items=100, max_len=128, case_insensitive=False)

    def _is_gift_name_priority_hit(self, state, event: Event) -> bool:
        if not state["gift_priority_enabled"] or not state["gift_name_enabled"] or event.kind != "gift":
            return False
        names = {n.lower() for n in self._parse_gift_names(state["priority_gift_names"])}
        if not names:
            return False
        gname = event.gift_name.strip().lower()
        bname = event.blind_gift_name.strip().lower()
        return (bool(gname) and gname in names) or (bool(bname) and bname in names)

    def _is_amount_priority_hit(self, state, amount_milli: int) -> bool:
        threshold = self._current_threshold(state)
        return (
            bool(state["gift_priority_enabled"])
            and bool(state["gift_amount_enabled"])
            and threshold > 0
            and amount_milli > 0
            and amount_milli >= threshold
        )

    def _meets_queue_requirement(self, event: Event, effective_guard: int | None = None) -> bool:
        state = self._state()
        gl = event.guard_level if effective_guard is None else effective_guard
        if state["require_guard"] and gl <= 0:
            return False
        if gl > 0:
            return True
        if state["require_medal"]:
            if not (event.fans_medal_level > 0 or event.fans_medal_wearing):
                return False
            if state["require_medal_wearing"] and not event.fans_medal_wearing:
                return False
            min_lv = state["require_medal_level"]
            if min_lv > 0 and event.fans_medal_level < min_lv:
                return False
        elif state["require_medal_wearing"]:
            if not event.fans_medal_wearing:
                return False
        return True

    def _now_ms(self) -> int:
        return max(time.time_ns() // 1_000_000, self._state()["last_time_ms"])

    def _active_manual_guard(self, uid: str, now: int | None = None):
        row = self.db.execute("SELECT * FROM manual_guards WHERE uid=?", (uid,)).fetchone()
        if row is None:
            return None
        cur = self._now_ms() if now is None else now
        if row["expires_at"] is not None and row["expires_at"] <= cur:
            return None
        return row

    def _set_manual_guard(self, uid: str, guard_level: int, now: int) -> None:
        if guard_level in (1, 2, 3):
            duration = MANUAL_GUARD_DURATION_MS[guard_level]
            expires_at = None if duration is None else now + duration
            self.db.execute("""
                INSERT INTO manual_guards (uid, guard_level, expires_at, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(uid) DO UPDATE SET
                    guard_level=excluded.guard_level,
                    expires_at=excluded.expires_at,
                    updated_at=excluded.updated_at
            """, (uid, guard_level, expires_at, now))
        else:
            self.db.execute("DELETE FROM manual_guards WHERE uid=?", (uid,))

    def _migrate_whitespace_uids(self) -> bool:
        """一次性规范化历史库中含首尾空白的 UID，并安全合并冲突行（幂等）。"""
        changed = False

        # 1) 规范化并合并 pending_payments 中含首尾空白的 UID
        pending_rows = self.db.execute("SELECT * FROM pending_payments").fetchall()
        dirty_pending_clean = {r["uid"].strip() for r in pending_rows if r["uid"] != r["uid"].strip()}
        for clean_uid in sorted(dirty_pending_clean):
            group = [r for r in pending_rows if r["uid"].strip() == clean_uid]
            for r in group:
                self.db.execute("DELETE FROM pending_payments WHERE uid=?", (r["uid"],))
            changed = True
            if not clean_uid:
                log.warning("启动迁移：丢弃纯空白 UID 的历史礼物缓冲（%d 条）", len(group))
                continue
            latest = max(group, key=lambda r: (r["updated_at"], r["first_event_at"], r["uid"]))
            total = min(MAX_MILLI, sum(r["raw_amount_milli"] for r in group))
            guard_pending = 0
            for r in group:
                row_gl = r["guard_level_pending"] or (3 if r["captain_pending"] else 0)
                guard_pending = self._merge_guard(guard_pending, row_gl)
            captain_pending = int(any(r["captain_pending"] for r in group))
            priority_hit = int(any(r["gift_priority_hit"] for r in group))
            note_pending = next((r["note_pending"] for r in group if r["note_pending"]), "")
            first_at = min(r["first_event_at"] for r in group)
            updated_at = max(r["updated_at"] for r in group)
            self.db.execute("""
                INSERT INTO pending_payments
                    (uid,nickname,raw_amount_milli,captain_pending,guard_level_pending,
                     gift_priority_hit,note_pending,first_event_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?)
            """, (clean_uid, self._nickname(latest["nickname"], clean_uid),
                  total, captain_pending, guard_pending, priority_hit,
                  note_pending, first_at, updated_at))
            if len(group) > 1:
                log.warning("启动迁移：合并 pending_payments 冲突 UID=%r（%d 条，累计 %d milli）",
                            clean_uid, len(group), total)

        # 2) 规范化并合并 queue_entries 中含首尾空白的 UID（同时吸收同名滞留 pending_payments）
        entry_rows = self.db.execute("SELECT * FROM queue_entries").fetchall()
        dirty_entry_clean = {r["uid"].strip() for r in entry_rows if r["uid"] != r["uid"].strip()}
        entry_clean_uids = {r["uid"].strip() for r in entry_rows if r["uid"].strip()}
        pending_clean_uids = {
            r["uid"] for r in self.db.execute("SELECT uid FROM pending_payments")
        }
        target_clean_uids = dirty_entry_clean | (entry_clean_uids & pending_clean_uids)
        for clean_uid in sorted(target_clean_uids):
            group = [r for r in entry_rows if r["uid"].strip() == clean_uid]
            changed = True
            if not clean_uid:
                for r in group:
                    self.db.execute("DELETE FROM queue_entries WHERE id=?", (r["id"],))
                log.warning("启动迁移：移除纯空白 UID 的历史队列行（%d 条）", len(group))
                continue
            # 优先保留服务位，其次保留最早入队的一条
            group.sort(key=lambda r: (0 if r["location"] == "serving" else 1, r["enqueued_at"], r["id"]))
            winner, losers = group[0], group[1:]
            total = min(MAX_MILLI, sum(r["raw_amount_milli"] for r in group))
            guard_level = 0
            for r in group:
                row_gl = r["guard_level"] or (3 if r["tier"] == "captain" else 0)
                guard_level = self._merge_guard(guard_level, row_gl)
            has_gift = any(r["tier"] == "gift" for r in group)
            gift_priority_hit = int(any(r["gift_priority_hit"] for r in group))
            note = next((r["note"] for r in group if r["note"]), "")
            nick_candidates = [
                self._clean_text(r["nickname"], 128) for r in group
                if self._clean_text(r["nickname"], 128).strip("\u200c\u200d")
                and r["nickname"].strip() != r["uid"].strip()
            ]
            nickname = nick_candidates[0] if nick_candidates else self._nickname(winner["nickname"], clean_uid)
            enqueued_at = min(r["enqueued_at"] for r in group)
            updated_at = max(r["updated_at"] for r in group)

            # 若同名 clean_uid 同时滞留在 pending_payments 中，一并吸收以免后续 _drain_pending 撞 UNIQUE
            pending = self._pending(clean_uid)
            if pending is not None:
                total = min(MAX_MILLI, total + pending["raw_amount_milli"])
                p_gl = pending["guard_level_pending"] or (3 if pending["captain_pending"] else 0)
                guard_level = self._merge_guard(guard_level, p_gl)
                gift_priority_hit = int(bool(gift_priority_hit) or bool(pending["gift_priority_hit"]))
                if not note and pending["note_pending"]:
                    note = self._note(pending["note_pending"])
                updated_at = max(updated_at, pending["updated_at"])
                self.db.execute("DELETE FROM pending_payments WHERE uid=?", (clean_uid,))

            st_now = self._state()
            tier = "captain" if guard_level > 0 else (
                "gift" if (has_gift or bool(gift_priority_hit) or self._is_amount_priority_hit(st_now, total)) else "free"
            )
            for loser in losers:
                self.db.execute("DELETE FROM queue_entries WHERE id=?", (loser["id"],))
            self.db.execute("""
                UPDATE queue_entries
                SET uid=?, nickname=?, note=?, tier=?, guard_level=?, raw_amount_milli=?,
                    gift_priority_hit=?, enqueued_at=?, updated_at=?
                WHERE id=?
            """, (clean_uid, nickname, note, tier, guard_level, total,
                  gift_priority_hit, enqueued_at, updated_at, winner["id"]))
            if losers or pending is not None:
                log.warning(
                    "启动迁移：规范化并合并冲突 UID=%r（保留 id=%d，移除 %d 条，吸收缓冲=%s，累计 %d milli）",
                    clean_uid, winner["id"], len(losers), pending is not None, total,
                )

        return changed

    def _entry(self, uid: str):
        return self.db.execute("SELECT * FROM queue_entries WHERE uid=?", (uid,)).fetchone()

    def _pending(self, uid: str):
        return self.db.execute("SELECT * FROM pending_payments WHERE uid=?", (uid,)).fetchone()

    def _cycle(self, uid: str, cycle_id: int):
        entry = self._entry(uid)
        if entry is None or entry["id"] != cycle_id:
            raise QueueError("排队周期已变化，请刷新后重试")
        return entry

    def _effective(self, entry, state=None) -> int:
        amount = entry["raw_amount_milli"]
        if entry["gift_priority_hit"]:
            return amount
        threshold = self._current_threshold(state)
        return amount if (threshold > 0 and amount > 0 and amount >= threshold) else 0

    def _recompute_gift_tiers(self, state=None):
        """按当前礼物规则重算非保留区非舰长队列条目的 tier（仅保留从保留区恢复时已持有的礼物身份，并允许恢复后的普通用户在新门槛下升级）。"""
        st = self._state() if state is None else state
        threshold = self._current_threshold(st)
        self.db.execute("""
            UPDATE queue_entries SET tier =
                CASE WHEN preserved_gift = 1
                          OR gift_priority_hit = 1
                          OR (? = 1 AND ? = 1 AND ? > 0 AND raw_amount_milli > 0 AND raw_amount_milli >= ?)
                     THEN 'gift' ELSE 'free' END
            WHERE location <> 'hold' AND tier <> 'captain'
        """, (
            int(bool(st["gift_priority_enabled"])),
            int(bool(st["gift_amount_enabled"])),
            threshold,
            threshold,
        ))

    def _sort_key(self, entry, state=None):
        manual_order = entry.get("manual_order") if isinstance(entry, dict) else entry["manual_order"]
        if manual_order is not None:
            return (0, manual_order)
        if entry["restore_seq"] is not None:
            return (1, entry["restore_seq"])
        if entry["manual_top_seq"] is not None:
            return (2, -entry["manual_top_seq"])
        st = self._state() if state is None else state
        guard_on = bool(st["guard_priority_enabled"])
        gift_on = bool(st["gift_priority_enabled"])
        order = st["priority_order"]
        eff = self._effective(entry, st)
        is_guard = entry["tier"] == "captain"
        is_active_gift = gift_on and (
            bool(entry["gift_priority_hit"])
            or self._is_amount_priority_hit(st, entry["raw_amount_milli"])
        )
        is_gift_tier = gift_on and (is_active_gift or entry["tier"] == "gift")
        gl = entry["guard_level"] if entry["guard_level"] in (1, 2, 3) else 3
        if guard_on and gift_on and order == "gift_first":
            if is_active_gift:
                return (3, -eff, entry["enqueued_at"], entry["id"])
            if is_guard:
                return (3 + gl, -eff, entry["enqueued_at"], entry["id"])
            if is_gift_tier:
                return (6.5, -eff, entry["enqueued_at"], entry["id"])
            return (7, 0, entry["enqueued_at"], entry["id"])
        if guard_on and is_guard:
            return (2 + gl, -eff, entry["enqueued_at"], entry["id"])
        if is_gift_tier:
            return (6, -eff, entry["enqueued_at"], entry["id"])
        return (7, 0, entry["enqueued_at"], entry["id"])

    def _insert(self, uid: str, nickname: str, note: str = "", captain: bool = False,
                amount_milli: int = 0, guard_level: int = 0):
        uid = uid.strip()
        if not uid:
            raise QueueError("UID 不能为空", 422)
        pending = self._pending(uid)
        amount = amount_milli + (pending["raw_amount_milli"] if pending else 0)
        if amount > MAX_MILLI:
            raise QueueError("累计金额超出范围", 422)
        now, _ = self._tick()
        incoming_gl = guard_level if guard_level in (1, 2, 3) else (3 if captain else 0)
        pending_gl = (
            (pending["guard_level_pending"] or (3 if pending["captain_pending"] else 0))
            if pending else 0
        )
        manual = self._active_manual_guard(uid, now)
        manual_gl = manual["guard_level"] if manual else 0
        final_gl = self._merge_guard(self._merge_guard(incoming_gl, pending_gl), manual_gl)
        state = self._state()
        priority_hit = int(bool(pending["gift_priority_hit"]) if pending else False)
        gift_ok = bool(priority_hit) or self._is_amount_priority_hit(state, amount)
        tier = "captain" if final_gl > 0 else ("gift" if gift_ok else "free")
        final_note = self._note(note) or (
            self._note(pending["note_pending"]) if pending and pending["note_pending"] else ""
        )
        self.db.execute("""
            INSERT INTO queue_entries
                (uid,nickname,note,tier,guard_level,raw_amount_milli,gift_priority_hit,location,enqueued_at,updated_at)
            VALUES (?,?,?,?,?,?,?,'main',?,?)
        """, (uid, self._nickname(nickname, uid), final_note, tier, final_gl, amount, priority_hit, now, now))
        self.db.execute("DELETE FROM pending_payments WHERE uid=?", (uid,))

    def _drain_pending(self):
        state = self._state()
        gp = int(bool(state["gift_priority_enabled"]))
        ga = int(bool(state["gift_amount_enabled"]))
        threshold = self._current_threshold(state)
        rows = self.db.execute("""
            SELECT * FROM pending_payments
            WHERE captain_pending=1
               OR (?=1 AND (gift_priority_hit=1 OR (?=1 AND ?>0 AND raw_amount_milli>0 AND raw_amount_milli>=?)))
            ORDER BY first_event_at, uid
        """, (gp, ga, threshold, threshold)).fetchall()
        for row in rows:
            self._insert(row["uid"], row["nickname"])
        return bool(rows)

    def _apply_event(self, event: Event, command, is_cancel: bool = False, mod_command=None):
        if event.kind == "danmaku" and mod_command is not None:
            st = self._state()
            if not st["dm_control_enabled"]:
                return False
            allowed_uids = set(self._parse_uid_list(st["dm_control_uids"]))
            if not event.is_moderator and event.uid not in allowed_uids:
                return False
            return self._apply_mod_command(event, mod_command[0], mod_command[1])
        entry = self._entry(event.uid)
        if event.kind == "danmaku":
            if is_cancel:
                # 允许观众自主退出等待区与保留区；服务位锁定不可自助退队；暂停期间也允许退队。
                if entry is None or entry["location"] == "serving":
                    return False
                self.db.execute("DELETE FROM queue_entries WHERE id=?", (entry["id"],))
                return True
            has_note, note = command
            manual = self._active_manual_guard(event.uid)
            effective_gl = self._merge_guard(event.guard_level, manual["guard_level"] if manual else 0)
            if entry:
                note = self._note(note) if has_note else entry["note"]
                guard_level = self._merge_guard(entry["guard_level"], effective_gl)
                tier = "captain" if guard_level > 0 else entry["tier"]
                if note == entry["note"] and tier == entry["tier"] and guard_level == entry["guard_level"]:
                    return False
                now, _ = self._tick()
                self.db.execute(
                    "UPDATE queue_entries SET note=?,tier=?,guard_level=?,updated_at=? WHERE id=?",
                    (note, tier, guard_level, now, entry["id"]),
                )
            elif self._state()["accepting"]:
                if not self._meets_queue_requirement(event, effective_guard=effective_gl):
                    log.debug("排队条件未满足（uid=%s，条件=%s）",
                              event.uid, self._state()["queue_requirement"])
                    return False
                self._insert(event.uid, event.nickname, note, effective_gl > 0,
                             guard_level=effective_gl)
            else:
                return False
            return True

        now, _ = self._tick()
        state = self._state()
        manual = self._active_manual_guard(event.uid, now)
        incoming_gl = (
            event.guard_level if event.guard_level in (1, 2, 3)
            else (3 if event.kind == "guard" else 0)
        )
        incoming_gl = self._merge_guard(incoming_gl, manual["guard_level"] if manual else 0)
        sc_note = self._sc_note(event.text) if event.kind == "super_chat" else ""
        event_amount = (
            event.blind_output_milli
            if (event.kind == "gift" and event.blind_output_milli is not None and state["blind_box_mode"] == "output")
            else event.amount_milli
        )
        name_hit = self._is_gift_name_priority_hit(state, event)
        if entry:
            amount = entry["raw_amount_milli"] + event_amount
            if amount > MAX_MILLI:
                raise QueueError("累计金额超出范围", 422)
            # 只升级；保留区历史付费用户在本周期继续保有其身份。
            guard_level = self._merge_guard(entry["guard_level"], incoming_gl)
            priority_hit = int(bool(entry["gift_priority_hit"]) or name_hit)
            tier = entry["tier"]
            if guard_level > 0:
                tier = "captain"
            elif tier == "free" and (priority_hit or self._is_amount_priority_hit(state, amount)):
                tier = "gift"
            note = entry["note"] or sc_note
            self.db.execute("""
                UPDATE queue_entries
                SET raw_amount_milli=?,tier=?,guard_level=?,gift_priority_hit=?,note=?,updated_at=?
                WHERE id=?
            """, (amount, tier, guard_level, priority_hit, note, now, entry["id"]))
        else:
            pending = self._pending(event.uid)
            amount = (pending["raw_amount_milli"] if pending else 0) + event_amount
            if amount > MAX_MILLI:
                raise QueueError("累计金额超出范围", 422)
            prev_gl = (
                (pending["guard_level_pending"] or (3 if pending["captain_pending"] else 0))
                if pending else 0
            )
            prev_captain_trigger = bool(pending["captain_pending"]) if pending else False
            # 仅“新上舰/续费”事件本身直接触发自动入队；老舰长/手动大航海送未达标小礼物仅累计缓冲与定级。
            captain_trigger = prev_captain_trigger or (event.kind == "guard")
            guard_pending = self._merge_guard(prev_gl, incoming_gl)
            priority_hit = int((bool(pending["gift_priority_hit"]) if pending else False) or name_hit)
            note_pending = (
                pending["note_pending"] if pending and pending["note_pending"] else sc_note
            )
            self.db.execute("""
                INSERT INTO pending_payments
                    (uid,nickname,raw_amount_milli,captain_pending,guard_level_pending,
                     gift_priority_hit,note_pending,first_event_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?)
                ON CONFLICT(uid) DO UPDATE SET
                    nickname=excluded.nickname,raw_amount_milli=excluded.raw_amount_milli,
                    captain_pending=excluded.captain_pending,
                    guard_level_pending=excluded.guard_level_pending,
                    gift_priority_hit=excluded.gift_priority_hit,
                    note_pending=excluded.note_pending,updated_at=excluded.updated_at
            """, (event.uid, self._nickname(event.nickname, event.uid), amount,
                  int(captain_trigger), guard_pending, priority_hit, note_pending, now, now))
            if state["accepting"] and (
                captain_trigger or priority_hit or self._is_amount_priority_hit(state, amount)
            ):
                self._insert(event.uid, event.nickname)
        return True

    def _promote(self):
        if self.db.execute("SELECT 1 FROM queue_entries WHERE location='serving'").fetchone():
            raise QueueError("服务位尚未清空")
        rows = self.db.execute("SELECT * FROM queue_entries WHERE location='main'").fetchall()
        if rows:
            state = self._state()
            head = min(rows, key=lambda r: self._sort_key(r, state))
            now, _ = self._tick()
            self.db.execute("""
                UPDATE queue_entries SET location='serving',served_at=?,restored_at=NULL,
                    restore_seq=NULL,manual_top_seq=NULL,manual_order=NULL,updated_at=? WHERE id=?
            """, (now, now, head["id"]))
            return True
        return False

    def _next_serving(self) -> tuple[bool, sqlite3.Row | None]:
        """结束当前服务位（若有）并按当前排序推进下一位。"""
        current = self.db.execute(
            "SELECT * FROM queue_entries WHERE location='serving'"
        ).fetchone()
        if current:
            self.db.execute("DELETE FROM queue_entries WHERE id=?", (current["id"],))
        promoted = self._promote()
        return (bool(current) or promoted), current

    def _apply_entry_op(self, kind: str, entry) -> None:
        now, seq = self._tick()
        if kind == "delete":
            if entry["location"] == "serving":
                raise QueueError("服务位请使用完成或暂离操作")
            self.db.execute("DELETE FROM queue_entries WHERE id=?", (entry["id"],))
        elif kind == "top":
            if entry["location"] != "main":
                raise QueueError("只能置顶等待用户")
            if entry["restore_seq"] is not None and entry["manual_order"] is None:
                raise QueueError("该用户已在恢复优先区，保留恢复顺序")
            if entry["manual_order"] is not None:
                min_row = self.db.execute(
                    "SELECT MIN(manual_order) AS min_order FROM queue_entries "
                    "WHERE location='main' AND manual_order IS NOT NULL"
                ).fetchone()
                min_order = min_row["min_order"] if min_row else None
                if min_order is not None and entry["manual_order"] <= min_order:
                    raise QueueError("该用户已在固定顺位首位，无需重复置顶")
                st = self._state()
                main_rows = sorted(
                    self.db.execute("SELECT * FROM queue_entries WHERE location='main'").fetchall(),
                    key=lambda r: self._sort_key(r, st),
                )
                pinned = [
                    r for r in main_rows
                    if r["manual_order"] is not None and r["id"] != entry["id"]
                ]
                for rank, row in enumerate([entry, *pinned], start=1):
                    if row["manual_order"] != rank or row["id"] == entry["id"]:
                        self.db.execute(
                            "UPDATE queue_entries SET manual_order=?,updated_at=? WHERE id=?",
                            (rank, now, row["id"]),
                        )
                return
            self.db.execute(
                "UPDATE queue_entries SET manual_top_seq=?,updated_at=? WHERE id=?",
                (seq, now, entry["id"]),
            )
        elif kind == "untop":
            if entry["location"] != "main":
                raise QueueError("只能取消等待中用户的置顶或固定")
            if entry["manual_order"] is None and entry["manual_top_seq"] is None:
                raise QueueError("该用户当前未手动置顶或固定顺序")
            self.db.execute(
                "UPDATE queue_entries SET manual_order=NULL,manual_top_seq=NULL,updated_at=? WHERE id=?",
                (now, entry["id"]),
            )
        elif kind == "hold":
            st = self._state()
            if entry["location"] not in ("main", "serving"):
                raise QueueError("只能将服务或等待中的用户移入保留区")
            if not st["allow_free_hold"] and entry["tier"] == "free":
                raise QueueError("只能将服务或等待中的付费用户移入保留区")
            self.db.execute("""
                UPDATE queue_entries SET location='hold',served_at=NULL,hold_at=?,hold_seq=?,
                    restored_at=NULL,restore_seq=NULL,manual_top_seq=NULL,manual_order=NULL,preserved_gift=0,updated_at=?
                WHERE id=?
            """, (now, seq, now, entry["id"]))
            if entry["location"] == "serving":
                self._promote()
        elif kind == "restore":
            if entry["location"] != "hold":
                raise QueueError("该用户不在保留区")
            self.db.execute("""
                UPDATE queue_entries SET location='main',hold_at=NULL,hold_seq=NULL,
                    restored_at=?,restore_seq=?,manual_top_seq=NULL,preserved_gift=?,updated_at=? WHERE id=?
            """, (now, seq, int(entry["tier"] == "gift"), now, entry["id"]))
        else:
            raise QueueError("未知管理操作", 422)

    @staticmethod
    def _parse_pos(text: str) -> int | None:
        if not text.isdecimal():
            return None
        try:
            return int(text)
        except ValueError:
            return None

    def _resolve_mod_target(self, op: str, arg: str):
        rows = self.db.execute("SELECT * FROM queue_entries").fetchall()
        state = self._state()
        serving = next((r for r in rows if r["location"] == "serving"), None)
        main_rows = sorted((r for r in rows if r["location"] == "main"), key=lambda r: self._sort_key(r, state))
        hold_rows = sorted(
            (r for r in rows if r["location"] == "hold"),
            key=lambda r: (r["hold_at"], r["hold_seq"], r["id"]),
        )
        target_str = arg.strip()
        if op == "hold":
            if not target_str:
                return serving, ("" if serving is not None else "当前服务位为空")
            pos = self._parse_pos(target_str)
            if pos is not None:
                if pos == 1 and serving is not None:
                    return serving, ""
                idx = pos - (2 if serving is not None else 1)
                row = main_rows[idx] if 0 <= idx < len(main_rows) else None
                return row, ("" if row is not None else "未找到该编号对应的用户")
            pool = ([serving] if serving else []) + main_rows
        elif op == "restore":
            if not target_str:
                return None, "请指定保留区编号或完整昵称"
            num_text = target_str[1:] if target_str.startswith("保") else target_str
            num = self._parse_pos(num_text)
            if num is not None:
                idx = num - 1
                row = hold_rows[idx] if 0 <= idx < len(hold_rows) else None
                return row, ("" if row is not None else "保留区未找到该编号对应的用户")
            pool = hold_rows
        elif op == "top":
            if not target_str:
                return None, "请指定等待区编号或完整昵称"
            pos = self._parse_pos(target_str)
            if pos is not None:
                idx = pos - (2 if serving is not None else 1)
                row = main_rows[idx] if 0 <= idx < len(main_rows) else None
                return row, ("" if row is not None else "未找到该编号对应的等待用户")
            pool = main_rows
        elif op == "delete":
            if not target_str:
                return None, "请指定编号或完整昵称"
            if target_str.startswith("保"):
                hold_num = self._parse_pos(target_str[1:])
                if hold_num is not None:
                    idx = hold_num - 1
                    row = hold_rows[idx] if 0 <= idx < len(hold_rows) else None
                    return row, ("" if row is not None else "保留区未找到该编号对应的用户")
            pos = self._parse_pos(target_str)
            if pos is not None:
                idx = pos - (2 if serving is not None else 1)
                row = main_rows[idx] if 0 <= idx < len(main_rows) else None
                return row, ("" if row is not None else "未找到该编号对应的用户")
            pool = main_rows + hold_rows
        else:
            return None, "不支持的弹幕管理指令"
        key = target_str.lower()
        exact = [r for r in pool if (r["nickname"] or "").strip().lower() == key]
        if len(exact) == 1:
            return exact[0], ""
        if len(exact) > 1:
            return None, "存在多个同名用户，请改用编号操作"
        return None, "未找到该昵称对应的用户"

    def _apply_mod_command(self, event: Event, op: str, arg: str) -> bool:
        now, mod_seq = self._tick()
        actor = self._nickname(event.nickname, event.uid)
        raw_cmd = event.text.strip()[:24]
        before = self._undo_state()

        def fail(reason: str) -> bool:
            self._last_mod_action = {
                "text": f"房管 {actor} 弹幕「{raw_cmd}」未执行：{reason}",
                "ok": False,
                "at": now,
                "seq": mod_seq,
            }
            return False

        def succeed(text: str) -> bool:
            self._remember_undo(f"mod:{op}", before)
            self._last_mod_action = {
                "text": text,
                "ok": True,
                "at": now,
                "seq": mod_seq,
            }
            return True

        try:
            if op == "next":
                changed, _ = self._next_serving()
                if not changed:
                    return fail("当前没有可叫号或正在服务的用户")
                return succeed(f"房管 {actor} 弹幕执行：下一位")
            if op in ("pause", "resume"):
                val = 0 if op == "pause" else 1
                changed = val != self._state()["accepting"]
                self.db.execute("UPDATE app_state SET accepting=? WHERE id=1", (val,))
                if val:
                    changed = self._drain_pending() or changed
                if not changed:
                    return fail("当前已处于暂停状态" if val == 0 else "当前已处于接收排队状态")
                label = "暂停排队" if op == "pause" else "恢复排队"
                return succeed(f"房管 {actor} 弹幕执行：{label}")
            target, reason = self._resolve_mod_target(op, arg)
            if target is None:
                return fail(reason)
            self._apply_entry_op(op, target)
            op_label = {"hold": "过号保留", "restore": "恢复优先", "top": "置顶", "delete": "移除"}[op]
            return succeed(f"房管 {actor} 弹幕执行：{op_label}「{target['nickname']}」")
        except QueueError as exc:
            return fail(str(exc))

    def _apply_action(self, action: dict):
        kind = action["action"]
        if kind == "undo":
            return self._undo()
        if kind == "display":
            state = self._state()
            int_fields = (
                ("overlay_font_size", 12, 48, True),
                ("overlay_name_font_size", 14, 60, False),
                ("overlay_badge_font_size", 10, 40, False),
                ("overlay_stats_font_size", 12, 48, False),
                ("overlay_announcement_font_size", 12, 60, False),
                ("overlay_ui_scale", 50, 150, False),
                ("overlay_visible_count", 1, 50, True),
                ("overlay_scroll_speed", 0, 200, True),
                ("overlay_hold_visible_count", 1, 50, False),
                ("overlay_opacity", 30, 100, False),
            )
            values = {}
            for name, low, high, required in int_fields:
                value = action.get(name)
                if value is None and not required:
                    value = state[name]
                if type(value) is not int or not low <= value <= high:
                    raise QueueError(f"{name} 必须为 {low} 至 {high} 的整数", 422)
                values[name] = value
            theme = action.get("overlay_theme")
            if theme is None:
                theme = state["overlay_theme"]
            if theme not in ("starlight", "glass", "cyber", "gold"):
                raise QueueError("overlay_theme 必须是有效的主题名称", 422)
            values["overlay_theme"] = theme
            scroll_mode = action.get("overlay_announcement_scroll")
            if scroll_mode is None:
                scroll_mode = state["overlay_announcement_scroll"]
            if scroll_mode not in ("auto", "always", "off"):
                raise QueueError("overlay_announcement_scroll 只能为 auto、always 或 off", 422)
            values["overlay_announcement_scroll"] = scroll_mode
            for bool_name in ("overlay_show_stats", "overlay_show_badge", "overlay_show_note_prefix"):
                bval = action.get(bool_name)
                if bval is None:
                    values[bool_name] = state[bool_name]
                elif type(bval) is not bool:
                    raise QueueError(f"{bool_name} 必须为布尔值", 422)
                else:
                    values[bool_name] = int(bval)
            changed = any(state[name] != val for name, val in values.items())
            if changed:
                self.db.execute("""UPDATE app_state SET overlay_font_size=?,
                    overlay_name_font_size=?, overlay_badge_font_size=?, overlay_stats_font_size=?,
                    overlay_announcement_font_size=?, overlay_announcement_scroll=?,
                    overlay_show_stats=?, overlay_show_badge=?, overlay_show_note_prefix=?,
                    overlay_ui_scale=?,
                    overlay_visible_count=?,overlay_hold_visible_count=?,overlay_scroll_speed=?,
                    overlay_theme=?,overlay_opacity=? WHERE id=1""",
                    (values["overlay_font_size"], values["overlay_name_font_size"],
                     values["overlay_badge_font_size"], values["overlay_stats_font_size"],
                     values["overlay_announcement_font_size"], values["overlay_announcement_scroll"],
                     values["overlay_show_stats"], values["overlay_show_badge"],
                     values["overlay_show_note_prefix"], values["overlay_ui_scale"],
                     values["overlay_visible_count"],
                     values["overlay_hold_visible_count"], values["overlay_scroll_speed"],
                     values["overlay_theme"], values["overlay_opacity"]))
            return changed
        if kind in ("add", "set_payment"):
            try:
                amount = yuan_to_milli(action.get("amount", "0"))
            except ValueError as exc:
                raise QueueError(str(exc), 422) from exc
        if kind == "announcement":
            state = self._state()
            text = self._clean_text(action["announcement"], 200)
            ann_size = action.get("overlay_announcement_font_size")
            if ann_size is None:
                ann_size = state["overlay_announcement_font_size"]
            elif type(ann_size) is not int or not 12 <= ann_size <= 60:
                raise QueueError("overlay_announcement_font_size 必须为 12 至 60 的整数", 422)
            ann_scroll = action.get("overlay_announcement_scroll")
            if ann_scroll is None:
                ann_scroll = state["overlay_announcement_scroll"]
            elif ann_scroll not in ("auto", "always", "off"):
                raise QueueError("overlay_announcement_scroll 只能为 auto、always 或 off", 422)
            changed = (
                text != state["announcement"]
                or ann_size != state["overlay_announcement_font_size"]
                or ann_scroll != state["overlay_announcement_scroll"]
            )
            if changed:
                self.db.execute(
                    "UPDATE app_state SET announcement=?, overlay_announcement_font_size=?, "
                    "overlay_announcement_scroll=? WHERE id=1",
                    (text, ann_size, ann_scroll),
                )
            return changed
        if kind == "hold_title":
            title = self._clean_text(action.get("hold_title", ""), 20) or DEFAULT_HOLD_TITLE
            changed = title != self._state()["hold_title"]
            if changed:
                self.db.execute("UPDATE app_state SET hold_title=? WHERE id=1", (title,))
            return changed
        if kind == "add":
            uid = action["uid"].strip()
            if not uid:
                raise QueueError("此操作需要 UID", 422)
            if self._entry(uid):
                raise QueueError("该用户已在队列中")
            gl = self._resolve_action_guard(action)
            if gl in (1, 2, 3):
                now_mg, _ = self._tick()
                self._set_manual_guard(uid, gl, now_mg)
            self._insert(uid, action["nickname"], action["note"], gl > 0, amount, guard_level=gl)
            return True
        if kind == "accepting":
            value = int(action["accepting"])
            changed = value != self._state()["accepting"]
            self.db.execute("UPDATE app_state SET accepting=? WHERE id=1", (value,))
            if value:
                changed = self._drain_pending() or changed
            return changed
        if kind == "queue_requirement":
            req = action.get("queue_requirement")
            if req not in ("all", "medal", "medal_wearing", "guard"):
                raise QueueError("queue_requirement 必须是有效的排队条件", 422)
            rm = 1 if req in ("medal", "medal_wearing") else 0
            rmw = 1 if req == "medal_wearing" else 0
            rg = 1 if req == "guard" else 0
            st = self._state()
            changed = (
                req != st["queue_requirement"] or rm != st["require_medal"]
                or rmw != st["require_medal_wearing"] or rg != st["require_guard"]
                or st["require_medal_level"] != 0
            )
            if changed:
                self.db.execute("""
                    UPDATE app_state SET queue_requirement=?, require_medal=?,
                        require_medal_wearing=?, require_medal_level=0, require_guard=?
                    WHERE id=1
                """, (req, rm, rmw, rg))
            return changed
        if kind == "rules":
            st = self._state()
            rf = int(bool(st["require_follow"] if action.get("require_follow") is None else action["require_follow"]))
            rm = int(bool(st["require_medal"] if action.get("require_medal") is None else action["require_medal"]))
            rmw = int(bool(st["require_medal_wearing"] if action.get("require_medal_wearing") is None else action["require_medal_wearing"]))
            rml = st["require_medal_level"] if action.get("require_medal_level") is None else action["require_medal_level"]
            if type(rml) is not int or not 0 <= rml <= 200:
                raise QueueError("灯牌最低等级必须为 0 至 200 的整数", 422)
            if not rm:
                rmw = 0
                rml = 0
            rg = int(bool(st["require_guard"] if action.get("require_guard") is None else action["require_guard"]))
            gupe = int(bool(st["guard_priority_enabled"] if action.get("guard_priority_enabled") is None else action["guard_priority_enabled"]))
            gpe = int(bool(st["gift_priority_enabled"] if action.get("gift_priority_enabled") is None else action["gift_priority_enabled"]))
            porder = st["priority_order"] if action.get("priority_order") is None else action["priority_order"]
            if porder not in ("guard_first", "gift_first"):
                raise QueueError("priority_order 只能为 guard_first 或 gift_first", 422)
            gae = int(bool(st["gift_amount_enabled"] if action.get("gift_amount_enabled") is None else action["gift_amount_enabled"]))
            gne = int(bool(st["gift_name_enabled"] if action.get("gift_name_enabled") is None else action["gift_name_enabled"]))
            if action.get("min_gift_price") is not None:
                try:
                    new_threshold = yuan_to_milli(action["min_gift_price"])
                except ValueError as exc:
                    raise QueueError(str(exc), 422) from exc
                if new_threshold <= 0:
                    raise QueueError("礼物插队门槛必须大于 0 元", 422)
            else:
                new_threshold = st["min_gift_price_milli"]
            if action.get("priority_gift_names") is not None:
                parsed_names = self._parse_gift_names(action["priority_gift_names"])
                names_json = json.dumps(parsed_names, ensure_ascii=False)
            else:
                names_json = st["priority_gift_names"]
            bbm = st["blind_box_mode"] if action.get("blind_box_mode") is None else action["blind_box_mode"]
            if bbm not in ("cost", "output"):
                raise QueueError("blind_box_mode 只能为 cost 或 output", 422)
            afh = int(bool(st["allow_free_hold"] if action.get("allow_free_hold") is None else action["allow_free_hold"]))
            dm_en = int(bool(st["dm_control_enabled"] if action.get("dm_control_enabled") is None else action["dm_control_enabled"]))
            if action.get("dm_control_uids") is not None:
                dm_uids_json = json.dumps(self._parse_uid_list(action["dm_control_uids"]), ensure_ascii=False)
            else:
                dm_uids_json = st["dm_control_uids"]
            derived_req = "guard" if rg else ("medal_wearing" if rmw else ("medal" if rm else "all"))
            updates = {
                "queue_requirement": derived_req,
                "require_follow": rf,
                "require_medal": rm,
                "require_medal_wearing": rmw,
                "require_medal_level": rml,
                "require_guard": rg,
                "guard_priority_enabled": gupe,
                "gift_priority_enabled": gpe,
                "priority_order": porder,
                "gift_amount_enabled": gae,
                "min_gift_price_milli": new_threshold,
                "gift_name_enabled": gne,
                "priority_gift_names": names_json,
                "blind_box_mode": bbm,
                "allow_free_hold": afh,
                "dm_control_enabled": dm_en,
                "dm_control_uids": dm_uids_json,
            }
            changed = any(st[k] != v for k, v in updates.items())
            if changed:
                self.db.execute("""
                    UPDATE app_state SET
                        queue_requirement=?, require_follow=?, require_medal=?,
                        require_medal_wearing=?, require_medal_level=?, require_guard=?,
                        guard_priority_enabled=?, gift_priority_enabled=?, priority_order=?,
                        gift_amount_enabled=?, min_gift_price_milli=?,
                        gift_name_enabled=?, priority_gift_names=?, blind_box_mode=?,
                        allow_free_hold=?, dm_control_enabled=?, dm_control_uids=?
                    WHERE id=1
                """, tuple(updates.values()))
                self._recompute_gift_tiers()
                if self._state()["accepting"]:
                    self._drain_pending()
            return changed
        if kind in ("clear_main", "clear_hold"):
            if action.get("expected_revision") != self._state()["revision"]:
                raise QueueError("队列已变化，请再次点击清空")
            condition = "location='hold'" if kind == "clear_hold" else "location<>'hold'"
            return self.db.execute(f"DELETE FROM queue_entries WHERE {condition}").rowcount > 0
        if kind == "clear_manual_order":
            if action.get("expected_revision") != self._state()["revision"]:
                raise QueueError("队列已变化，请确认最新顺序后再操作", 409)
            now, _ = self._tick()
            return self.db.execute(
                "UPDATE queue_entries SET manual_order=NULL,updated_at=? "
                "WHERE location='main' AND manual_order IS NOT NULL",
                (now,),
            ).rowcount > 0
        if kind == "next":
            current = self.db.execute(
                "SELECT * FROM queue_entries WHERE location='serving'"
            ).fetchone()
            if (current["id"] if current else None) != action.get("cycle_id"):
                raise QueueError("服务位已变化，请刷新后重试")
            changed, _ = self._next_serving()
            return changed

        entry = self._cycle(action["uid"].strip(), action.get("cycle_id"))
        if kind == "set_payment":
            expected_updated = action.get("expected_updated_at")
            if expected_updated is not None and entry["updated_at"] != expected_updated:
                raise QueueError("该用户在您编辑期间有新付款或身份变动，请关闭窗口重新核对后再保存", 409)
            gl = self._resolve_action_guard(action)
            st = self._state()
            clear_gp_opt = action.get("clear_gift_priority")
            if clear_gp_opt is True:
                next_gift_hit = 0
            elif clear_gp_opt is False:
                next_gift_hit = int(bool(entry["gift_priority_hit"]))
            else:
                next_gift_hit = 0 if (gl == 0 and amount == 0) else int(bool(entry["gift_priority_hit"]))
            keep_hold_gift = (
                entry["location"] == "hold"
                and entry["tier"] == "gift"
                and amount > 0
                and amount >= self._current_threshold(st)
            )
            tier = "captain" if gl > 0 else (
                "gift" if (next_gift_hit or self._is_amount_priority_hit(st, amount) or keep_hold_gift)
                else "free"
            )
            if entry["location"] == "hold" and tier == "free" and not st["allow_free_hold"]:
                raise QueueError("保留区用户必须保持舰长或达标付费身份")
            identity_changed = (gl != entry["guard_level"])
            if (tier == entry["tier"] and not identity_changed
                    and amount == entry["raw_amount_milli"]
                    and next_gift_hit == int(bool(entry["gift_priority_hit"]))):
                return False
            now, _ = self._tick()
            if identity_changed:
                self._set_manual_guard(entry["uid"], gl, now)
            self.db.execute("""
                UPDATE queue_entries
                SET tier=?,guard_level=?,raw_amount_milli=?,gift_priority_hit=?,preserved_gift=0,updated_at=?
                WHERE id=?
            """, (tier, gl, amount, next_gift_hit, now, entry["id"]))
            return True
        if kind == "note":
            note = self._note(action["note"])
            if note == entry["note"]:
                return False
            now, _ = self._tick()
            self.db.execute("UPDATE queue_entries SET note=?,updated_at=? WHERE id=?",
                            (note, now, entry["id"]))
            return True
        if kind == "move":
            if entry["location"] != "main":
                raise QueueError("只能调整等待主队列中的用户位置")
            target_pos = action.get("target_position")
            if type(target_pos) is not int or target_pos < 1:
                raise QueueError("目标名次必须为大于等于 1 的整数", 422)
            st = self._state()
            if action.get("expected_revision") != st["revision"]:
                raise QueueError("队列已变化，请确认最新顺序后再调整", 409)
            main_rows = sorted(
                self.db.execute("SELECT * FROM queue_entries WHERE location='main'").fetchall(),
                key=lambda r: self._sort_key(r, st),
            )
            if target_pos > len(main_rows):
                raise QueueError(f"目标名次必须在 1 至 {len(main_rows)} 之间", 422)
            old_pos = next((idx + 1 for idx, r in enumerate(main_rows) if r["id"] == entry["id"]), None)
            if old_pos == target_pos:
                return False
            reordered = [r for r in main_rows if r["id"] != entry["id"]]
            reordered.insert(target_pos - 1, entry)
            pinned_end = max(
                (idx + 1 for idx, r in enumerate(reordered) if r["manual_order"] is not None),
                default=0,
            )
            prefix_len = max(target_pos, pinned_end)
            now, _ = self._tick()
            for rank, row in enumerate(reordered[:prefix_len], start=1):
                if row["manual_order"] != rank or row["id"] == entry["id"]:
                    self.db.execute(
                        "UPDATE queue_entries SET manual_order=?,updated_at=? WHERE id=?",
                        (rank, now, row["id"]),
                    )
            return True
        self._apply_entry_op(kind, entry)
        return True

    def _undo_state(self):
        return {
            "queue_entries": {r["uid"]: dict(r) for r in self.db.execute("SELECT * FROM queue_entries")},
            "pending_payments": {r["uid"]: dict(r) for r in self.db.execute("SELECT * FROM pending_payments")},
            "manual_guards": {r["uid"]: dict(r) for r in self.db.execute("SELECT * FROM manual_guards")},
            "state": {key: self._state()[key] for key in (
                "accepting", "queue_requirement", "require_follow", "require_medal",
                "require_medal_wearing", "require_medal_level", "require_guard",
                "guard_priority_enabled", "gift_priority_enabled", "priority_order",
                "gift_amount_enabled", "min_gift_price_milli",
                "gift_name_enabled", "priority_gift_names", "blind_box_mode", "allow_free_hold",
                "dm_control_enabled", "dm_control_uids",
                "announcement", "hold_title",
                "overlay_font_size", "overlay_name_font_size", "overlay_badge_font_size",
                "overlay_stats_font_size", "overlay_announcement_font_size",
                "overlay_announcement_scroll", "overlay_show_stats",
                "overlay_show_badge", "overlay_show_note_prefix", "overlay_ui_scale",
                "overlay_visible_count", "overlay_hold_visible_count",
                "overlay_scroll_speed", "overlay_theme", "overlay_opacity")},
        }

    def _remember_undo(self, action, before):
        after = self._undo_state()
        changes = {}
        for table in ("queue_entries", "pending_payments", "manual_guards", "state"):
            changes[table] = {key: [before[table].get(key), after[table].get(key)]
                              for key in before[table].keys() | after[table].keys()
                              if before[table].get(key) != after[table].get(key)}
        # 记录关联 UID 的礼物缓冲与单调生命周期版本，即使后续再次出队也能识别 ABA 变化。
        uids = changes["queue_entries"].keys() | changes["pending_payments"].keys()
        changes["pending_guard"] = {uid: after["pending_payments"].get(uid) for uid in uids}
        changes["uid_versions"] = self._uid_versions(uids)
        changes["action"] = action
        changes["threshold"] = self._current_threshold()
        changes["threshold_scope"] = "runtime"
        self.db.execute("INSERT OR REPLACE INTO undo_action VALUES (1,?)",
                        (json.dumps(changes, ensure_ascii=False),))

    def _uid_versions(self, uids) -> dict[str, int]:
        uid_list = list(uids)
        if not uid_list:
            return {}
        result = {uid: 0 for uid in uid_list}
        for start in range(0, len(uid_list), 500):
            batch = uid_list[start:start + 500]
            placeholders = ",".join("?" for _ in batch)
            rows = self.db.execute(
                f"SELECT uid, version FROM uid_versions WHERE uid IN ({placeholders})", batch
            ).fetchall()
            for row in rows:
                result[row["uid"]] = row["version"]
        return result

    def _undo_record(self):
        row = self.db.execute("SELECT payload FROM undo_action WHERE id=1").fetchone()
        if not row:
            self._undo_cache = None
            return None
        payload = row["payload"]
        if self._undo_cache is not None and self._undo_cache[0] == payload:
            return self._undo_cache[1]
        try:
            parsed = json.loads(payload)
        except (ValueError, TypeError):
            parsed = None
        if (
            not isinstance(parsed, dict)
            or not isinstance(parsed.get("queue_entries"), dict)
            or not isinstance(parsed.get("pending_payments"), dict)
            or not isinstance(parsed.get("state"), dict)
        ):
            self.db.execute("DELETE FROM undo_action WHERE id=1")
            self._undo_cache = None
            return None
        self._undo_cache = (payload, parsed)
        return parsed

    def _rows_by_uids(self, table: str, uids):
        uid_list = list(uids)
        if not uid_list:
            return {}
        result = {}
        # 分批查询避免超出 SQLite 变量上限，同时走 uid 唯一索引/主键。
        for start in range(0, len(uid_list), 500):
            batch = uid_list[start:start + 500]
            placeholders = ",".join("?" for _ in batch)
            rows = self.db.execute(
                f"SELECT * FROM {table} WHERE uid IN ({placeholders})", batch
            ).fetchall()
            for row in rows:
                result[row["uid"]] = dict(row)
        return result

    def _undo_problem(self, record):
        if not record:
            return "暂无可撤销的操作"
        if record["queue_entries"]:
            recorded_threshold = record.get("threshold")
            if recorded_threshold is not None:
                expected_base = (
                    self._current_threshold()
                    if record.get("threshold_scope") == "runtime"
                    else self.threshold
                )
                if recorded_threshold != expected_base:
                    return "礼物门槛已变更，无法安全撤销"
            else:
                cur_threshold = self._current_threshold()
                for before, _ in record["queue_entries"].values():
                    if (before is not None and before.get("location") != "hold"
                            and before.get("tier") != "captain"):
                        expected_tier = (
                            "gift" if before["raw_amount_milli"] >= cur_threshold else "free"
                        )
                        if before.get("tier") != expected_tier:
                            return "礼物门槛已变更，无法安全撤销"
        if record["state"]:
            state = self._state()
            for key, (_, expected) in record["state"].items():
                if state[key] != expected:
                    return "相关用户或设置已有后续变化，无法安全撤销"
        if record["queue_entries"]:
            current_entries = self._rows_by_uids("queue_entries", record["queue_entries"].keys())
            for uid, (_, expected) in record["queue_entries"].items():
                cur = current_entries.get(uid)
                if isinstance(cur, dict) and isinstance(expected, dict):
                    # 兼容旧库升级新增的默认 NULL/0 列（含 v1.1.4 恢复历史礼物行迁移回填的 preserved_gift=1），
                    # 避免 v1.1.4 已有的有效撤销记录在升级后被误判失效。
                    expected_restored_gift = (
                        expected.get("location") == "main"
                        and expected.get("restored_at") is not None
                        and expected.get("tier") == "gift"
                    )
                    cur = {
                        k: v for k, v in cur.items()
                        if k in expected or not (
                            (
                                k in ("guard_level", "gift_priority_hit", "served_at", "manual_order", "preserved_gift")
                                and v in (None, 0)
                            )
                            or (k == "preserved_gift" and v == 1 and expected_restored_gift)
                        )
                    }
                if cur != expected:
                    return "相关用户或设置已有后续变化，无法安全撤销"
        recorded_versions = record.get("uid_versions") or {}
        if recorded_versions:
            current_versions = self._uid_versions(recorded_versions.keys())
            for uid, expected_ver in recorded_versions.items():
                if current_versions.get(uid, 0) != expected_ver:
                    return "相关用户已有后续排队或付款记录，无法安全撤销"
        manual_changes = record.get("manual_guards") or {}
        if manual_changes:
            current_manual = self._rows_by_uids("manual_guards", manual_changes.keys())
            for uid, (_, expected) in manual_changes.items():
                if current_manual.get(uid) != expected:
                    return "相关用户或设置已有后续变化，无法安全撤销"
        pending_payments = record.get("pending_payments") or {}
        pending_guard = record.get("pending_guard") or {}
        pending_uids = pending_payments.keys() | pending_guard.keys()
        if pending_uids:
            current_pending = self._rows_by_uids("pending_payments", pending_uids)
            for uid, (_, expected) in pending_payments.items():
                if current_pending.get(uid) != expected:
                    return "相关用户或设置已有后续变化，无法安全撤销"
            for uid, expected in pending_guard.items():
                if current_pending.get(uid) != expected:
                    return "相关用户又有付款，无法安全撤销"
        restores_serving = any(
            before is not None and before.get("location") == "serving"
            for before, _ in record["queue_entries"].values()
        )
        if restores_serving:
            serving = self.db.execute(
                "SELECT uid FROM queue_entries WHERE location='serving'"
            ).fetchone()
            if serving is not None and serving["uid"] not in record["queue_entries"]:
                return "服务位已有其他用户，无法撤销"
        return ""

    def _undo(self):
        record = self._undo_record()
        try:
            problem = self._undo_problem(record)
        except (KeyError, IndexError, TypeError, ValueError, sqlite3.Error) as exc:
            log.warning("撤销记录内部结构异常，已忽略", exc_info=True)
            self.db.execute("DELETE FROM undo_action WHERE id=1")
            self._undo_cache = None
            raise QueueError("撤销记录异常，已忽略") from exc
        if problem:
            raise QueueError(problem)
        # 先移除所有受影响行，再恢复，以免服务位唯一索引发生暂态冲突。
        for table in ("queue_entries", "pending_payments", "manual_guards"):
            table_changes = record.get(table) or {}
            for uid in table_changes:
                self.db.execute(f"DELETE FROM {table} WHERE uid=?", (uid,))
            for before, _ in table_changes.values():
                if before is not None:
                    row_to_insert = dict(before)
                    if (
                        table == "queue_entries"
                        and "preserved_gift" not in row_to_insert
                        and row_to_insert.get("location") == "main"
                        and row_to_insert.get("restored_at") is not None
                        and row_to_insert.get("tier") == "gift"
                    ):
                        row_to_insert["preserved_gift"] = 1
                    columns = list(row_to_insert)
                    self.db.execute(
                        f"INSERT INTO {table} ({','.join(columns)}) "
                        f"VALUES ({','.join('?' for _ in columns)})",
                        tuple(row_to_insert.values()),
                    )
        for key, (before, _) in record["state"].items():
            self.db.execute(f"UPDATE app_state SET {key}=? WHERE id=1", (before,))
        if any(key in record["state"] for key in (
            "guard_priority_enabled", "gift_priority_enabled", "gift_amount_enabled",
            "min_gift_price_milli", "gift_name_enabled", "priority_gift_names", "blind_box_mode",
        )):
            self._recompute_gift_tiers()
        self.db.execute("DELETE FROM undo_action WHERE id=1")
        return True

    def _snapshot(self):
        state = self._state()
        rows = self.db.execute("SELECT * FROM queue_entries").fetchall()
        now = self._now_ms()
        manual_map = {
            r["uid"]: {"guard_level": r["guard_level"], "expires_at": r["expires_at"]}
            for r in self.db.execute(
                "SELECT uid, guard_level, expires_at FROM manual_guards "
                "WHERE expires_at IS NULL OR expires_at > ?", (now,)
            ).fetchall()
        }

        def serialize(row):
            result = dict(row)
            result["cycle_id"] = result.pop("id")
            eff_milli = self._effective(row, state)
            result["raw_amount"] = format_yuan(result["raw_amount_milli"])
            result["effective_amount"] = format_yuan(eff_milli)
            result["effective_amount_milli"] = eff_milli
            result["manual_guard"] = manual_map.get(result["uid"])
            return result

        serving = next((serialize(r) for r in rows if r["location"] == "serving"), None)
        main = [serialize(r) for r in sorted(
            (r for r in rows if r["location"] == "main"), key=lambda r: self._sort_key(r, state)
        )]
        hold = [serialize(r) for r in sorted(
            (r for r in rows if r["location"] == "hold"),
            key=lambda r: (r["hold_at"], r["hold_seq"], r["id"]),
        )]
        if serving:
            serving["number"] = 1
        for number, item in enumerate(main, start=2 if serving else 1):
            item["number"] = number
        for number, item in enumerate(hold, start=1):
            item["number"] = f"保{number}"
        present = ([serving] if serving else []) + main
        undo = self._undo_record()
        try:
            undo_problem = self._undo_problem(undo)
        except (KeyError, IndexError, TypeError, ValueError, sqlite3.Error):
            log.warning("撤销记录内部结构异常，已忽略", exc_info=True)
            self.db.execute("DELETE FROM undo_action WHERE id=1")
            self._undo_cache = None
            undo = None
            undo_problem = "撤销记录异常，已忽略"
        return {
            "instance_id": self.instance_id, "revision": state["revision"],
            "live_seq": self._live_seq,
            "accepting": bool(state["accepting"]),
            "queue_requirement": state["queue_requirement"],
            "rules": {
                "require_follow": bool(state["require_follow"]),
                "require_medal": bool(state["require_medal"]),
                "require_medal_wearing": bool(state["require_medal_wearing"]),
                "require_medal_level": state["require_medal_level"],
                "require_guard": bool(state["require_guard"]),
                "guard_priority_enabled": bool(state["guard_priority_enabled"]),
                "gift_priority_enabled": bool(state["gift_priority_enabled"]),
                "priority_order": state["priority_order"],
                "gift_amount_enabled": bool(state["gift_amount_enabled"]),
                "min_gift_price": format_yuan(self._current_threshold(state)),
                "gift_name_enabled": bool(state["gift_name_enabled"]),
                "priority_gift_names": self._parse_gift_names(state["priority_gift_names"]),
                "blind_box_mode": state["blind_box_mode"],
                "allow_free_hold": bool(state["allow_free_hold"]),
                "dm_control_enabled": bool(state["dm_control_enabled"]),
                "dm_control_uids": self._parse_uid_list(state["dm_control_uids"]),
            },
            "last_mod_action": self._last_mod_action,
            "adapter_status": dict(self._adapter_status),
            "announcement": state["announcement"],
            "undo": {"available": bool(undo) and not undo_problem,
                     "action": undo["action"] if undo else "", "reason": undo_problem},
            "stats": {tier: sum(r["tier"] == tier for r in present)
                      for tier in ("captain", "gift")},
            "guard_stats": {
                "governor": sum(r["tier"] == "captain" and r["guard_level"] == 1 for r in present),
                "admiral": sum(r["tier"] == "captain" and r["guard_level"] == 2 for r in present),
                "captain": sum(r["tier"] == "captain" and r["guard_level"] not in (1, 2) for r in present),
            },
            "serving": serving, "main": main, "hold": hold,
            "display": {"show_hold_queue_on_overlay": self.show_hold,
                        "hold_title": state["hold_title"],
                        "font_size": state["overlay_font_size"],
                        "name_font_size": state["overlay_name_font_size"],
                        "badge_font_size": state["overlay_badge_font_size"],
                        "stats_font_size": state["overlay_stats_font_size"],
                        "announcement_font_size": state["overlay_announcement_font_size"],
                        "announcement_scroll": state["overlay_announcement_scroll"],
                        "show_stats": bool(state["overlay_show_stats"]),
                        "show_badge": bool(state["overlay_show_badge"]),
                        "show_note_prefix": bool(state["overlay_show_note_prefix"]),
                        "ui_scale": state["overlay_ui_scale"],
                        "visible_count": state["overlay_visible_count"],
                        "hold_visible_count": state["overlay_hold_visible_count"],
                        "scroll_speed": state["overlay_scroll_speed"],
                        "theme": state["overlay_theme"],
                        "opacity": state["overlay_opacity"],
                        "main_limit": self.main_limit, "max_note_length": self.note_limit,
                        "min_gift_price": format_yuan(self._current_threshold(state))},
        }

    def _publish(self, snapshot):
        for queue in self.subscribers:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(snapshot)

    async def _execute(self, source: str, event_id: str, operation, admin_action=None):
        async with self._lock:
            self.db.execute("BEGIN IMMEDIATE")
            prev_live_seq = self._live_seq
            prev_mod_action = self._last_mod_action
            prev_undo_cache = self._undo_cache
            try:
                duplicate = self.db.execute(
                    "SELECT 1 FROM processed_events WHERE source=? AND event_id=?",
                    (source, event_id),
                ).fetchone() is not None
                before = self._undo_state() if admin_action is not None and not duplicate else None
                changed = False if duplicate else operation()
                mod_feedback_changed = self._last_mod_action is not prev_mod_action
                if changed and before is not None and admin_action != "undo":
                    self._remember_undo(admin_action, before)
                if not duplicate:
                    now, _ = self._tick()
                    self.db.execute("INSERT INTO processed_events VALUES (?,?,?)",
                                    (source, event_id, now))
                    if now - self._last_prune_ms >= PRUNE_INTERVAL_MS:
                        self._prune_expired(now)
                if changed:
                    self.db.execute("UPDATE app_state SET revision=revision+1 WHERE id=1")
                if changed or mod_feedback_changed:
                    self._live_seq += 1
                snapshot = self._snapshot()
                self.db.execute("COMMIT")
            except BaseException:
                self._live_seq = prev_live_seq
                self._last_mod_action = prev_mod_action
                self._undo_cache = prev_undo_cache
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
            if changed or mod_feedback_changed:
                self._publish(snapshot)
            return {"ignored": False, "duplicate": duplicate, "snapshot": snapshot}

    async def handle_event(self, event: Event) -> dict:
        is_cancel = parse_cancel_command(event.text) if event.kind == "danmaku" else False
        mod_command = (
            parse_mod_command(event.text)
            if (event.kind == "danmaku" and not is_cancel)
            else None
        )
        command = (
            None if (event.kind != "danmaku" or is_cancel or mod_command is not None)
            else parse_queue_command(event.text)
        )
        # 必须在进入锁、事务以及 processed_events 写入之前过滤。
        if event.kind == "danmaku" and not is_cancel and mod_command is None and command is None:
            if event.text.startswith(("排队", "取消排队", "退队")):
                log.debug("忽略未匹配的疑似排队弹幕（uid=%s，文本=%r）", event.uid, event.text[:32])
            return {"ignored": True}
        if event.kind != "danmaku" and (not event.paid or event.amount_milli <= 0):
            return {"ignored": True}
        return await self._execute(
            event.source, event.event_id,
            lambda: self._apply_event(
                event, command, is_cancel=is_cancel, mod_command=mod_command
            ),
        )

    async def action(self, action: dict) -> dict:
        return await self._execute("admin", action["request_id"], lambda: self._apply_action(action),
                                   admin_action=action["action"])

    async def snapshot(self) -> dict:
        async with self._lock:
            self.db.execute("BEGIN")
            try:
                snapshot = self._snapshot()
                self.db.execute("COMMIT")
                return snapshot
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise

    async def set_adapter_status(self, status: dict) -> dict:
        normalized = {
            "state": str(status.get("state") or "connecting")[:32],
            "label": str(status.get("label") or "")[:64],
            "detail": str(status.get("detail") or "")[:160],
            "health_note": str(status.get("health_note") or "")[:120],
            "updated_at": int(status.get("updated_at") or (time.time_ns() // 1_000_000)),
        }
        async with self._lock:
            prev_status = self._adapter_status
            prev_seq = self._live_seq
            self.db.execute("BEGIN")
            try:
                self._adapter_status = normalized
                self._live_seq += 1
                snapshot = self._snapshot()
                self.db.execute("COMMIT")
            except BaseException:
                self._adapter_status = prev_status
                self._live_seq = prev_seq
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
            self._publish(snapshot)
            return snapshot

    async def subscribe(self) -> asyncio.Queue:
        async with self._lock:
            self.db.execute("BEGIN")
            try:
                snapshot = self._snapshot()
                self.db.execute("COMMIT")
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
            queue = asyncio.Queue(maxsize=1)
            queue.put_nowait(snapshot)
            self.subscribers.add(queue)
            return queue

    async def unsubscribe(self, queue: asyncio.Queue):
        async with self._lock:
            self.subscribers.discard(queue)

    def unsubscribe_nowait(self, queue: asyncio.Queue):
        # 单线程事件循环内 _publish/subscribe/close 不跨 await 遍历订阅集合。
        self.subscribers.discard(queue)

    async def refresh_subscription(self, queue: asyncio.Queue):
        async with self._lock:
            if queue not in self.subscribers:
                return
            self.db.execute("BEGIN")
            try:
                snapshot = self._snapshot()
                self.db.execute("COMMIT")
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(snapshot)

    @staticmethod
    def _uid_kind(uid: str) -> str:
        """区分扫码直连数字 UID、开放平台 32 位十六进制 open_id 及其他自定义 UID。"""
        text = (uid or "").strip()
        if text.isascii() and text.isdigit():
            return "numeric"
        if len(text) == 32 and all(ch in "0123456789abcdefABCDEF" for ch in text):
            return "open_id"
        return "other"

    def _collect_uid_counts(self) -> dict[str, int]:
        counts = {
            "entries_numeric": 0,
            "entries_open_id": 0,
            "pending_numeric": 0,
            "pending_open_id": 0,
        }
        for table, prefix in (("queue_entries", "entries"), ("pending_payments", "pending")):
            for row in self.db.execute(f"SELECT uid FROM {table}"):
                kind = self._uid_kind(row["uid"])
                if kind in ("numeric", "open_id"):
                    counts[f"{prefix}_{kind}"] += 1
        return counts

    async def adapter_uid_counts(self) -> dict[str, int]:
        async with self._lock:
            self.db.execute("BEGIN")
            try:
                counts = self._collect_uid_counts()
                self.db.execute("COMMIT")
                return counts
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise

    async def clear_mismatched_adapter_uids(self, target_adapter: str) -> int:
        """清理与目标接入模式 UID 体系不兼容的遗留排队及礼物缓冲记录。"""
        mismatch_kind = (
            "numeric" if target_adapter == "bilibili"
            else ("open_id" if target_adapter == "bilibili_web" else "")
        )
        if not mismatch_kind:
            return 0
        async with self._lock:
            self.db.execute("BEGIN IMMEDIATE")
            prev_live_seq = self._live_seq
            prev_undo_cache = self._undo_cache
            try:
                removed = 0
                serving_removed = False
                for table in ("queue_entries", "pending_payments"):
                    extra = ", location" if table == "queue_entries" else ""
                    rows = self.db.execute(f"SELECT uid{extra} FROM {table}").fetchall()
                    uids = [r["uid"] for r in rows if self._uid_kind(r["uid"]) == mismatch_kind]
                    if table == "queue_entries":
                        serving_removed = any(
                            r["location"] == "serving" and self._uid_kind(r["uid"]) == mismatch_kind
                            for r in rows
                        )
                    for start in range(0, len(uids), 500):
                        batch = uids[start:start + 500]
                        placeholders = ",".join("?" for _ in batch)
                        removed += self.db.execute(
                            f"DELETE FROM {table} WHERE uid IN ({placeholders})", batch
                        ).rowcount
                if serving_removed:
                    self._promote()
                snapshot = None
                if removed:
                    self.db.execute("DELETE FROM undo_action WHERE id=1")
                    self._undo_cache = None
                    self.db.execute("UPDATE app_state SET revision=revision+1 WHERE id=1")
                    self._live_seq += 1
                    snapshot = self._snapshot()
                self.db.execute("COMMIT")
            except BaseException:
                self._live_seq = prev_live_seq
                self._undo_cache = prev_undo_cache
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
            if snapshot is not None:
                self._publish(snapshot)
            return removed

    async def get_update_preferences(self) -> tuple[bool, str]:
        """读取控制台更新提醒开关与已跳过版本号。"""
        async with self._lock:
            self.db.execute("BEGIN")
            try:
                st = self._state()
                enabled = bool(st["update_check_enabled"])
                ignored = str(st["ignored_update_version"] or "")
                self.db.execute("COMMIT")
                return enabled, ignored
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise

    async def set_update_preferences(
        self,
        *,
        enabled: bool | None = None,
        ignored_version: str | None = None,
    ) -> tuple[bool, str]:
        """原子更新控制台更新提醒开关或已跳过版本号（不触发队列撤销/OBS 广播）。"""
        async with self._lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                st = self._state()
                next_enabled = bool(st["update_check_enabled"]) if enabled is None else bool(enabled)
                if ignored_version is None:
                    next_ignored = str(st["ignored_update_version"] or "")
                else:
                    next_ignored = self._clean_text(ignored_version, 64)
                self.db.execute(
                    "UPDATE app_state SET update_check_enabled=?, ignored_update_version=? WHERE id=1",
                    (int(next_enabled), next_ignored),
                )
                self.db.execute("COMMIT")
                return next_enabled, next_ignored
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
