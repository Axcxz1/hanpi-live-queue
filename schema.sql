CREATE TABLE IF NOT EXISTS app_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    schema_version INTEGER NOT NULL DEFAULT 1,
    accepting INTEGER NOT NULL DEFAULT 1 CHECK (accepting IN (0, 1)),
    queue_requirement TEXT NOT NULL DEFAULT 'all'
        CHECK (queue_requirement IN ('all', 'medal', 'medal_wearing', 'guard')),
    require_follow INTEGER NOT NULL DEFAULT 0 CHECK (require_follow IN (0, 1)),
    require_medal INTEGER NOT NULL DEFAULT 0 CHECK (require_medal IN (0, 1)),
    require_medal_wearing INTEGER NOT NULL DEFAULT 0 CHECK (require_medal_wearing IN (0, 1)),
    require_medal_level INTEGER NOT NULL DEFAULT 0 CHECK (require_medal_level BETWEEN 0 AND 200),
    require_guard INTEGER NOT NULL DEFAULT 0 CHECK (require_guard IN (0, 1)),
    guard_priority_enabled INTEGER NOT NULL DEFAULT 1 CHECK (guard_priority_enabled IN (0, 1)),
    gift_priority_enabled INTEGER NOT NULL DEFAULT 1 CHECK (gift_priority_enabled IN (0, 1)),
    priority_order TEXT NOT NULL DEFAULT 'guard_first' CHECK (priority_order IN ('guard_first', 'gift_first')),
    gift_amount_enabled INTEGER NOT NULL DEFAULT 1 CHECK (gift_amount_enabled IN (0, 1)),
    min_gift_price_milli INTEGER CHECK (min_gift_price_milli IS NULL OR min_gift_price_milli >= 0),
    gift_name_enabled INTEGER NOT NULL DEFAULT 0 CHECK (gift_name_enabled IN (0, 1)),
    priority_gift_names TEXT NOT NULL DEFAULT '[]',
    blind_box_mode TEXT NOT NULL DEFAULT 'cost' CHECK (blind_box_mode IN ('cost', 'output')),
    allow_free_hold INTEGER NOT NULL DEFAULT 1 CHECK (allow_free_hold IN (0, 1)),
    dm_control_enabled INTEGER NOT NULL DEFAULT 0 CHECK (dm_control_enabled IN (0, 1)),
    dm_control_uids TEXT NOT NULL DEFAULT '[]',
    announcement TEXT NOT NULL DEFAULT '',
    hold_title TEXT NOT NULL DEFAULT '过号保留区',
    overlay_font_size INTEGER NOT NULL DEFAULT 23 CHECK (overlay_font_size BETWEEN 12 AND 48),
    overlay_name_font_size INTEGER NOT NULL DEFAULT 23 CHECK (overlay_name_font_size BETWEEN 14 AND 60),
    overlay_badge_font_size INTEGER NOT NULL DEFAULT 14 CHECK (overlay_badge_font_size BETWEEN 10 AND 40),
    overlay_stats_font_size INTEGER NOT NULL DEFAULT 22 CHECK (overlay_stats_font_size BETWEEN 12 AND 48),
    overlay_announcement_font_size INTEGER NOT NULL DEFAULT 22 CHECK (overlay_announcement_font_size BETWEEN 12 AND 60),
    overlay_announcement_scroll TEXT NOT NULL DEFAULT 'auto' CHECK (overlay_announcement_scroll IN ('auto', 'always', 'off')),
    overlay_show_stats INTEGER NOT NULL DEFAULT 1 CHECK (overlay_show_stats IN (0, 1)),
    overlay_show_badge INTEGER NOT NULL DEFAULT 1 CHECK (overlay_show_badge IN (0, 1)),
    overlay_show_note_prefix INTEGER NOT NULL DEFAULT 0 CHECK (overlay_show_note_prefix IN (0, 1)),
    overlay_ui_scale INTEGER NOT NULL DEFAULT 100 CHECK (overlay_ui_scale BETWEEN 50 AND 150),
    overlay_visible_count INTEGER NOT NULL DEFAULT 12 CHECK (overlay_visible_count BETWEEN 1 AND 50),
    overlay_hold_visible_count INTEGER NOT NULL DEFAULT 4 CHECK (overlay_hold_visible_count BETWEEN 1 AND 50),
    overlay_scroll_speed INTEGER NOT NULL DEFAULT 24 CHECK (overlay_scroll_speed BETWEEN 0 AND 200),
    overlay_theme TEXT NOT NULL DEFAULT 'starlight' CHECK (overlay_theme IN ('starlight', 'glass', 'cyber', 'gold')),
    overlay_opacity INTEGER NOT NULL DEFAULT 90 CHECK (overlay_opacity BETWEEN 30 AND 100),
    update_check_enabled INTEGER NOT NULL DEFAULT 1 CHECK (update_check_enabled IN (0, 1)),
    ignored_update_version TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL DEFAULT 0,
    operation_seq INTEGER NOT NULL DEFAULT 0,
    last_time_ms INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO app_state (id) VALUES (1);

CREATE TABLE IF NOT EXISTS queue_entries (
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
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_single_serving
    ON queue_entries(location) WHERE location = 'serving';
CREATE INDEX IF NOT EXISTS idx_queue_location ON queue_entries(location);

CREATE TABLE IF NOT EXISTS pending_payments (
    uid TEXT PRIMARY KEY,
    nickname TEXT NOT NULL,
    raw_amount_milli INTEGER NOT NULL
        CHECK (typeof(raw_amount_milli) = 'integer' AND raw_amount_milli >= 0),
    captain_pending INTEGER NOT NULL DEFAULT 0 CHECK (captain_pending IN (0, 1)),
    guard_level_pending INTEGER NOT NULL DEFAULT 0 CHECK (guard_level_pending BETWEEN 0 AND 3),
    gift_priority_hit INTEGER NOT NULL DEFAULT 0 CHECK (gift_priority_hit IN (0, 1)),
    note_pending TEXT NOT NULL DEFAULT '',
    first_event_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS processed_events (
    source TEXT NOT NULL,
    event_id TEXT NOT NULL,
    processed_at INTEGER NOT NULL,
    PRIMARY KEY (source, event_id)
);
CREATE INDEX IF NOT EXISTS idx_processed_at ON processed_events(processed_at);

-- 仅保留最近一次有效管理操作；与业务变更在同一事务内提交。
CREATE TABLE IF NOT EXISTS undo_action (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    payload TEXT NOT NULL
);

-- 主播手动授予的大航海有效期：舰长 30 天、提督 180 天、总督永久（expires_at IS NULL）。
CREATE TABLE IF NOT EXISTS manual_guards (
    uid TEXT PRIMARY KEY,
    guard_level INTEGER NOT NULL CHECK (guard_level IN (1, 2, 3)),
    expires_at INTEGER,
    updated_at INTEGER NOT NULL
);

-- 按 UID 单调递增的生命周期版本，用于精确识别“删除->重排->退队”等 ABA 后续变化。
CREATE TABLE IF NOT EXISTS uid_versions (
    uid TEXT PRIMARY KEY,
    version INTEGER NOT NULL DEFAULT 0
);
CREATE TRIGGER IF NOT EXISTS trg_qe_ins AFTER INSERT ON queue_entries
BEGIN
    INSERT INTO uid_versions(uid, version) VALUES (NEW.uid, 1)
    ON CONFLICT(uid) DO UPDATE SET version = version + 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_qe_del AFTER DELETE ON queue_entries
BEGIN
    INSERT INTO uid_versions(uid, version) VALUES (OLD.uid, 1)
    ON CONFLICT(uid) DO UPDATE SET version = version + 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_pp_ins AFTER INSERT ON pending_payments
BEGIN
    INSERT INTO uid_versions(uid, version) VALUES (NEW.uid, 1)
    ON CONFLICT(uid) DO UPDATE SET version = version + 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_pp_del AFTER DELETE ON pending_payments
BEGIN
    INSERT INTO uid_versions(uid, version) VALUES (OLD.uid, 1)
    ON CONFLICT(uid) DO UPDATE SET version = version + 1;
END;
