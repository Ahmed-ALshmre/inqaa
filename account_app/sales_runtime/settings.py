"""Read per-store feature flags from app_settings safely without Flask app imports."""
import json
import sqlite3


def store_setting_key(store_id: str, key: str) -> str:
    sid = str(store_id or 'default').strip() or 'default'
    return key if sid == 'default' else f'store:{sid}:{key}'


def get_store_setting(db, store_id: str, key: str, default: str = '') -> str:
    if db is None or not key:
        return str(default)
    scoped = store_setting_key(store_id, key)
    try:
        row = db.execute('SELECT value FROM app_settings WHERE key=?', (scoped,)).fetchone()
        if row is not None and row[0] is not None:
            return str(row[0])
    except sqlite3.Error:
        return str(default)
    return str(default)


def store_flag_enabled(db, store_id: str, key: str, default: bool = True) -> bool:
    raw = get_store_setting(db, store_id, key, '1' if default else '0').strip().lower()
    return raw not in {'0', 'false', 'off', 'no'}


def get_store_int(db, store_id: str, key: str, default: int = 0) -> int:
    raw = get_store_setting(db, store_id, key, str(default)).strip()
    try:
        return int(raw)
    except (TypeError, ValueError):
        return int(default)


def get_store_json(db, store_id: str, key: str, default=None):
    raw = get_store_setting(db, store_id, key, '').strip()
    if not raw:
        return default
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return default
