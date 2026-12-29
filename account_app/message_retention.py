"""Owner-controlled message retention: keep the last 30 days of conversation text and attachments.

Off until the owner uses it. Customers, orders, products, tags, learned pictures and pending reviews
are never touched. Work is done in short transactions so incoming messages are not blocked.
"""
import json
import time
from datetime import datetime, timedelta

try:
    from . import storage_maintenance
except ImportError:
    import storage_maintenance

DAYS = 30
BATCH = 2000
SETTING = 'message_retention_daily'
LAST_FULL = 'message_retention_done_on'


def cutoff(now):
    """First kept day (Baghdad). Whole days compare safely against every stored timestamp format."""
    return (now - timedelta(days=DAYS)).date()


def _has(db, table):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()


def _targets(db, day):
    """(table, predicate, parameter). Rows without a readable date are kept."""
    text = "{0} < ? AND {0} GLOB '20[0-9][0-9]-[0-9][0-9]-*'"
    targets = [('messages', text.format('created_at'), day.isoformat()),
               ('conversation_memory', text.format('timestamp'), day.isoformat())]
    if _has(db, 'sales_v2_events'):
        # Facts of an open cart point at their event, and the newest event of a chat orders its turns.
        targets.append(('sales_v2_events', """received_at < ?
            AND id NOT IN (SELECT event_id FROM sales_v2_evidence)
            AND id NOT IN (SELECT event_id FROM sales_v2_incidents)
            AND id < (SELECT MAX(l.id) FROM sales_v2_events l WHERE l.scope=sales_v2_events.scope)""",
                        datetime(day.year, day.month, day.day).timestamp()))
    return targets


def preview(db, now):
    day = cutoff(now)
    counts = {table: db.execute(f'SELECT COUNT(*) FROM {table} WHERE {where}', (value,)).fetchone()[0]
              for table, where, value in _targets(db, day)}
    kept = db.execute('SELECT COUNT(*) FROM messages').fetchone()[0] - counts['messages']
    return dict(before=day.isoformat(), messages=counts['messages'], kept=kept, rows=sum(counts.values()))


def _files(rows):
    names = set()
    for row in rows:
        try:
            entries = json.loads(row[1] or '[]')
        except (ValueError, TypeError):
            continue
        for item in entries if isinstance(entries, list) else []:
            name = str(item.get('local_file') or '') if isinstance(item, dict) else ''
            if storage_maintenance.INCOMING_FILE_RE.fullmatch(name):
                names.add(name)
    return names


def run(db, now, media_root, media_lock, seconds=8):
    """Delete old rows for a few seconds. `finished` tells the caller whether anything is left."""
    day, started = cutoff(now), time.monotonic()
    deleted, files, finished = {}, set(), True
    voice = _has(db, 'voice_interpretations')
    for table, where, value in _targets(db, day):
        deleted[table] = 0
        while True:
            if time.monotonic() - started >= seconds:
                finished = False
                break
            db.execute('BEGIN IMMEDIATE')
            try:
                columns = 'id,media_json' if table == 'messages' else 'id'
                rows = db.execute(f'SELECT {columns} FROM {table} WHERE {where} ORDER BY id LIMIT {BATCH}', (value,)).fetchall()
                ids = [(row[0],) for row in rows]
                if table == 'messages':
                    batch_files = _files(rows)
                    storage_maintenance.queue_incoming_deletions(db, batch_files)
                    if voice:
                        db.executemany('DELETE FROM voice_interpretations WHERE message_id=?', ids)
                    files |= batch_files
                db.executemany(f'DELETE FROM {table} WHERE id=?', ids)
                db.commit()
            except BaseException:
                db.rollback()
                raise
            deleted[table] += len(ids)
            if len(ids) < BATCH:
                break
            time.sleep(.05)  # Let a waiting webhook write its message.
    if files:
        with media_lock:
            storage_maintenance.finish_incoming_deletions(db, media_root, files)
    return dict(before=day.isoformat(), messages=deleted.get('messages', 0), rows=sum(deleted.values()),
                files=len(files), finished=finished)


def tick(db, now, media_root, media_lock, get, put):
    """Daily pass, only while the owner's switch is on; an unfinished pass continues on the next tick."""
    if get(db, SETTING, '0') != '1' or get(db, LAST_FULL, '') == now.date().isoformat():
        return None
    report = run(db, now, media_root, media_lock)
    if report['finished']:
        put(db, LAST_FULL, now.date().isoformat())
    return report
