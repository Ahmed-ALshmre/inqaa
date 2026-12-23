"""Answer customers whose turn died because the AI service was down (credit, outage).

The runtime tells them «ثواني وأرجعلج» and then waits for their next message. Once a real
request goes through again, their saved message is answered without waiting for one.
"""
import json
import time
from datetime import datetime, timedelta

REASON = 'تعذر مؤقت في نموذج الرد'
WINDOW_HOURS = 12
MAX_ATTEMPTS = 2
BATCH = 10
QUIET_HOURS = range(1, 8)  # Baghdad: nobody is messaged first between 1 and 8 in the morning.


def _attempts(db, sender_id, incoming_id):
    rows = db.execute("SELECT status,payload FROM ai_jobs WHERE sender_id=? AND kind='resume'", (sender_id,)).fetchall()
    mine = []
    for status, payload in rows:
        data = json.loads(payload or '{}')
        if data.get('outage_recovery') and data.get('incoming_id') == incoming_id:
            mine.append(status)
    return len(mine), any(status in {'queued', 'running'} for status in mine)


def candidates(module, db, store_id, now=None):
    now = now or datetime.now(module.sales_intelligence.BAGHDAD)
    cutoff = (now - timedelta(hours=WINDOW_HOURS)).isoformat()
    senders = [row[0] for row in db.execute(
        """SELECT sender_id FROM human_reviews WHERE store_id=? AND status='pending' AND reason LIKE ? AND created_at>=?
           GROUP BY sender_id ORDER BY MIN(id)""", (store_id, REASON + '%', cutoff))]
    found = []
    for sender_id in senders:
        latest = module.latest_incoming_message(db, sender_id)
        if not latest or str(latest.get('created_at') or '') < cutoff or latest.get('message_type') == 'sticker':
            continue
        if module.delivery_state.has_answer_after(db, sender_id, latest['id']):
            continue
        # Another open review (complaint, order change, cancellation) belongs to staff.
        if db.execute("SELECT 1 FROM human_reviews WHERE sender_id=? AND status='pending' AND COALESCE(reason,'') NOT LIKE ?",
                      (sender_id, REASON + '%')).fetchone():
            continue
        if not module.is_platform_ai_enabled(db, store_id, sender_id=sender_id) or not module.is_customer_ai_enabled(db, sender_id):
            continue
        used, running = _attempts(db, sender_id, latest['id'])
        if used < MAX_ATTEMPTS and not running:
            found.append((sender_id, latest['id'], used))
    return found


def close_answered(module, db, store_id):
    """The outage note is done once the customer has an answer."""
    for review_id, sender_id in db.execute(
            "SELECT id,sender_id FROM human_reviews WHERE store_id=? AND status='pending' AND reason LIKE ?",
            (store_id, REASON + '%')).fetchall():
        latest = module.latest_incoming_message(db, sender_id)
        if latest and module.delivery_state.has_answer_after(db, sender_id, latest['id']):
            db.execute("UPDATE human_reviews SET status='reviewed',replied_at=? WHERE id=?",
                       (module.now_baghdad_iso(), review_id))
    db.commit()


def service_is_back(module, db):
    """A low balance refuses by max_tokens, so ask for as many as a real reply does."""
    try:
        response = module.ai_transport.post(
            module.OPENROUTER_URL,
            headers={'Authorization': f'Bearer {module.OPENROUTER_KEY}', 'Content-Type': 'application/json'},
            json=dict(model=module.get_ai_model(db, 'main_model', module.MAIN_MODEL), max_tokens=4200,
                      messages=[dict(role='user', content='أجب بكلمة واحدة: تمام')],
                      reasoning=dict(effort='low', exclude=True)),
            timeout=30, max_attempts=1, allow_fallback=False)
        return response.status_code == 200
    except module.requests.RequestException:
        return False


def tick(module, db, store_id, now=None):
    now = now or datetime.now(module.sales_intelligence.BAGHDAD)
    close_answered(module, db, store_id)
    if now.hour in QUIET_HOURS or module.get_app_setting('sales_outage_recovery_enabled', '1', db, store_id) == '0':
        return 0
    waiting = candidates(module, db, store_id, now)
    if not waiting or not service_is_back(module, db):
        return 0
    for place, (sender_id, incoming_id, used) in enumerate(waiting[:BATCH]):
        route = module.sales_runtime_live.route(db, sender_id)
        module.ai_jobs.enqueue(
            db, store_id, sender_id, 'resume',
            dict(incoming_id=incoming_id, control_revision=route['control_revision'] if route else None,
                 outage_recovery=True),
            f'outage:{incoming_id}:{used + 1}', delay=place * 5)
    print(f'[OutageRecovery] store={store_id} queued={len(waiting[:BATCH])}', flush=True)
    return len(waiting[:BATCH])


def loop(module, interval=120):
    while True:
        time.sleep(interval)
        try:
            with module.app.app_context():
                db = module.get_db()
                stores = [row[0] for row in db.execute(
                    "SELECT DISTINCT store_id FROM human_reviews WHERE status='pending' AND reason LIKE ?", (REASON + '%',))]
                for store_id in stores:
                    token = module._current_store_id.set(store_id)
                    try:
                        tick(module, db, store_id)
                    finally:
                        module._current_store_id.reset(token)
        except Exception as exc:
            print(f'[OutageRecovery] {type(exc).__name__}', flush=True)
