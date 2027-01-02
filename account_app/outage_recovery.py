"""Answer customers whose turn died because the AI service was down (credit, outage).

The runtime tells them «ثواني وأرجعلج» and then waits for their next message. Once a real
request goes through again, their saved message is answered without waiting for one.
"""
import json
import time
from datetime import datetime, timedelta

REASON = 'تعذر مؤقت في نموذج الرد'
CREDIT_REASON = REASON + ' (رصيد الذكاء خالص؛ البوت ساكت لحد ما ينشحن)'
LIKE = f'%{REASON}%'  # A customer who sent phone and address gets «🔥 حجز جاهز» in front of it.
# The bot is still closing this sale itself; the review only shows it to staff.
CHECKOUT_REASON = '🔥 حجز جاهز: الزبون أرسل الرقم وما تثبّت الطلب'
# Notes the bot left about itself. Nobody closes them, and days later they kept a waiting buyer unanswered.
OWN_NOTES = ('مراجعة تقنية بعد استنفاد تصحيح القرار%', 'سؤال قياس يحتاج جواب الموظفة%', 'AI متوقف (%')
PROBE_SECONDS = 60
_last_probe = 0.0
_started = False
WINDOW_HOURS = 12
MAX_ATTEMPTS = 2
BATCH = 10
RECENT_JOBS = 5000
QUIET_HOURS = range(1, 8)  # Baghdad: nobody is messaged first between 1 and 8 in the morning.


def _attempts(db, sender_id, incoming_id):
    """(real attempts, all queued so far): a turn the credit refused was never an attempt."""
    rows = db.execute("SELECT payload,result FROM ai_jobs WHERE sender_id=? AND kind='resume'", (sender_id,)).fetchall()
    results = [str(result or '') for payload, result in rows
               if (data := json.loads(payload or '{}')).get('outage_recovery') and data.get('incoming_id') == incoming_id]
    return sum('ai_credit_out' not in result for result in results), len(results)


def _answered(module, db, sender_id, incoming_id):
    """«ممكن لقطة أوضح لرقم 2؟» leaves the turn open for staff, but it is an answer: never send it twice."""
    if module.delivery_state.has_answer_after(db, sender_id, incoming_id):
        return True
    rows = db.execute("SELECT raw_payload FROM messages WHERE sender_id=? AND direction='outgoing' AND id>?",
                      (sender_id, incoming_id)).fetchall()
    return any(info.get('sales_runtime') == 'v2' and info.get('_delivery_status') == 'accepted'
               and info.get('_reply_to_message_id') == incoming_id
               for info in (module.delivery_state.metadata(row[0]) for row in rows))


def _lost_retries(db, store_id, since):
    """Customers whose failed turn was to be retried but left neither an answer nor a note."""
    return [row[0] for row in db.execute(
        """SELECT DISTINCT j.sender_id FROM ai_jobs j
           WHERE j.rowid>(SELECT COALESCE(MAX(rowid),0)-? FROM ai_jobs) AND j.store_id=? AND j.created_at>=?
             AND j.kind='sales_runtime' AND j.result LIKE '%transient_service_failure_retry_scheduled%'
             AND NOT EXISTS (SELECT 1 FROM human_reviews r WHERE r.sender_id=j.sender_id AND r.reason LIKE ?
                             AND r.created_at>=?)""",
        (RECENT_JOBS, store_id, since.timestamp(), LIKE, since.isoformat()))]


def candidates(module, db, store_id, now=None):
    now = now or datetime.now(module.sales_intelligence.BAGHDAD)
    since = now - timedelta(hours=WINDOW_HOURS)
    cutoff = since.isoformat()
    senders = [row[0] for row in db.execute(
        """SELECT sender_id FROM human_reviews WHERE store_id=? AND status='pending' AND reason LIKE ? AND created_at>=?
           GROUP BY sender_id ORDER BY MIN(id)""", (store_id, LIKE, cutoff))]
    found = []
    for sender_id in dict.fromkeys(senders + _lost_retries(db, store_id, since)):
        if db.execute("SELECT 1 FROM ai_jobs WHERE sender_id=? AND status IN ('queued','running')", (sender_id,)).fetchone():
            continue
        latest = module.latest_incoming_message(db, sender_id)
        if not latest or str(latest.get('created_at') or '') < cutoff or latest.get('message_type') == 'sticker':
            continue
        if _answered(module, db, sender_id, latest['id']):
            continue
        # Another open review (complaint, order change, cancellation) belongs to staff.
        if db.execute("SELECT 1 FROM human_reviews WHERE sender_id=? AND status='pending' AND COALESCE(reason,'') NOT LIKE ?"
                      " AND COALESCE(reason,'')<>? AND NOT (created_at<? AND (reason LIKE ? OR reason LIKE ? OR reason LIKE ?))",
                      (sender_id, LIKE, CHECKOUT_REASON, cutoff, *OWN_NOTES)).fetchone():
            continue
        if not module.is_platform_ai_enabled(db, store_id, sender_id=sender_id) or not module.is_customer_ai_enabled(db, sender_id):
            continue
        used, queued = _attempts(db, sender_id, latest['id'])
        if used < MAX_ATTEMPTS:
            found.append((sender_id, latest['id'], queued))
    return found


def close_answered(module, db, store_id):
    """The outage note is done once the customer has an answer."""
    for review_id, sender_id in db.execute(
            "SELECT id,sender_id FROM human_reviews WHERE store_id=? AND status='pending' AND reason LIKE ?",
            (store_id, LIKE)).fetchall():
        latest = module.latest_incoming_message(db, sender_id)
        if latest and _answered(module, db, sender_id, latest['id']):
            db.execute("UPDATE human_reviews SET status='reviewed',replied_at=? WHERE id=?",
                       (module.now_baghdad_iso(), review_id))
    db.commit()


def _staff_answered(module, db, store_id, sender_id, now):
    """Staff answered from the Facebook app meanwhile: nothing is waiting, and the note is done."""
    latest = module.latest_incoming_message(db, sender_id)
    if not module.staff_sale._page_replies(db, store_id, sender_id, latest['created_at'], now.isoformat()):
        return False
    db.execute("UPDATE human_reviews SET status='reviewed',replied_at=? WHERE sender_id=? AND store_id=? AND status='pending'"
               " AND reason LIKE ?", (module.now_baghdad_iso(), sender_id, store_id, LIKE))
    db.commit()
    return True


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
        if response.status_code == 200:
            module.ai_transport.reset_billing_cooldown()
            return True
        return False
    except module.requests.RequestException:
        return False


def credit_out(module, db):
    """Owner's rule: no credit, no automatic message of any kind. Asks the service once a minute."""
    global _last_probe, _started
    refused = module.ai_transport.credit_refused()
    if not refused and not _started:
        # A restart forgets that the credit ran out; the customers still waiting for it say so.
        since = datetime.now(module.sales_intelligence.BAGHDAD) - timedelta(hours=WINDOW_HOURS)
        refused = db.execute("SELECT 1 FROM human_reviews WHERE status='pending' AND reason LIKE ? AND created_at>=? LIMIT 1",
                             (f'%{CREDIT_REASON}', since.isoformat())).fetchone() is not None
        if refused:
            module.ai_transport.remember_credit_refused()
    _started = True
    if not refused:
        return False
    if time.monotonic() - _last_probe < PROBE_SECONDS:
        return True
    _last_probe = time.monotonic()
    return not service_is_back(module, db)


def tick(module, db, store_id, now=None):
    now = now or datetime.now(module.sales_intelligence.BAGHDAD)
    close_answered(module, db, store_id)
    if now.hour in QUIET_HOURS or module.get_app_setting('sales_outage_recovery_enabled', '1', db, store_id) == '0':
        return 0
    waiting = candidates(module, db, store_id, now)
    if not waiting or not service_is_back(module, db):
        return 0
    place = 0
    for sender_id, incoming_id, used in waiting:
        if place >= BATCH:
            break
        if _staff_answered(module, db, store_id, sender_id, now):
            continue
        route = module.sales_runtime_live.route(db, sender_id)
        module.ai_jobs.enqueue(
            db, store_id, sender_id, 'resume',
            dict(incoming_id=incoming_id, control_revision=route['control_revision'] if route else None,
                 outage_recovery=True),
            f'outage:{incoming_id}:{used + 1}', delay=place * 5)
        place += 1
    print(f'[OutageRecovery] store={store_id} queued={place}', flush=True)
    return place


def loop(module, interval=120):
    while True:
        time.sleep(interval)
        try:
            with module.app.app_context():
                db = module.get_db()
                stores = [row[0] for row in db.execute(
                    """SELECT store_id FROM human_reviews WHERE status='pending' AND reason LIKE ?
                       UNION SELECT store_id FROM ai_jobs WHERE rowid>(SELECT COALESCE(MAX(rowid),0)-? FROM ai_jobs)
                         AND kind='sales_runtime'""", (LIKE, RECENT_JOBS))]
                for store_id in stores:
                    token = module._current_store_id.set(store_id)
                    try:
                        tick(module, db, store_id)
                    finally:
                        module._current_store_id.reset(token)
        except Exception as exc:
            print(f'[OutageRecovery] {type(exc).__name__}', flush=True)
