"""Leave a sale to the person who closed it.

Staff often answer from the Facebook app while the AI is off, and those replies are not in our
message log. Once the AI is on again it saw only the customer's half and answered a thank-you
as if it were a new question about an old picture.
"""
import hashlib
import re
from datetime import datetime, timedelta

from . import checkout, delivery_state, zernio

REASON = 'الموظف مكمّل الحجز بهاي المحادثة؛ الزبون كتب رسالة جديدة تحتاج رد الموظف'
WINDOW_DAYS = 7  # A sale staff confirmed in writing.
UNCONFIRMED_DAYS = 3  # Only the silence after the number suggests staff took it.
AI_OFF = ('ai_globally_disabled', 'store_ai_off')
SHORT_SWITCH = timedelta(minutes=30)
CONFIRMED = re.compile(
    r'(?<!ما\s)(?<!اذا\s)(?<!لو\s)(?<!\w)تم\s+(?:ال)?حجز(?:ج|ك|كم)?(?!\w)(?!\s*[؟?])|تم\s+تثبيت\s+(?:حجز|طلب|الحجز|الطلب)|ثبتنا?(?:لج|لك)?\s+(?:حجز|طلب|الحجز|الطلب)'
    r'|لمن\s+يوصل(?:كم|ج|ك)\s+الطلب|من\s+القلب\s+على\s+طلب|طلبكم\s+فحصناه')
# Words that close the talk: nothing to answer, nothing for staff to do.
CLOSING = re.compile(
    r'(?:(?:شكرا|شكرن|مشكور(?:[هة]|ين)?|يسلمو+|تسلم(?:ين|ون)?|عاشت\s+(?:ايد(?:ج|ك|كم|يكم))|ممنون(?:[هة]|ين)?|تمام|اوكي?|ماشي|زين|خوش|'
    r'ان\s*شاء\s*الله|انشاء?\s*الله|الله|يبارك|يخلي(?:ج|ك|كم)|يحفظ(?:ج|ك|كم)|يوفق(?:ج|ك|كم)|يسلم(?:ج|ك|كم)|يعطي(?:ج|ك|كم)|العافي[هة]|'
    r'بي(?:ج|ك|كم)|بارك|هلا|حبيبتي|حبيبي|عيني|عيوني|حياتي|عمري|وردة?|ورده|جزيلا|الج|الك|الكم|على|راسي|و)(?:\s+|$))+')


def phone_in(text):
    """Also «٧٨٠١٢٣٤٥٦٧» without its zero, exactly as checkout accepts it."""
    from .sales_runtime.contact import LOCAL_MOBILE
    return checkout.phone_number(text) or any(
        LOCAL_MOBILE.fullmatch(checkout.normalized(line).strip(' .،,:')) for line in str(text or '').splitlines())


def is_closing(text):
    if re.search(r'[؟?]', str(text or '')):
        return False
    clean = re.sub(r'[^\w\s]|_', ' ', checkout.normalized(text))
    clean = re.sub(r'\s+', ' ', clean).strip()
    return not clean or bool(CLOSING.fullmatch(clean))


def _page_replies(db, store_id, sender_id, since, cutoff):
    """What staff wrote in the Facebook app after `since` (zernio.PAGE_REPLY_DAYS at most), read only."""
    try:
        row = db.execute('SELECT account_id FROM zernio_conversations WHERE sender_id=? AND store_id=?',
                         (sender_id, store_id)).fetchone()
    except Exception:
        return []
    if not row:
        return []
    from .sales_runtime.store import Scope
    start = datetime.fromisoformat(zernio.event_time(since)).timestamp()
    return [text for moment, text in zernio.external_page_replies(
        db, Scope(store_id, 'zernio', row['account_id'], sender_id), cutoff) if moment > start]


def closed_by_staff(db, store_id, sender_id, incoming_id):
    """The customer gave a phone number, no order of ours followed, and a person took it from there."""
    current = db.execute("""SELECT id,text,ad_id,created_at FROM messages WHERE id=? AND sender_id=? AND store_id=?
                            AND direction='incoming'""", (incoming_id, sender_id, store_id)).fetchone()
    if not current or current['ad_id'] or phone_in(current['text']):
        return False  # A new advert, or a new number, starts a new purchase.
    try:
        since = (datetime.fromisoformat(current['created_at']) - timedelta(days=WINDOW_DAYS)).isoformat()
    except (TypeError, ValueError):
        return False
    rows = db.execute(f"""SELECT id,direction,text,ad_id,created_at,json_extract(CASE WHEN json_valid(raw_payload) THEN raw_payload
            ELSE '{{}}' END,'$.sender_type') AS sender_type FROM messages
        WHERE sender_id=? AND store_id=? AND id<? AND created_at>=? AND {delivery_state.VISIBLE_SQL} ORDER BY id""",
        (sender_id, store_id, incoming_id, since)).fetchall()
    phones = [r for r in rows if r['direction'] == 'incoming' and phone_in(r['text'])]
    if not phones:
        return False
    phone = phones[-1]
    later = [r for r in rows if r['id'] >= phone['id']]
    if any(r['direction'] == 'incoming' and r['ad_id'] and r['id'] > phone['id'] for r in later):
        return False
    if db.execute('SELECT 1 FROM orders WHERE sender_id=? AND store_id=? AND created_at>=? LIMIT 1',
                  (sender_id, store_id, phones[0]['created_at'])).fetchone():
        return False  # Our own order: the usual path knows its details.
    replies = [r for r in later if r['direction'] == 'outgoing']
    confirmed = lambda text: bool(CONFIRMED.search(checkout.normalized(text)))
    if any(confirmed(r['text']) for r in replies):
        return True
    page = _page_replies(db, store_id, sender_id, phone['created_at'], current['created_at'])
    if any(map(confirmed, page)):
        return True
    if any(r['sender_type'] != 'staff' for r in replies):
        return False  # The bot carried on after the number, so it knows this talk.
    keys = [hashlib.sha256(f"{store_id}:{sender_id}:{kind}:{r['id']}".encode()).hexdigest()  # ai_jobs.enqueue
            for r in later if r['direction'] == 'incoming' for kind in ('webhook', 'sales_runtime')]
    marks = ','.join('?' * len(keys))
    results = [row[0] or '' for row in db.execute(
        f"SELECT result FROM ai_jobs WHERE sender_id=? AND dedupe_key IN ({marks})", (sender_id, *keys))]
    if not any(mark in result for result in results for mark in AI_OFF):
        return False
    # Off for a few minutes and nobody from staff wrote: the bot may still finish this sale.
    waited = datetime.fromisoformat(current['created_at']) - datetime.fromisoformat(phone['created_at'])
    return waited <= timedelta(days=UNCONFIRMED_DAYS) and (bool(page) or waited >= SHORT_SWITCH)


def guard(module, db, store_id, sender_id, incoming_id):
    """A finished job result when staff own the sale, or None to answer as usual."""
    try:
        return _guard(module, db, store_id, sender_id, incoming_id)
    except Exception as exc:  # A broken check must never cost the customer their answer.
        db.rollback()
        print(f'[StaffSale] check failed: {type(exc).__name__}: {exc}', flush=True)
        return None


def _guard(module, db, store_id, sender_id, incoming_id):
    if (not incoming_id or module.get_app_setting('sales_staff_closed_sale_guard_enabled', '1', db, store_id) == '0'
            or not module.is_platform_ai_enabled(db, store_id, sender_id=sender_id)
            or not module.is_customer_ai_enabled(db, sender_id)
            or not closed_by_staff(db, store_id, sender_id, int(incoming_id))):
        return None
    latest = module.latest_incoming_message(db, sender_id)
    if not latest or latest.get('id') != int(incoming_id):
        return None  # A newer message has its own job.
    review_id = None
    if not is_closing(latest.get('text')) or latest.get('message_type') in {'image', 'video', 'audio'}:
        review_id = module.create_human_review(db, dict(latest, sender_id=sender_id), REASON, notify_telegram=False)
    db.execute('UPDATE sales_v2_live_routes SET handled_id=MAX(handled_id,?) WHERE sender_id=?', (int(incoming_id), sender_id))
    db.commit()
    return dict(ok=True, reason='staff_closed_sale', human_review_id=review_id)
