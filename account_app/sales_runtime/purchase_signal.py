"""Detect explicit purchase intent or delivery contact details and auto-resume eligibility."""
import re
import sqlite3

from .. import checkout, delivery_state
from .contact import LOCAL_MOBILE, declarations
from .settings import store_flag_enabled

_BIDI_RE = re.compile(r'[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]')
_LOCAL_MOBILE_ANY = re.compile(r'(?<!\d)7(?:[ \t\-]*\d){9}(?!\d)')
_LANDMARK_OR_STREET_RE = re.compile(
    r'(?<!\w)(?:قرب|مقابل|مقابيل|خلف|مجاور|بجانب|بجوار|شارع|محل[هة]\s*\d+|زقاق\s*\d+)\s+'
    r'(?!الله(?:\s|$)|كم(?:\s|$))[\u0621-\u064a0-9]{2,}'
)
_DISTRICT_WORD_RE = re.compile(
    r'(?<!\w)(?:حي|منطق[هة]|قضاء|ناحي[هة]|مجمع)\s+'
    r'(?!الله(?:\s|$)|كم(?:\s|$))[\u0621-\u064a0-9]{2,}'
)
_SHIPPING_OR_LOCATION_Q_RE = re.compile(
    r'[؟?]|(?<!\w)(?:شكد|كم|بشكد|بيش|شلون|وين|اين|عندكم|اكو|توصلون|توصيل|شحن|محلكم|مكانكم|موقعكم|عنوانكم)(?!\w)'
)
_NEGATED_CONFIRM_RE = re.compile(
    r'(?<!\w)(?:لا|ما|مو|ماريد|ما\s*اريد|لا\s*اريد|بدون|بلا)\s*(?:ت?ثبت\w*|ت?حجز\w*|احجز\w*|اطلب\w*|تسجل\w*)(?!\w)'
    r'|(?<!\w)(?:شلون|كيف|اكدر|اگدر|يصير|ممكن|اذا|لو)\s+(?:احجز|اثبت|اطلب|اشتري)(?!\w)'
)
_EXPLICIT_CONFIRM_RE = re.compile(
    r'(?<!\w)(?:ثبتي(?:لي|ه|ها|هن|هم)?|ثبت(?:لي|يلي|ولي|وا)?|ا?حجزي(?:لي|لنا|ه|ها|هن|هم)?|'
    r'احجز(?:يلي|ي|لي|ولي|وا)?|سجلي(?:لي|ه|ها)?\s+(?:ال)?(?:طلب|حجز)|'
    r'اكدي(?:لي)?\s+(?:ال)?(?:طلب|حجز)|'
    r'اريد\s+(?:اطلب|احجز|اثبت|اشتري)|'
    r'(?:تمام|اوكي?|ماشي|اي|نعم)\s+(?:ثبت|احجز|اطلب)(?:ي|لي|يلي|وا|ولي)?)(?!\w)'
)

RESUMABLE_PAUSE_REASONS = frozenset({
    'sales_runtime_review',
    'unanswered_product_question',
    'reply_consultation_unresolved',
    'image_unresolved',
    'pending_image_review',
    'transient_service_failure',
})

BLOCKED_PAUSE_REASONS = frozenset({
    'manual',
    'customer_requested_human',
})

BLOCKED_HANDOFF_REASONS = frozenset({
    'order_tracking',
    'order_follow_up',
    'exchange_or_return',
    'booked_cart_requires_order_change_service',
    'delivery_needs_check',
    'customer_requested_human',
    'manual',
})
BLOCKED_HANDOFF_PREFIXES = ('order_cancellation',)


def _has_phone(text: str) -> bool:
    if checkout.phone_number(text):
        return True
    digits_text = str(text or '').translate(checkout.DIGITS)
    if LOCAL_MOBILE.fullmatch(checkout.normalized(digits_text).strip(' .،,:')):
        return True
    for line in digits_text.splitlines():
        if _LOCAL_MOBILE_ANY.search(line) and 'http' not in line.lower():
            return True
    return False


def _has_address(text: str) -> bool:
    clean = checkout.normalized(text)
    if not clean or 'http://' in clean or 'https://' in clean:
        return False
    parsed = declarations(text, {})
    if parsed.get('phone') or parsed.get('address'):
        return True
    if parsed.get('province') and not _SHIPPING_OR_LOCATION_Q_RE.search(clean):
        return True
    if not _SHIPPING_OR_LOCATION_Q_RE.search(clean):
        if checkout.has_shipping_landmark(text):
            return True
        if _LANDMARK_OR_STREET_RE.search(clean) or _DISTRICT_WORD_RE.search(clean):
            return True
    return False


def purchase_signal(text: str) -> str | None:
    """Return 'contact', 'confirm', or None."""
    raw = _BIDI_RE.sub('', str(text or '')).strip()
    if not raw:
        return None
    if _has_phone(raw) or _has_address(raw):
        return 'contact'
    clean = checkout.normalized(raw)
    if _NEGATED_CONFIRM_RE.search(clean):
        return None
    if checkout.explicit_purchase(raw) or _EXPLICIT_CONFIRM_RE.search(clean):
        return 'confirm'
    return None


def is_blocked_handoff(reason: str | None) -> bool:
    val = str(reason or '').strip()
    if not val:
        return False
    return val in BLOCKED_HANDOFF_REASONS or val.startswith(BLOCKED_HANDOFF_PREFIXES)


def _staff_replied_after_review(db, store_id: str, sender_id: str, scope_key: str | None,
                                pause_updated_at: str = '') -> bool:
    last_review_at = ''
    try:
        row = db.execute(
            'SELECT MAX(created_at) FROM human_reviews WHERE sender_id=? AND store_id=?',
            (sender_id, store_id),
        ).fetchone()
        if row and row[0]:
            last_review_at = str(row[0])
    except sqlite3.Error:
        try:
            row = db.execute(
                'SELECT MAX(created_at) FROM human_reviews WHERE sender_id=?',
                (sender_id,),
            ).fetchone()
            if row and row[0]:
                last_review_at = str(row[0])
        except sqlite3.Error:
            last_review_at = ''

    cutoff = max(last_review_at, str(pause_updated_at or ''))
    # Check dashboard/Zernio outgoing staff messages.
    try:
        staff_row = db.execute(
            f"""SELECT created_at FROM messages
                WHERE sender_id=? AND direction='outgoing'
                  AND json_extract(CASE WHEN json_valid(raw_payload) THEN raw_payload ELSE '{{}}' END,
                                   '$.sender_type')='staff'
                  AND {delivery_state.ANSWERED_SQL}
                ORDER BY id DESC LIMIT 1""",
            (sender_id,),
        ).fetchone()
        if staff_row and staff_row[0]:
            if not cutoff or str(staff_row[0]) >= cutoff:
                return True
    except sqlite3.Error:
        pass

    # Check runtime staff events (for direct Entrypoint usage).
    if scope_key:
        try:
            staff_ev = db.execute(
                "SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND actor='staff'",
                (scope_key,),
            ).fetchone()
            if staff_ev and staff_ev[0]:
                # If a staff event set control_mode='human', treat as staff-owned.
                op = db.execute(
                    "SELECT 1 FROM sales_v2_operations WHERE scope=? AND operation_key=?",
                    (scope_key, f'staff:{staff_ev[0]}'),
                ).fetchone()
                if op:
                    return True
        except sqlite3.Error:
            pass
    return False


def can_auto_resume(db, store_id: str, sender_id: str, scope_key: str | None,
                    state: dict | None, text: str, *, require_pause_row: bool = False) -> str | None:
    """Return the purchase signal ('contact' or 'confirm') if auto-resume is permitted, else None."""
    if not store_flag_enabled(db, store_id, 'sales_purchase_resume_enabled', default=True):
        return None
    sig = purchase_signal(text)
    if not sig:
        return None
    st = state if isinstance(state, dict) else {}
    if is_blocked_handoff(st.get('handoff_reason')):
        return None

    pause_reason = ''
    pause_updated_at = ''
    has_pause_table = False
    try:
        prow = db.execute(
            'SELECT reason, updated_at FROM conversation_pause_state WHERE sender_id=?',
            (sender_id,),
        ).fetchone()
        has_pause_table = True
        if prow:
            pause_reason = str(prow[0] or '').strip()
            pause_updated_at = str(prow[1] or '').strip()
    except sqlite3.Error:
        has_pause_table = False

    if pause_reason and pause_reason != 'enabled':
        if pause_reason in BLOCKED_PAUSE_REASONS or pause_reason not in RESUMABLE_PAUSE_REASONS:
            return None
    elif require_pause_row:
        # Customer AI is disabled with no resumable pause_reason recorded -> treat as manual.
        return None
    else:
        state_pause = str(st.get('pause_reason') or '').strip()
        if state_pause:
            if state_pause in BLOCKED_PAUSE_REASONS or state_pause not in RESUMABLE_PAUSE_REASONS:
                return None
        elif has_pause_table and not st.get('pending_questions') and not st.get('handoff_reason'):
            # If no pause_reason or pending_questions exist and control_mode='human' wasn't from a resumable flow,
            # check if a pending human review exists with a blocked reason.
            pass

    if _staff_replied_after_review(db, store_id, sender_id, scope_key, pause_updated_at=pause_updated_at):
        return None
    return sig
