"""Indexes and narrow state reads used by the staff inbox."""
import json
import re
import sqlite3

try:
    from .checkout import normalized as _norm_text
except ImportError:
    from checkout import normalized as _norm_text

PRIORITY_RANK = {
    'hot_checkout': 4,
    'buying_question': 3,
    'service': 2,
    'normal': 1,
}
HOT_CHECKOUT_REASON = '🔥 حجز جاهز: الزبون أرسل الرقم/العنوان'

_TRIVIAL_MSG_RE = re.compile(
    r'^(?:(?:ال)?سلام\s+عليكم(?:\s+ورحم[هة]\s+الله(?:\s+وبركات[هة])?)?|سلام|مرحبا|هلو|هلا|اهلا|'
    r'صباح\s+الخير|مساء\s+الخير|شكرا|شكراً|مشكور[هة]?|يسلمو|تسلم(?:ين)?|يعطيكم?\s+العافي[هة]|'
    r'تمام|اوكي?|ماشي|زين|نعم|اي|اوكي\s+شكرا|👍|❤️|❤|🌷|🌹|🙏|🌸|😊|😍|👌)+[\s.!؟?،]*$'
)
_SERVICE_HINT_RE = re.compile(
    r'order_tracking|exchange_or_return|order_cancellation|خدم[هة]\s+مطلوب[هة]|'
    r'تتبع|شكوى|ما\s*وصل|تاخر|تأخر|الغاء|الغي|استبدال|تبديل|ارجاع|ترجيع|رفض\s+الطلب'
)
_BUYING_Q_RE = re.compile(
    r'معلوم[هة]\s+منتج\s+ناقص[هة]|unanswered_product_question|'
    r'(?<!\w)(?:سعر|بكم|شكد|اشكد|بشكد|بيش|متوفر|موجود|قياس|مقاس|سايز|عمر|الوان|لون|توصيل|شحن|قماش|خام|عرض|خصم|قطعتين)(?!\w)'
)

INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_reviews_sender_status ON human_reviews(sender_id,status,id)",
    "CREATE INDEX IF NOT EXISTS idx_problems_sender_status ON problem_reports(sender_id,status,id)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_sender_status_created ON ai_jobs(sender_id,status,created_at)",
    "CREATE INDEX IF NOT EXISTS idx_interests_sender_seen ON customer_product_interests(sender_id,last_seen_at)",
    "CREATE INDEX IF NOT EXISTS idx_orders_sender_created ON orders(sender_id,created_at)",
    "CREATE INDEX IF NOT EXISTS idx_messages_incoming_image ON messages(sender_id,id) WHERE direction='incoming' AND (message_type='image' OR image_url IS NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_messages_ad ON messages(sender_id,id) WHERE ad_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_messages_ref ON messages(sender_id,id) WHERE ref IS NOT NULL",
)

TECHNICAL_REVIEW = "(COALESCE(hr.reason,'') LIKE '%exception:%' OR COALESCE(hr.reason,'') LIKE '%provider_http_%' OR COALESCE(hr.reason,'') LIKE '%Image analysis service failure:%' OR COALESCE(hr.reason,'') LIKE '%empty_reply%' OR COALESCE(hr.reason,'') LIKE '%could not produce a reply%')"


def priority_rank(priority):
    return PRIORITY_RANK.get(str(priority or 'normal').strip().lower(), 1)


def has_priority_column(db):
    try:
        cols = {row[1] for row in db.execute('PRAGMA table_info(human_reviews)').fetchall()}
        return 'priority' in cols
    except sqlite3.Error:
        return False


def review_priority_case_sql(alias='hr', *, has_col=True):
    prefix = f'{alias}.' if alias else ''
    reason_col = f"COALESCE({prefix}reason,'')"
    if has_col:
        prio_expr = f"COALESCE(NULLIF({prefix}priority,''), CASE WHEN {reason_col} LIKE '%🔥 حجز جاهز%' THEN 'hot_checkout' ELSE 'normal' END)"
    else:
        prio_expr = f"CASE WHEN {reason_col} LIKE '%🔥 حجز جاهز%' THEN 'hot_checkout' ELSE 'normal' END"
    return f"CASE {prio_expr} WHEN 'hot_checkout' THEN 4 WHEN 'buying_question' THEN 3 WHEN 'service' THEN 2 ELSE 1 END"


def classify_review_priority(text='', reason=''):
    try:
        from .sales_runtime.purchase_signal import purchase_signal
    except ImportError:
        from account_app.sales_runtime.purchase_signal import purchase_signal
    raw_reason = str(reason or '')
    if HOT_CHECKOUT_REASON in raw_reason or '🔥 حجز جاهز' in raw_reason:
        return 'hot_checkout'
    if purchase_signal(str(text or '')):
        return 'hot_checkout'
    combined = _norm_text(f'{text or ""} {raw_reason}')
    if _SERVICE_HINT_RE.search(combined):
        return 'service'
    if _BUYING_Q_RE.search(combined):
        return 'buying_question'
    return 'normal'


def is_trivial_global_off_message(text='', media_kind='text'):
    if media_kind == 'sticker':
        return True
    raw = str(text or '').strip()
    if not raw:
        return media_kind in {'sticker', 'text'}
    clean = _norm_text(raw)
    if _TRIVIAL_MSG_RE.fullmatch(clean):
        return True
    # Pure emoji / punctuation without letters or digits
    if not re.search(r'[\u0621-\u064aA-Za-z0-9]', clean):
        return True
    return False


def upsert_ai_disabled_review(db, ev, *, global_off=False, reason_fallback='', now='', candidates=None, commit=True):
    """Update an existing pending review or create one so no message is dropped silently."""
    sender_id = (ev or {}).get('sender_id')
    if not sender_id:
        return None
    text = str((ev or {}).get('text') or '').strip()
    media_kind = str((ev or {}).get('message_type') or (ev or {}).get('media_kind') or 'text').strip()
    store_id = (ev or {}).get('store_id') or 'default'
    has_prio = has_priority_column(db)
    prio = classify_review_priority(text, reason_fallback)
    if prio == 'hot_checkout':
        reason = HOT_CHECKOUT_REASON
    else:
        reason = reason_fallback or (
            'AI متوقف (ai_globally_disabled); رسالة جديدة من الزبون تحتاج تدخل بشري'
            if global_off else
            'AI متوقف (ai_disabled_for_conversation); رسالة جديدة من الزبون تحتاج تدخل بشري'
        )
    select_cols = 'id, reason, priority, message_text' if has_prio else 'id, reason, message_text'
    existing = db.execute(
        f"SELECT {select_cols} FROM human_reviews WHERE sender_id=? AND status='pending' ORDER BY id DESC LIMIT 1",
        (sender_id,),
    ).fetchone()
    if existing:
        if global_off and is_trivial_global_off_message(text, media_kind):
            return existing['id']
        old_prio = existing['priority'] if has_prio else classify_review_priority('', existing['reason'])
        new_prio = prio if priority_rank(prio) >= priority_rank(old_prio) else (old_prio or 'normal')
        new_reason = existing['reason']
        if prio == 'hot_checkout' and HOT_CHECKOUT_REASON not in str(new_reason or ''):
            new_reason = HOT_CHECKOUT_REASON
        elif priority_rank(prio) > priority_rank(old_prio):
            new_reason = reason
        new_text = text or existing['message_text'] or ''
        if has_prio:
            db.execute(
                "UPDATE human_reviews SET message_text=?, created_at=?, priority=?, reason=? WHERE id=?",
                (new_text, now, new_prio, new_reason, existing['id']),
            )
        else:
            db.execute(
                "UPDATE human_reviews SET message_text=?, created_at=?, reason=? WHERE id=?",
                (new_text, now, new_reason, existing['id']),
            )
        if commit:
            db.commit()
        return existing['id']
    cand_json = json.dumps(candidates or [], ensure_ascii=False)
    if has_prio:
        cur = db.execute(
            """INSERT INTO human_reviews
               (sender_id, message_text, image_url, candidates_json, reason, status, created_at, store_id, priority)
               VALUES (?,?,?,?,?,'pending',?,?,?)""",
            (sender_id, text, (ev or {}).get('image_url') or '', cand_json, reason, now, store_id, prio),
        )
    else:
        cur = db.execute(
            """INSERT INTO human_reviews
               (sender_id, message_text, image_url, candidates_json, reason, status, created_at, store_id)
               VALUES (?,?,?,?,?,'pending',?,?)""",
            (sender_id, text, (ev or {}).get('image_url') or '', cand_json, reason, now, store_id),
        )
    if commit:
        db.commit()
    return cur.lastrowid


def system_issue_sql(sender, last_time, reviewed_id):
    return f"""((SELECT COUNT(*) FROM human_reviews hr WHERE hr.sender_id={sender} AND hr.status='pending' AND {TECHNICAL_REVIEW}) +
         (SELECT COUNT(*) FROM ai_jobs j WHERE j.sender_id={sender} AND j.status='failed') +
         CASE WHEN (SELECT COUNT(*) FROM messages issue WHERE issue.sender_id={sender} AND issue.direction='outgoing'
             AND issue.id>COALESCE({reviewed_id},0)
             AND (issue.text LIKE 'هذه القطع المقترحة للحجز%' OR issue.text LIKE 'باقي نحدد لون%' OR issue.text LIKE 'أثبتلج%وحده، لو وياه%')
             AND datetime(issue.created_at)>=datetime({last_time},'-1 day')
             AND NOT EXISTS (SELECT 1 FROM orders done WHERE done.sender_id={sender} AND datetime(done.created_at)>=datetime(issue.created_at)))>=3 THEN 1 ELSE 0 END)"""


def init_db(db):
    for statement in INDEXES:
        db.execute(statement)


def attention_state(db, sender_id):
    """Read authoritative post-mutation badges without reloading the whole inbox."""
    has_prio = has_priority_column(db)
    prio_rank_sql = review_priority_case_sql('hr', has_col=has_prio)
    prio_sel = (
        f"(SELECT COALESCE(NULLIF(hr.priority,''),'normal') FROM human_reviews hr WHERE hr.sender_id=? AND hr.status='pending' ORDER BY {prio_rank_sql} DESC, hr.id DESC LIMIT 1)"
        if has_prio else "'normal'"
    )
    issues = system_issue_sql('c.sender_id', "COALESCE((SELECT created_at FROM messages WHERE sender_id=c.sender_id ORDER BY id DESC LIMIT 1),c.last_seen_at,'')", 'c.inbox_reviewed_message_id')
    params = (sender_id,) * (8 if has_prio else 7)
    row = db.execute(f"""SELECT
        (SELECT COUNT(*) FROM human_reviews WHERE sender_id=? AND status='pending') pending_reviews_count,
        (SELECT COUNT(*) FROM problem_reports WHERE sender_id=? AND COALESCE(status,'open') IN ('open','needs_attention')) problem_count,
        (SELECT hr.reason FROM human_reviews hr WHERE hr.sender_id=? AND hr.status='pending' ORDER BY {prio_rank_sql} DESC, hr.id DESC LIMIT 1) human_review_reason,
        {prio_sel} human_review_priority,
        (SELECT reason FROM problem_reports WHERE sender_id=? AND COALESCE(status,'open') IN ('open','needs_attention') ORDER BY id DESC LIMIT 1) problem_reason,
        (SELECT COUNT(*) FROM ai_jobs WHERE sender_id=? AND status='failed') failed_jobs,
        (SELECT json_extract(result,'$.error') FROM ai_jobs WHERE sender_id=? AND status='failed' ORDER BY created_at DESC LIMIT 1) ai_job_error,
        {issues} system_issue_count
        FROM customers c WHERE c.sender_id=?
        """, params).fetchone()
    if row is None:
        return {}
    state = dict(row)
    state['human_attention_count'] = state['pending_reviews_count'] + state['problem_count']
    state['human_service_count'] = state['human_attention_count'] - db.execute(
        f"SELECT COUNT(*) FROM human_reviews hr WHERE hr.sender_id=? AND hr.status='pending' AND {TECHNICAL_REVIEW}", (sender_id,)).fetchone()[0]
    return state
