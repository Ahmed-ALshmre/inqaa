"""Objection handling and dry-reply guard, built only on recorded store data."""
import re

from .. import checkout

_KINDS = (
    ('price', r'غالي|غاليه|غالية|خصم|تخفيض|ارخص|نزل(?:ي|ولي|يلي)?\s+(?:ال)?سعر|مراعا'),
    ('quality', r'(?:مو|ما\s*تجي)\s+(?:نفس|مثل)\s+(?:ال)?صور|خايف[هة]?\s+(?:من\s+)?(?:ال)?(?:جود[هة]|خام)|الجود[هة]|اصلي'),
    ('size_worry', r'(?:خايف[هة]?|اخاف).{0,25}(?:قياس|يجي|يرهم|صغير|كبير|ضيق)|(?:قياس).{0,20}(?:ما\s*يجي|ما\s*يرهم)'),
    ('later', r'(?<!\w)(?:افكر|بعدين|اشوف\s+وارد|اراجع|اسال\s+(?:ابو|زوج|رجل))'),
    ('competitor', r'(?:محل|صفح[هة]|غيركم|غيرج).{0,25}(?:ارخص|اقل|احسن)'),
)
_RULES = {
    'price': 'اشرحي العرض الحقيقي المسجل (مثل القطعتين) واقترحي قطعة ثانية تقلل سعر القطعة. ممنوع اختراع خصم أو رقم غير مسجل.',
    'quality': 'طمنيها: الفحص كدام المندوب قبل الدفع، وإذا ما ناسبت ترجع ويا المندوب بلا دفع.',
    'size_worry': 'اسألي سؤال واحد عن جسم الطفل أو استعملي معلومة القصّة المسجلة فقط، واذكري الفحص قبل الدفع. لا تضمني الملاءمة.',
    'later': 'جملة لطيفة بلا ضغط، واعرضي حجز القطعة بالقياس المختار.',
    'competitor': 'اذكري ميزة حقيقية واحدة من بيانات القطعة ثم الفحص قبل الدفع. لا تذمي غيرنا.',
}
_CORRECTION_RE = re.compile(
    r'(?<!\w)(?:مو\s+قصدي|ما\s*قصدت|مو\s+هذا|مو\s+هاي|مو\s+هيج|غلط(?:تي)?|ما\s*فهمتي(?:ني)?|مو\s+هالشي|قصدي)(?!\w)'
)
_ACK_RE = re.compile(r'اسف|آسف|عذر|فهمتج|فهمتك|صح(?:يح)?|تمام\s+فهمت|حقج|حقك|هسه\s+فهمت')
_HELPFUL_RE = re.compile(
    r'[؟?]|\d|متوفر|موجود|عدنا|تكدر|تگدر|دزي|دزيلي|دزلي|ارسل|اقترح|بديل|\{\{'
)


def detect(text: str) -> str | None:
    clean = checkout.normalized(text)
    for kind, pattern in _KINDS:
        if clean and re.search(pattern, clean):
            return kind
    return None


def is_correction(text: str) -> bool:
    return bool(_CORRECTION_RE.search(checkout.normalized(text)))


def guidance(text: str, known_facts: dict | None = None) -> str:
    notes = []
    kind = detect(text)
    if kind:
        notes.append(_RULES[kind])
    if is_correction(text):
        notes.append('الزبون يصحح فهمك: ابدئي باعتراف قصير ثم الصحيح.')
    purpose = (known_facts or {}).get('purpose')
    if purpose:
        notes.append(f'اربطي فائدة واحدة حقيقية من بيانات القطعة بغرض الزبون ({purpose}) ولا تكرري نفس الفائدة.')
    return ' '.join(notes)


def dry_reason(reply: str, customer_message: str, asked_topics=()) -> str:
    """Why a reply is a dead end, or '' when it moves the sale forward."""
    clean = checkout.normalized(reply)
    if not clean:
        return ''
    if is_correction(customer_message) and not _ACK_RE.search(clean):
        return 'الزبون صحّح فهمك والرد ما اعترف بالتصحيح'
    if not asked_topics and len(clean.split()) <= 5 and not _HELPFUL_RE.search(reply) and detect(customer_message):
        return 'الرد جملة مقطوعة بلا جواب ولا اقتراح ولا سؤال'
    if len(clean.split()) <= 5 and clean.startswith('الفحص') and not re.search(r'فحص|استلام|ارجع|مندوب', checkout.normalized(customer_message)):
        return 'الرد جملة إجرائية ما إلها علاقة بسؤال الزبون'
    return ''


_SOCIAL_PROOF_RE = re.compile(
    r'(?:و)?(?:هذا\s+|هاي\s+)?(?:الموديل\s+)?من\s+(?:أكثر|اكثر)\s+(?:الموديلات\s+)?(?:المطلوب[هة]?|طلب[اً]?|مبيعا?ً?)[^.،!؟?\n]*[.،!]?\s*'
)


def strip_unverified_social_proof(text: str, verified: bool) -> str:
    if verified:
        return text
    cleaned = _SOCIAL_PROOF_RE.sub('', str(text or '')).strip(' ،,')
    return cleaned or text
