"""Last pass over a reply: one form of address per conversation, no question about a known age."""
import json
import re

from .. import checkout, child_fit, product_variants

# Whole words only. Forms that also describe the garment («تلبس من 5», «ترجع», «تجي») are left out.
_PAIRS = [
    ('تدللين', 'تدلل'), ('تحبين', 'تحب'), ('تريدين', 'تريد'), ('تكدرين', 'تكدر'), ('تگدرين', 'تگدر'),
    ('تقدرين', 'تقدر'), ('تشوفين', 'تشوف'), ('تختارين', 'تختار'), ('تفضلين', 'تفضل'),
    ('تفحصين', 'تفحص'), ('تتأكدين', 'تتأكد'), ('تدفعين', 'تدفع'), ('تحتاجين', 'تحتاج'),
    ('تأمرين', 'تأمر'), ('تقصدين', 'تقصد'), ('تفتحين', 'تفتح'), ('تكتبين', 'تكتب'),
    ('دزيلي', 'دزلي'), ('دزّيلي', 'دزّلي'), ('گوليلي', 'گوللي'), ('گليلي', 'گلي'), ('كوليلي', 'كوللي'),
    ('اطمئني', 'اطمئن'), ('شوفي', 'شوف'), ('اختاري', 'اختار'), ('إلج', 'إلك'), ('الج', 'الك'),
    ('عليج', 'عليك'), ('وياج', 'وياك'), ('عندج', 'عندك'), ('منج', 'منك'), ('يمج', 'يمك'), ('لج', 'لك'),
    ('طلبج', 'طلبك'), ('باسمج', 'باسمك'), ('براحتج', 'براحتك'), ('شحنتج', 'شحنتك'), ('عنوانج', 'عنوانك'),
    ('رقمج', 'رقمك'), ('قياسج', 'قياسك'), ('اختيارج', 'اختيارك'), ('ذوقج', 'ذوقك'), ('خدمتج', 'خدمتك'),
    ('بخدمتج', 'بخدمتك'), ('يهمج', 'يهمك'), ('عجبج', 'عجبك'), ('عجبتج', 'عجبتك'), ('يعجبج', 'يعجبك'),
    ('يناسبج', 'يناسبك'), ('أگلج', 'أگلك'), ('اگلج', 'اگلك'), ('أكلج', 'أكلك'), ('إياج', 'إياك'), ('ببالج', 'ببالك'), ('يوصلج', 'يوصلك'), ('نورتينا', 'نورتنا'), ('حابة', 'حاب'),
]
# «أثبتلج/نثبتلج/أشوفلج…»: a first-person verb plus "for you".
_FOR_YOU = (r'(?<!\w)([وف]?(?:[أانإ](?:ثبت|حجز|دز|شوف|رسل|كتب|عرض|ضيف|تأكد|فرز|جهز|حسب|سجل|بعث)'
            r'|دزيت|أرفقت|ارفقت|رسلت|ثبتت|حجزت))')
_GREET = r'((?:أهلاً|اهلا|أهلا|هلا|سهلاً|سهلا|مرحبا|نتشرف)\s+(?:والله\s+)?)'
_FEMALE_CALL = r'(?<!\w)(?:حبيبتي|حياتي)(?!\w)'
_MALE_CALL = r'(?<!\w)(?:أخي|اخي|أخوي|اخوي|أستاذ|استاذ|حبيبي)(?:\s+(?:الغالي|العزيز|الكريم))?(?!\w)'
_CONFIRMATION = re.compile(r'^\s*تم\s+(?:تثبيت|تسجيل|حجز|تأكيد|تاكيد)')

_ASK = r'(?:شكد|شگد|اشكد|كم|چم)'
_AGE_QUESTION = (
    r'(?:' + _ASK + r'\s+(?:(?:سنة|سنه)\s+)?(?:ال)?عمر(?:ه|ها|هم)?(?!\w)'
    r'|(?:ل?(?:أي|اي|يا))\s+عمر(?!\w)|(?:شنو|شنهو)\s+(?:هو\s+)?(?:ال)?عمر(?:ه|ها)?(?!\w)'
    r'|عمر(?:ه|ها)\s+' + _ASK + r'(?!\w))')
AGE_QUESTION = re.compile(_AGE_QUESTION)
_ANOTHER_CHILD = re.compile(r'(?:الثاني|الثانية|الثانيه|ثاني|اللخ|الآخر|الاخر|غير\s+(?:ال)?عمر)')
_NEW_CHILD = re.compile(r'(?<!\w)و?(?:ابني|بنتي|طفل|طفلي|اخوه|اخته|اختها|اخوها)(?!\w)|غير\s+(?:ال)?عمر')
_TELL = r'(?:بس\s+)?(?:(?:گوليلي|گوللي|گليلي|گلي|كوليلي|كوللي|خبريني|خبرني)\s+)?(?:بس\s+)?(?:فدوة\s+)?'


def used_address(text):
    """The form a sent text used: 'male', 'female', or '' when neutral or mixed."""
    text = str(text or '')
    word = lambda items: r'(?<!\w)و?(?:' + '|'.join(items) + r')(?!\w)'
    female = re.search(_FEMALE_CALL + '|' + word([f for f, _ in _PAIRS]) + '|' + _FOR_YOU + r'لج(?!\w)', text)
    # A bare masculine verb can have another subject, so only "you" endings count.
    male = re.search(r'(?<!\w)(?:أخي|اخي|أستاذ)(?!\w)|'
                     + word([m for _, m in _PAIRS if m.endswith('ك') or m in {'تدلل', 'دزلي', 'دزّلي', 'گوللي', 'كوللي'}])
                     + '|' + _FOR_YOU + r'لك(?!\w)', text)
    return '' if bool(female) == bool(male) else ('female' if female else 'male')


def align_address(text, gender):
    """Rewrite one reply to the conversation's form of address; approved receipts are untouched."""
    text = str(text or '')
    if gender not in {'male', 'female'} or _CONFIRMATION.match(text):
        return text
    male = gender == 'male'
    # «بيچ/إلچ» is the same feminine ending in another spelling.
    if male:
        text = re.sub(r'(?<=\w\w)چ(?!\w)', 'ج', text)
    for female_form, male_form in _PAIRS:
        old, new = (female_form, male_form) if male else (male_form, female_form)
        text = re.sub(r'(?<!\w)(و?)' + old + r'(?!\w)', lambda hit: hit[1] + new, text)
    text = re.sub(_FOR_YOU + ('لج' if male else 'لك') + r'(ياه|ياها|ه|ها|هم|هن)?(?!\w)',
                  lambda hit: hit[1] + ('لك' if male else 'لج') + (hit[2] or ''), text)
    # «بيج» is also a colour: only a greeting makes it "you".
    text = re.sub(_GREET + ('بيج' if male else 'بيك') + r'(?!\w)',
                  lambda hit: hit[1] + ('بيك' if male else 'بيج'), text)
    call, wrong, present = (('أخي', _FEMALE_CALL, _MALE_CALL) if male
                            else ('عيوني', _MALE_CALL, _FEMALE_CALL + r'|(?<!\w)(?:عيوني|عيني)(?!\w)'))
    def replace_call(hit):
        return '' if re.search(present, text[:hit.start()] + text[hit.end():]) else call
    if re.search(wrong, text):
        # Keep one form only; later repeats of the wrong one just disappear.
        first = re.search(wrong, text)
        text = (text[:first.start()] + replace_call(first)
                + re.sub(wrong, '', text[first.end():]))
        text = re.sub(r'[ \t]{2,}', ' ', text)
        text = re.sub(r'\s+([،,.؟?!])', r'\1', text)
        text = re.sub(r'^\s*[،,]\s*', '', text).strip()
    return text


def customer_texts(db, scope_key, limit=60):
    """Newest first."""
    return [json.loads(row[0]).get('text') or '' for row in db.execute(
        """SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message'
           ORDER BY id DESC LIMIT ?""", (scope_key, limit))]


def thanks_hint(texts):
    """«ممنون» / «ممنونة» shows the speaker's own form; used only when nothing clearer exists."""
    for text in texts:
        if hit := re.search(r'(?<!\w)ممنون(ة|ه)?(?!\w)', str(text or '')):
            return 'female' if hit[1] else 'male'
    return ''


def established_address(db, scope_key):
    """The form already used with this customer in delivered or queued replies."""
    for row in db.execute("""SELECT payload FROM sales_v2_outbox WHERE scope=? AND status<>'superseded'
                             ORDER BY id DESC LIMIT 30""", (scope_key,)):
        if form := used_address(json.loads(row[0]).get('text')):
            return form
    return ''


def known_ages(facts, texts):
    """Ages in months this customer already gave; empty when a new child was just mentioned."""
    current = texts[0] if texts else ''
    if _NEW_CHILD.search(current) and not product_variants.child_ages(current):
        return []
    months = [round(float(age) * 12) for age in product_variants.child_ages(current)]
    if not months:
        months = [child['age_months'] for child in (facts or {}).get('children') or [] if child.get('age_months')]
    if not months:
        # «6» then «سنوات» arrive as two messages.
        for newer, older in zip(texts[:11], texts[1:12]):
            if re.fullmatch(r'\s*[\d٠-٩]{1,2}\s*', older) and re.fullmatch(r'\s*(?:سنوات|سنه|سنة|سنين|اشهر|أشهر|شهر)\s*', newer):
                months = [round(float(age) * 12) for age in product_variants.child_ages(f'{older} {newer}')]
                break
    if not months:
        # «عمر ١١ الى ١٢ سنة» is one child between two sizes: the larger one has to fit.
        for text in texts[:12]:
            span = re.search(r'(?<!\d)(\d{1,2})\s*(?:سن[هة]\s*)?(?:الى|الي|لل?|-)\s*(\d{1,2})\s*(?:سنوات|سن[هة]|سنين)', checkout.normalized(text))
            if span and 0 < int(span[2]) - int(span[1]) <= 2:
                months = [int(span[2]) * 12]
                break
    return list(dict.fromkeys(months))


_BARE_AGES = re.compile(r'(?:(يلبس|تلبس|يلبسون|عمر\w*)\s+)?\d{1,2}(?:\s*و\s*\d{1,2}){0,2}')


def bare_ages(texts):
    """«يلبس 7 و8», or just «7» after our question: enough not to ask again, not enough to choose a size."""
    for text in texts[:12]:
        clean = checkout.normalized(text).strip()
        bare = _BARE_AGES.fullmatch(clean)
        numbers = [int(n) for n in re.findall(r'\d+', clean)] if bare else []
        if numbers and all((1 if bare[1] else 5) <= n <= 17 for n in numbers):
            return [n * 12 for n in numbers]
    return []


def ages_label(months):
    return ' و'.join(child_fit.age_label(month) for month in months[:3])


def drop_known_age_question(text, months, step=''):
    """Replace an age question whose answer is known with the next `step`, keeping the rest."""
    text = str(text or '')
    if not months or not AGE_QUESTION.search(text) or _ANOTHER_CHILD.search(text):
        return text
    clause = _TELL + _AGE_QUESTION + r'[^؟?.!\n]*[؟?]?'
    # «دزيلي صورة … أو گوليلي شكد العمر» keeps its first half.
    kept = re.sub(r'\s*(?:أو|او|لو)\s+' + clause, '؟', text)
    if kept == text:
        kept = re.sub(r'[،,]?\s*' + clause, '', text)
    kept = re.sub(r'؟\s*؟', '؟', kept)
    kept = re.sub(r'[ \t]{2,}', ' ', kept).strip(' ،,')
    asks_more = bool(re.search(r'[؟?]|(?<!\w)(?:تحب|تحبين)(?!\w)', kept))
    if len(re.findall(r'\w{2,}', kept)) < 2:
        return step or f'على عمر {ages_label(months)}، صح؟'
    if asks_more or not step:
        return kept
    return f'{kept}، {step}' if re.search(r'\w$', kept) else f'{kept} {step}'
