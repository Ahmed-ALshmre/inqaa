"""Structured customer memory (`known_facts`), answer-first topic checks, and Kurdish detection."""
import re

from .consistency import AGE_QUESTION
from .. import catalog_profile, checkout, product_variants, sales_answers, sales_playbook
from .contact import declarations

KURDISH_CHARS_RE = re.compile(r'[ەێۆڕڵگچپژڤ]')
KURDISH_WORDS_RE = re.compile(r'(?<!\w)(?:سڵاو|سلاو|چەندە|بە\s*چەند|نرخی|تەمەن|هەیە|دەمەوێت|ئەمەوێت|ڕەنگ|قیاس)(?!\w)')

POST_SALE_TRACKING_RE = re.compile(
    r'(?:ما\s*|م)وصل(?:ني|تني|نا|ت|ن|ل)?|تاخر|تأخر|متاخر|متأخر|شوكت\s+يوصل|يمتى\s+يوصل|متى\s+يوصل|'
    r'وين\s+(?:صار|طلبي|الطلب)|طلبي\s+ماكو|لهسه\s+ماكو|بعده\s+ما\s*وصل'
)
POST_SALE_ISSUE_RE = re.compile(
    r'غير\s+لون|غير\s+قياس|مو\s+نفس\s+(?:ال)?صور[هة]|مخالف|غلط|مبدلين|ارجاع|استرجاع|ترجيع|استبدال|تبديل|تالف|مشكوك'
)
POST_SALE_CANCEL_RE = re.compile(r'(?:الغ[يى]|الغاء|لغي)\s*(?:ال)?(?:طلب|حجز|طلبي|حجزي)?')


def is_kurdish(text: str) -> bool:
    raw = str(text or '').strip()
    if not raw:
        return False
    return bool(KURDISH_CHARS_RE.search(raw) or KURDISH_WORDS_RE.search(raw))


def kurdish_instruction(language: str = 'arabic') -> str:
    if str(language or 'arabic').strip().lower() == 'kurdish':
        return 'الزبون يكتب بالكردية: افهم المطلوب ورد بالكردية البسيطة والواضحة.'
    return 'الزبون يكتب بالكردية: افهم المطلوب ورد بعربي عراقي بسيط جداً وواضح.'


_LATE_DELIVERY_RE = re.compile(
    r'(?<!\w)(?:ال)?(?:توصيل|طلب|طلبي[هة]?|طلبيتي|طلبيه|حجز|حجزي|مندوب)\s+(?:لهسه\s+|لحد\s+هسه\s+|بعده\s+)?'
    r'(?:ما\s*(?:ا?جاني|ا?جانا|ا?جا|ا?جه)(?!\w)|ليش\s+(?:ا?تاخر|هيج\s+تاخر))'
    r'|(?<!\w)(?:ال)?طلب(?:ي|يه|يتي)?\s+(?:لهسه\s+)?ماكو+(?!\w)|(?<!\w)من\s+طالب\s+منكم(?!\w)'
    r'|(?<!\w)(?:ا?تاخرتو[ا]?|ا?تاخرتم)(?!\w)(?!.{0,12}(?:رد|جواب|تجاوب))'
    r'|(?<!\w)(?:صار(?:لي|\s+الي|\s+لي)?)\s*(?:\d+|اربع[هة]?|خمس[هة]?|ست[هة]?|سبع[هة]?)\s*(?:ايام|يوم).{0,40}(?:حاجز|موصي|طالب)'
    # «ماكو اي طلب / صالي ٣ تيام / طال طلب» from a customer still waiting.
    r'|(?<!\w)(?:صارلي|صالي|صار\s+(?:الي|لي))\s*\d+\s*(?:ت?يام|ايام|يوم)\s+(?:(?:و|طال|طول|ماكو+)\s*)*(?:ال)?طلب(?:ي|يه|يتي)?(?!\w)'
    # «صار يومين وما جبتوا الحجز» / «حجزت وماجه».
    r'|(?<!\w)و?ما\s*جبتو\w*\s+(?:ال)?(?:حجز|طلب)\w*|(?<!\w)(?:حجزت|طلبت|الحجز|الطلب|حجزي|طلبي)\s+وما\s*ا?ج(?:ه|ا|اني|انا)(?!\w)'
    r'|(?<!\w)(?:طال|طول)\s+(?:ال)?طلب(?:ي|يه|يتي)?(?!\w)'
    # «طلبت هذا الموديل من يوم 19 ولسه ماكو».
    r'|(?<!\w)(?:طلبت|طالب[هة]?|حجزت|حاجز[هة]?|موصي[هة]?)(?!\w)[^.؟?\n]{0,40}(?<!\w)و?(?:لسه|لسا|لهسه|بعده|لحد\s+(?:هسه|الان|اليوم))\s+'
    r'(?:ماكو+|ما\s*(?:وصل\w*|ا?جا(?:ني|نا)?|ا?جه))(?!\w)'
    # «اشو موصل طلبي / لحد هسه موصل / ليش ما يوصل البريد / هو طلع الطلب من يمكم / يعني صار يومين».
    r'|(?<!\w)(?:ما\s*|م)وصل\s+(?:طلبي|الطلب|حجزي|طلبيتي)(?!\w)|(?<!\w)لحد\s+(?:هسه|هسة|الان|اليوم)\s+(?:ما\s*|م)وصل(?!\w)'
    # «طلبي ما وصل» with an old unbooked cart still open is a late parcel, not a purchase.
    r'|(?<!\w)(?:طلبي|حجزي|طلبيتي)\s+(?:ما\s*|م)وصل(?:ني|ت|تني)?(?!\w)'
    r'|(?<!\w)ليش\s+ما\s*(?:ي|ا)?وصل\s+(?:البريد|الطلب|طلبي|حجزي)(?!\w)'
    r'|(?<!\w)(?:الطلب|طلبي|حجزي|البريد)\s+لم\s+(?:يصل|يوصل)(?!\w)|(?<!\w)لم\s+(?:يصل|يوصل)(?:ني)?\s+(?:الطلب|طلبي|حجزي|البريد)(?!\w)'
    r'|(?<!\w)(?:ما|مو)\s*(?:رفضت|رفضنا|رافض\w*)\s*(?:ال)?طلب(?:ي)?(?!\w)'  # The courier reported a refusal; they still want it.
    r'|(?<!\w)كل\s+يوم\s+[يت]كول\w*\s+(?:اليوم\s+)?باجر(?!\w)'
    r'|(?<!\w)طلع\s+(?:الطلب|طلبي|حجزي)\s+من\s+(?:يمكم|عدكم|عندكم)(?!\w)'
    # «بس اني صالي 3ايام / من طالبته» / «صار اربع ايام»: the whole line only counts the days waited.
    r'|^\s*(?:(?:يعني|بس|اني|هسه)\s+)*(?:صار|صارلي|صالي|صار\s+(?:الي|لي))\s*'
    r'(?:يومين|اسبوع|(?:ثلاث|اربع|خمس|ست|سبع)[هة]?\s*(?:ت?يام|ايام)|[2-9]\s*(?:ت?يام|ايام))'
    r'(?:\s+من\s+(?:طالب|طلب|حجز|حاجز)\w*)?[\s.؟?!،]*$'
    # «من السبت طالبين».
    r'|(?<!\w)من\s+(?:يوم\s+)?(?:السبت|الاحد|الاثنين|الثلاثاء|الاربعاء|الخميس|الجمع[هة]|اسبوع|اول\s+امس)\s+(?:و?اني\s+|احنا\s+)?(?:طالب|حاجز|موصي|طلبت|حجزت)\w*'
    r'|^\s*من\s+(?:طالبت|طلبت|حجزت)(?:ه|ها)?[\s.؟?!،]*$', re.M)


def late_delivery_complaint(text: str) -> bool:
    """The customer waits for something already ordered, even when no order is on record."""
    # «طلبي لسه موصل» is «ما وصل», not the city.
    clean = re.sub(r'((?<!\w)(?:طلبي\w*|الطلب\w*|حجزي)\s+(?:لسه|لهسه|بعده|هسه)\s+)موصل(?!\w)', r'\1ما وصل', checkout.normalized(text))
    if re.search(r'(?<!\w)(?:طلبي\w*|الطلب\w*|حجزي)\s+(?:لسه|لهسه|بعده|هسه)\s+ما\s+وصل', clean):
        return True
    clean = checkout.mask_mosul(clean)
    return bool(_LATE_DELIVERY_RE.search(clean) and not re.search(r'(?<!\w)(?:اذا|لو)(?!\w)', clean))


_WAITING_NUDGE_RE = re.compile(
    r'(?:(?:ا?ل+و+|هل+و+|ها+|وينكم|وينج|وينك|ردوا?|ردي|جاوبوني|جاوبيني|شصار|شنو\s+صار|شو\s+صار|شنو\s+هس[هة]|صار\s+شي|بشر(?:ي|وا?)?|'
    r'(?:هذا|هاي|هذه)\s+(?:هو\s+)?(?:طلبي|حجزي|طلبيتي)|طلبي|حجزي|عيني|حبيبتي|حبيبي|اخي|اختي|خويه|رجاء|بلا\s+زحم[هة])[\s.،,؟?!]*)+')


def waiting_nudge(text: str) -> bool:
    """«الوو / وينكم / شصار / هذا طلبي»: only a reminder, with nothing new to answer."""
    # A bare «؟» after «نتابع طلبج» is the same impatience, never a purchase question.
    return bool(re.fullmatch(r'[\s.!]*[؟?][\s.؟?!]*', str(text or '')) or _WAITING_NUDGE_RE.fullmatch(checkout.normalized(text).strip()))


def asks_for_our_answer(text: str) -> bool:
    """«رجعولنه جواب» / «انتظر الجواب» after we promised to ask the courier company."""
    return bool(re.search(r'(?<!\w)(?:رجع|رد|انط|بلغ)\w*\s+(?:ال)?(?:جواب|خبر)(?!\w)|(?<!\w)(?:ا|ن)?(?:نتظر|ناطر\w*)\s+(?:ال)?(?:جواب|رد|خبر)\w*'
                          r'|(?<!\w)و?وين\s+(?:ال)?(?:جواب|رد|مندوب)(?!\w)|(?<!\w)(?:ا|ن)نت[ظض]ر(?:كم|ج|ك)?(?!\w)'
                          r'|(?<!\w)(?:اتصل(?:ي|و|وا)?\s+(?:بي[هة]?|بينا|علي[هة]?)|بلغ(?:و|ي)ن[يه])(?!\w)',
                          checkout.normalized(text)))


def detect_post_sale_intent(text: str) -> str | None:
    """Return 'exchange_or_return', 'order_cancellation', 'order_tracking', or None for a customer with a prior order."""
    clean = checkout.mask_mosul(checkout.normalized(text))
    if not clean:
        return None
    # «الكوت أسود ما أريد غير لون» holds on to the booked colour; it asks for no exchange.
    clean = re.sub(r'(?<!\w)(?:ما\s*|لا\s+|م)اريد\s+غير\s+(?:لون|قياس)(?!\w)', '', clean)
    # Do not hijack an explicit new-purchase request unless it complains about an existing order.
    if POST_SALE_ISSUE_RE.search(clean):
        return 'exchange_or_return'
    if POST_SALE_CANCEL_RE.search(clean) and not re.search(r'(?:لا|ما|مو)\s+(?:الغي|تلغي)', clean):
        if re.search(r'طلب|حجز|الغاء|الغي', clean):
            return 'order_cancellation'
    if POST_SALE_TRACKING_RE.search(clean):
        return 'order_tracking'
    return None


_CHILD_SPLIT_RE = re.compile(r'\s+و\s*(?=(?:ل?ابن|ل?بن[تي]|ل?ولد|للولد|للبنت|الثاني))')
_GIRL_RE = re.compile(r'(?<!\w)(?:و|ل)?(?:بنت(?:ي|ها)?|لل?بنت|بني[هة]|بنيتي|بنوت[هة]?|بناتي|طفل[هة]|عمرها|للأميرة|للاميرة)(?!\w)')
_BOY_RE = re.compile(r'(?<!\w)(?:و|ل)?(?:ولد(?:ي|ها)?|لل?ولد|ابن(?:ي|ها)?|ولادي|عمره|للبطل)(?!\w)')
_PURPOSES = (('school', r'مدرس|دوام|روض[هة]'), ('eid', r'(?<!\w)(?:ال)?عيد(?!\w)'), ('gift', r'هدي[هة]'),
             ('winter', r'شتا|شتوي|برد'), ('outing', r'طلع[هة]|مناسب[هة]|عرس|حفل[هة]'), ('home', r'للبيت|بيتي'))
_REFUSE_COLOR_RE = re.compile(r'(?:ما\s*(?:اريد|نريد|احب|تحب|يحب|يعجبني|يعجبها)|ماريد|مو|بدون|غير)\s+(?:ال)?(?:لون\s+)?')
_REFUSE_MODEL_RE = re.compile(r'ما\s*عجب(?:ني|تني|ها|ه)|(?:ما\s*(?:اريد|نريد)|ماريد)\s+(?:هاي|هذا|هذي|هالموديل)')


def _merge_child(children: list, segment: str) -> None:
    clean = checkout.normalized(segment)
    if not clean:
        return
    aud = catalog_profile.query_audience(segment)
    gender = ('girl' if aud == 'girls' or _GIRL_RE.search(clean) else
              'boy' if aud == 'boys' or _BOY_RE.search(clean) else '')
    ages = product_variants.child_ages(segment)
    target = None
    for age_y in ages:
        age_m = round(float(age_y) * 12)
        target = next((c for c in children if c.get('age_months') == age_m
                       and (not gender or c.get('gender') in (None, gender))), None)
        if target is None:
            target = {'age_months': age_m}
            children.append(target)
    target = target or (children[-1] if children else None)
    details = {}
    build = product_variants.child_build(segment)
    if build:
        details['build'] = build
    height = re.search(r'طول(?:ه|ها)?\s*(\d{2,3})', clean)
    if height:
        details['height_cm'] = int(height[1])
    weight = re.search(r'(?:وزن(?:ه|ها)?\s*(\d{1,2}))|(\d{1,2})\s*(?:كيلو|كغم)', clean)
    if weight:
        details['weight_kg'] = int(weight[1] or weight[2])
    if not build and re.search(r'(?<!\w)(?:طويل[هة]?)(?!\w)', clean):
        details['build'] = 'tall'
    if not build and re.search(r'(?<!\w)(?:قصير[هة]?)(?!\w)', clean) and re.search(r'ابن|بنت|ولد|طفل|هو|هي', clean):
        details['build'] = 'short'
    if target is None:
        if not (gender or details):
            return
        target = {}
        children.append(target)
    if gender and (ages or not target.get('gender')):
        target['gender'] = gender
        target['label'] = 'بنتي' if gender == 'girl' else 'ابني'
    target.update(details)


def _update_preferences(kf: dict, raw_text: str, state: dict) -> None:
    clean = checkout.normalized(raw_text)
    if not clean:
        return
    for purpose, pattern in _PURPOSES:
        if re.search(pattern, clean):
            kf['purpose'] = purpose
            break
    interest = [c for c in catalog_profile.query_types(raw_text)]
    if interest:
        kf['category_interest'] = list(dict.fromkeys(interest))
    budget = re.search(r'(?:ميزانيتي|بحدود|اقل من)\s*(\d{1,3})(?:\s*(?:الف|آلاف|الاف))?', clean)
    if budget:
        kf['budget_hint'] = int(budget[1]) * 1000
    refused = list(kf.get('colors_rejected') or [])
    wanted = list(kf.get('colors_wanted') or [])
    for color in product_variants.colors(raw_text):
        name = checkout.normalized(color)
        negated = any(clean[match.end():].startswith(name) for match in _REFUSE_COLOR_RE.finditer(clean))
        if negated:
            wanted = [c for c in wanted if c != color]
            if color not in refused:
                refused.append(color)
        else:
            refused = [c for c in refused if c != color]
            if color not in wanted:
                wanted.append(color)
    kf['colors_rejected'], kf['colors_wanted'] = refused[-6:], wanted[-6:]
    focus = state.get('focus_product_id')
    if focus and _REFUSE_MODEL_RE.search(clean):
        rejected = list(kf.get('rejected_product_ids') or [])
        if focus not in rejected:
            rejected.append(focus)
        kf['rejected_product_ids'] = rejected[-12:]


def update_known_facts(state: dict, text: str = '', *, product_id: str | None = None) -> dict:
    """Update and return state['known_facts'] from local extractors (latest value wins on conflict)."""
    kf = dict(state.get('known_facts') or {})
    children = list(kf.get('children') or [])
    product_ids = list(kf.get('product_ids') or [])
    colors = list(kf.get('colors') or [])

    # 1. Children ages & gender from text ("لبنتي عمر 3 وابني عمر 6" is two children)
    raw_text = str(text or '')
    for segment in _CHILD_SPLIT_RE.split(raw_text):
        _merge_child(children, segment)
    _update_preferences(kf, raw_text, state)

    # Also sync ages from cart lines
    for line in (state.get('cart') or []):
        pid = line.get('product_id')
        if pid and pid not in product_ids:
            product_ids.append(pid)
        if line.get('color'):
            col = str(line['color']).strip()
            if col and col not in colors:
                colors.append(col)
        if line.get('age_months'):
            am = int(line['age_months'])
            if not any(c.get('age_months') == am for c in children):
                children.append({'age_months': am})

    if product_id and product_id not in product_ids:
        product_ids.append(product_id)
    focus = state.get('focus_product_id')
    if focus and focus not in product_ids:
        product_ids.append(focus)

    # 2. Colors from text (latest mentioned kept; if explicit replacement, put newest)
    req_colors = product_variants.requested(raw_text).get('colors') or []
    for col in req_colors:
        if col not in colors:
            colors.append(col)
    colors = [c for c in colors if c not in (kf.get('colors_rejected') or [])]

    # 3. Quantity from text or cart
    qty = sales_playbook.requested_quantity(raw_text)
    if qty and qty > 0:
        kf['quantity'] = int(qty)
    elif state.get('cart'):
        total_q = sum(int(l.get('quantity') or 1) for l in state['cart'])
        if total_q > 0:
            kf['quantity'] = total_q

    # 4. Contact details (province, address, phone_present)
    contact = dict(state.get('contact') or {})
    parsed = declarations(raw_text, contact) if raw_text else {}
    province = parsed.get('province') or contact.get('province') or kf.get('province')
    address = parsed.get('address') or contact.get('address') or kf.get('address')
    phone_present = bool(parsed.get('phone') or contact.get('phone') or kf.get('phone_present'))

    kf['children'] = children[-6:]
    kf['product_ids'] = product_ids[-8:]
    kf['colors'] = colors[-6:]
    if province:
        kf['province'] = province
    if address:
        kf['address'] = address
    kf['phone_present'] = phone_present
    state['known_facts'] = kf
    return kf


def extract_answer_first_topics(text: str) -> list[str]:
    """Extract customer questions that MUST be answered first before any sales pivot."""
    clean = checkout.normalized(text)
    if not clean:
        return []
    topics = []
    # Kurdish price/availability cues
    if re.search(r'چەندە|چنده|بە\s*چەند|نرخی', str(text or '')):
        topics.append('price')
    if re.search(r'(?:المجموع|مجموع|حساب|يسو[يى]|يطلع).{0,25}(?:توصيل|شحن)|(?:توصيل|شحن).{0,25}(?:المجموع|مجموع|حساب|قطعتين|\d+\s*قطع)', clean):
        topics.append('total_with_delivery')
    elif re.search(r'(?:ويا|مع|وي)\s+(?:ال)?توصيل.{0,18}(?:شكد|بشكد|كم|بيش)|(?:شكد|بشكد|كم|بيش).{0,20}(?:ويا|مع|وي)\s+(?:ال)?توصيل', clean):
        topics.append('total_with_delivery')
    sa_topics = set(sales_answers.topics(text))
    if ('price' in sa_topics or re.search(r'(?<!\w)(?:سعر|بكم|بيش|شكد|اشكد|بشكد)(?!\w)', clean)) and 'total_with_delivery' not in topics:
        if not re.search(r'(?:شكد|كم)\s+(?:ال)?(?:توصيل|شحن|طول|عرض|عمر|وزن|يوم|مد[هة])', clean):
            topics.append('price')
    if re.search(
        r'(?:شنو|شكو|ما\s*هي|ماهي|ايش|اكو|عندكم|عدكم|يتوفر|متوفر)\s+(?:ال)?(?:الوان|ألوان)|'
        r'(?:الوان|ألوان|لون)\s*(?:ثاني|اخر|أخر|اخرى|أخرى|غير|متوفر[هة]?|شنو)|'
        r'(?:غير|ثاني)\s+لون|بالوان\s+اخر',
        clean,
    ):
        topics.append('color_options')
    if re.search(
        r'(?:متوفر|موجود|اكو|عندكم|عدكم)\s+(?:ال)?(?:عمر|قياس|مقاس|سايز)|'
        r'(?:عمر|قياس|مقاس)\s*\d+\s*(?:متوفر|موجود)|'
        r'(?:شنو|ما\s*هي|كم)\s+(?:ال)?(?:قياسات|مقاسات|اعمار|أعمار)',
        clean,
    ):
        topics.append('size_availability')
    if 'delivery_time' in sa_topics or re.search(r'(?:كم\s+يوم|شكد\s+ياخذ|متى|شوكت|يمتى)\s+(?:يوصل|توصل|التوصيل)', clean):
        topics.append('delivery_time')
    if ('delivery' in sa_topics and 'total_with_delivery' not in topics
            and re.search(r'شكد\s+(?:ال)?توصيل|كم\s+(?:ال)?توصيل|سعر\s+(?:ال)?توصيل|اجور\s+(?:ال)?توصيل|التوصيل\s+(?:شكد|بكم|بيش|مجاني)|اكو\s+توصيل', clean)):
        topics.append('delivery_fee')
    if 'fabric' in sa_topics:
        topics.append('fabric')
    if 'payment' in sa_topics:
        topics.append('payment')
    return list(dict.fromkeys(topics))


def missing_answer_topics(reply_text: str, asked_topics: list[str], *, product: dict | None = None) -> list[str]:
    """Return any asked topics that are NOT answered in `reply_text`."""
    if not asked_topics:
        return []
    clean = checkout.normalized(reply_text)
    raw = str(reply_text or '')
    missing = []
    for topic in asked_topics:
        if topic in {'price', 'total_with_delivery'}:
            has_money = bool(
                re.search(r'\{\{(?:unit_price|total|subtotal|discounted_subtotal|offer_total)\}\}', raw)
                or re.search(r'\d+\s*(?:الف|ألف|آلاف|الاف|دينار)|\b\d{4,6}\b|الفين|ألفين', clean)
            )
            if not has_money:
                missing.append(topic)
        elif topic == 'color_options':
            has_color = bool(product_variants.colors(reply_text)) or bool(
                re.search(r'(?:ال)?الوان\s+(?:المتوفر|هي|عدنا|عندنا)|لون\s+واحد|متوفر\s+بس\s+لون', clean)
            )
            if not has_color:
                missing.append(topic)
        elif topic == 'size_availability':
            has_size = bool(re.search(r'متوفر|موجود|مخلص|غير\s+متوفر|مو\s+متوفر|قياس|عمر|سنة|سنوات|سنتين|شهر|يلبس|بديل', clean))
            if not has_size:
                missing.append(topic)
        elif topic == 'delivery_time':
            has_time = bool(re.search(r'24|ساع[هة]|يوم|يومين|ايام', clean))
            if not has_time:
                missing.append(topic)
        elif topic == 'delivery_fee':
            has_fee = bool(
                '{{delivery_fee}}' in raw
                or re.search(r'مجان|بلاش|\d+\s*(?:الف|ألف|آلاف|الاف|دينار)|الفين|ألفين', clean)
            )
            if not has_fee:
                missing.append(topic)
        elif topic == 'fabric':
            has_fab = bool(re.search(r'قماش|خام|قطن|فرو|صوف|جنز|جينز|دبل|ايطالي|باربي|مخمل|قديف|تركي|بطان|مبطن|اتاكد', clean))
            if not has_fab:
                missing.append(topic)
        elif topic == 'payment':
            has_pay = bool(re.search(r'عند\s+الاستلام|دفع|كاش|نقد', clean))
            if not has_pay:
                missing.append(topic)
    return missing


def reasked_known_fact(reply_text: str, known_facts: dict | None, *, question_field: str | None = None) -> str | None:
    """Return 'age', 'color', or 'province' if reply re-asks a fact already stored in known_facts."""
    if not isinstance(known_facts, dict):
        return None
    clean = checkout.normalized(reply_text)
    if not clean:
        return None
    # 1. Age already known -> reject asking child's age again (unless explicitly asking about a 2nd child)
    if known_facts.get('children') and not re.search(r'(?:الطفل\s+الثاني|القطعة\s+الثانية|الثاني)', clean):
        if (re.search(r'(?:شكد|كم|اي|أي|لأي|لاي)\s+عمر\s*(?:الطفل|ابن|بنت|البنوت|الولد)?|عمره\s+شكد|عمرها\s+شكد', clean)
                or AGE_QUESTION.search(clean)):
            return 'age'
    # 2. Color already known -> reject asking color again unless we are explicitly in an OOS color replacement step
    if known_facts.get('colors') and question_field not in {'alternative.color', 'inventory.alternative'}:
        if not re.search(r'غير\s+متوفر|مخلص|لون\s+ثاني|القطعة\s+الثانية|للثاني', clean):
            if re.search(r'(?:يا|أي|اي|شنو)\s+(?:ال)?لون\s+(?:تختار|تريد|تحب|يعجب|نثبت)', clean):
                return 'color'
    # 3. Province already known -> reject asking province again
    if known_facts.get('province'):
        if re.search(r'(?:من\s+)?(?:يا|أي|اي|شنو)\s+محافظ[هة]', clean):
            return 'province'
    return None
