"""Evidence-backed purchase constraints; questions are not purchase conditions."""
import re
from .. import child_size_index, product_variants
from ..checkout import normalized,explicit_purchase,is_confirmation
from .contact import contact_only, delivery_note, shipping_selection
from .store import digest


def direct_color(text):
    """A single unambiguous choice, possibly with an explicit clothing size."""
    value = normalized(text).strip(' .،!')
    value = re.sub(r'^(?:اريد(?:ها|ه)?|خلي(?:ها|ه|لي)?|اخذ|ثبتي(?:لي)?|احجزي(?:لي)?)\s+', '', value)
    value = re.sub(r'^(?:هذا|هاذا|هاي|هذي|نفس|(?:ال)?لون)\s+', '', value)
    value = re.sub(r'\s+(?:(?:اللي\s+)?بالصور[ةه]|اللي\s+دزيت(?:ها|ه))$', '', value)
    value = re.sub(r'\s+(?:قياس|مقاس|سايز)\s+[^؟?،,\n]+$', '', value)
    return product_variants.single_color(value)


def color_availability(text):
    """Keep a named-color stock question out of cart changes."""
    value = normalized(text).strip(' .،!؟?')
    match = re.fullmatch(r'(?:اكو|عندكم|متوفر|موجود)\s+(.+?)|(.+?)\s+(?:متوفر[هة]?|موجود[هة]?)', value)
    if match:
        return direct_color(next(part for part in match.groups() if part is not None))
    return product_variants.single_color(value) if text.rstrip().endswith(('؟', '?')) else ''


def referred_photo_color(text, available_color):
    """Treat a nearby name as a reference only when this turn has photo evidence."""
    if not available_color:
        return ''
    correction = color_correction(text)
    name = direct_color(text) or color_availability(text) or (correction and correction[0])
    if name and (name == available_color or product_variants.nearby_color(name, [available_color])):
        return available_color
    value = normalized(text).strip(' .،!')
    value = re.split(r'[,،؛]\s*(?=(?:شنو|شكد|شلون|ممكن)\b)', value, maxsplit=1)[0]
    if re.fullmatch(r'(?:(?:اريد|اخذ|خلي|اقصد|ثبتيلي|احجزيلي)\s+)?(?:هذا|هاذا|هاي|هذي)'
                    r'(?:\s+(?:بالصور[ةه]|ال?لون|الموديل(?:\s+و\s*(?:ال)?ل?ون)?|القطع[ةه]))?', value):
        return available_color
    # A different colour named beside «هذا» wins over the pointer.
    if points_at_photo(text) and not product_variants.requested(text)['colors']:
        return available_color
    return ''


_THIS = r'(?:هذا|هاذا|هاي|هذي|هذه)'
_POINTS = re.compile(
    rf'(?<!\w)(?:و|ب|ل)?{_THIS}\s+(?:ال)?لون(?!\w)|(?<!\w)(?:ب|و)?(?:هاللون|نفس\s+(?:ال)?لون)(?!\w)'
    rf'|(?<!\w)و?(?:اريد|رايد[هة]?|اخذ|خلي|احجز\w*|ثبت\w*|اطلب|عاجبني|عجبني)\s+(?:(?:واحد[هة]?|وحد[هة]|ثنين|قطع[هة]|قطعتين)\s+)?'
    rf'(?:من\s+)?{_THIS}(?=\s*$|\s+(?:عمر|وزن|قياس|لعمر|لوزن|الموديل|القطع[هة]|و))'
    rf'|(?<!\w)و?(?:واحد[هة]?|وحد[هة]|ثنين|اثنين|قطع[هة]|قطعتين)\s+من\s+{_THIS}(?!\w)')


def points_at_photo(text):
    """«اريد هذا»، «وثنين من هذا»، «هاللون متوفر»: the customer means the pictured colour, not another one."""
    value = normalized(text)
    if re.search(rf'(?<!\w)(?:غير|مو|بدل|ما\s+(?:اريد|عجبني)|لا\s+(?:اريد|تثبت\w*))\s+(?:نفس\s+)?(?:{_THIS}|هال|(?:ال)?لون)', value):
        return False
    return bool(_POINTS.search(value))


def photo_replaces_selection(text):
    """Only explicit corrections may replace a basket already in checkout."""
    return bool(re.search(
        r'(?<!\w)(?:مو\s+(?:هذا|هاي|هذي|(?:ال)?(?:تراك|سوت|طقم|موديل|فستان|دشداش[ةه]))'
        r'|(?:اقصد|بدلي|غيري)\s+(?:هذا|هاي|هذي|الموديل|القطع[ةه]))(?!\w)',
        normalized(text)))


def direct_clothing_size(text):
    value = normalized(product_variants.normalize_size_words(text)).strip(' .،!')
    match = re.fullmatch(r'(?:(?:لا|اقصد|اني|انا|اريد|البس|خلي)\s+)?'
                         r'(?:قياس(?:ي)?|مقاس(?:ي)?|سايز)\s*[:=]?\s*(\d{2,3}(?:\.5)?|[2-6]xl|xl|xs|s|m|l|xxl)', value)
    return match[1].upper() if match else ''


def preferred_clothing_size(text):
    """Protect the customer's latest requested size from an older proposal."""
    match = re.search(r'(?<!\w)(?:خلي(?:ها|ه|لي)?|بدليها\s+الى|لو)\s+(?:قياس\s+)?'
                      r'(\d{2})(?=\s+(?:احسن|افضل|اريدها|احجز)|[،,!.\n]|\s*$)', normalized(text))
    return match[1] if match else ''


def explicit_color_order(text, *, accept_pair=False):
    """Return allocations backed by a stated total or individual quantities."""
    clean = normalized(product_variants.normalize_size_words(text))
    if re.search(r'(?<!\w)(?:لو|او|اذا|بشرط)(?!\w)|[؟?]|ما\s*اريد', clean):
        return []
    colors = product_variants.requested(clean)['colors']
    if len(colors) < 2:
        return []
    matches = list(product_variants.COLOR_RE.finditer(clean))
    quantities = product_variants.color_quantities(clean)
    prefix = clean[:matches[0].start()].strip()
    if product_variants.quantity_number(prefix):
        starts = [0] + [match.end() for match in matches[:-1]]
        counts = [product_variants.quantity_number(clean[start:match.start()].strip())
                  for start, match in zip(starts, matches)]
        if all(counts) and len(matches) == len(colors):
            quantities = dict(zip(colors, counts))
    total = re.search(r'قطعتين|قطعتان|(?:اريد|ارسلي|ترسلي|دزي|اخذ|ثبتي)\s+(?:اثنين|ثنين|ثنتين)|'
                      r'(\d+)\s*قطع', clean)
    declared = (int(total[1]) if total[1] else 2) if total else None
    if (accept_pair and len(colors) == len(matches) == 2
            and not clean[:matches[0].start()].strip()
            and re.fullmatch(r'\s*و?\s*', clean[matches[0].end():matches[1].start()])
            and not clean[matches[1].end():].strip()):
        declared = 2
    if declared == len(colors) and all(quantities.get(color) in (None, 1, declared) for color in colors):
        quantities = dict.fromkeys(colors, 1)
    if not all(quantities.get(color) for color in colors) or (declared and sum(quantities.values()) != declared):
        return []
    sizes = {}
    for index, match in enumerate(matches):
        tail = clean[match.end():matches[index + 1].start() if index + 1 < len(matches) else None]
        size = re.match(r'\s+(?:(?:قياس|سايز)\s+)?([2-6]xl|xxl|xl|xx|x|[sml])\b', tail)
        if size:
            sizes[product_variants.ALIASES[match[1]]] = size[1].upper()
    return [dict(color=color, quantity=quantities[color], **({'size': sizes[color]} if color in sizes else {}))
            for color in colors]


def color_correction(text):
    value = normalized(text).strip(' .!،')
    if re.match(r'^(?:لا\s*[,،]?\s*)?(?:اريد|بدلي|خلي\w*)\s+', value):
        return product_variants.color_replacement(value)
    match = re.fullmatch(r'(?:لا[،,]\s*)?(?:ما\s*اريد|لا\s*اريد)\s+(.+?)[،,\s]+(?:اريد|خلي\w*|بدلي)\s+(.+)', value)
    if match:
        old, new = (product_variants.single_color(part.strip()) for part in match.groups())
        if old and new and old != new:
            return new, old
    return None


def explicit_cancellation(text):
    value = normalized(text)
    return bool(not re.search(r'(?:لا|ما|مو)\s+(?:الغي|تلغي|تلغين)|(?:اذا|لو).{0,45}(?:الغي|الغاء)', value)
                and re.search(r'(?:الغي|الغوا|الغو|الغاء|لغي|الغ[يه]لي)\s+(?:الطلب|الحجز|طلبي|طلب)(?!\w)', value))


def exchange_or_return_request(text, *, has_order=False):
    """Route any exchange/return question, request, or wrong-item complaint to human review.

    Excludes normal pre-booking cart color/size/model changes (e.g. «بدليها قياس 48»
    or «بدلي اللون لأسود») when no order has been booked yet.
    """
    value = normalized(text)
    if not value:
        return False
    # «طلعت كلش جبيرة»، «من ردت ابدلها»: a piece already in hand. «إذا طلعت» is only a worry.
    if (re.search(r'(?<!\w)(?:و)?طلع(?:ت|تلي|لي)?\s+(?:القياس\s+|كلش\s+|هواي[هة]\s+)?(?:جبير|كبير|صغير|زغير|ضيق|ضيج)[هة]?(?!\w)'
                  r'|(?<!\w)و?ردت\s+(?:ابدل|ارجع)\w*', value.replace('چ', 'ج'))
            and not re.search(r'(?<!\w)(?:و?اذا|و?لو|و?خاف|اخاف|بلكي|يمكن)(?!\w)', value)):
        return True
    # «قطعه وحده وصلت واني موصي قطعتين»، «القطعة الثانية شنو موضوعها»: half an order in hand; only staff can send the rest.
    if (re.search(r'(?<!\w)(?:وحد[هة]|قطع[هة])\s+(?:بس\s+)?و?(?:وصل|ا?ج)ت\w*(?!\w).*(?<!\w)(?:و?اني\s+)?(?:موصي\w*|وصيت|طالب\w*|طلبت|حاجز\w*)\s+(?:قطعتين|ا?ثنين)', value)
            or re.search(r'(?<!\w)القطع[هة]\s+الثاني[هة]\s+(?:شنو\s+(?:موضوعها|صار)|(?:ما\s*|م)(?:وصل|ا?ج)ت\w*|ناقص[هة]?)(?!\w)', value)):
        return True
    # «كلش كبيره اجتني» / «كلش جبيره، رجعناه بيد المندوب»: the size is named before the delivery.
    if (re.search(r'(?<!\w)(?:جبير|كبير|صغير|زغير)[هة]?\s+(?:علي\w*\s+)?(?:ا?جتني|ا?جاني|وصلت?ني|ا?جتنا|ا?جانا)(?!\w)'
                  r'|(?<!\w)رجعنا(?:ه|ها)?\s+(?:ب(?:يد|ايد)|ويا|مع|ل)\s*(?:ال)?مندوب', value.replace('چ', 'ج'))
            and not re.search(r'(?<!\w)(?:و?اذا|و?لو|و?خاف|اخاف|بلكي|يمكن)(?!\w)', value)):
        return True
    # «ما رفضنا الطلب بس القياس كبير، ياريت ازغر»: the piece already sent has to be swapped by staff.
    if (re.search(r'(?<!\w)(?:و?ما\s*|مو\s+)?رفض(?:ت|نا|ن[هة]|ي|ناه|ته)?(?!\w)', value)
            and re.search(r'(?<!\w)(?:ال)?(?:كبي+ر|جبي+ر|صغي+ر|زغي+ر)[هة]?(?!\w)', value.replace('چ', 'ج'))
            and re.search(r'(?<!\w)(?:ياريت|اريد|نريد|ممكن|دز\w*|بدل\w*).{0,25}(?<!\w)(?:ا[صز]غر|زغر|اكبر|اجبر|قياس|عمر)(?!\w)',
                          value.replace('چ', 'ج'))
            and not re.search(r'(?<!\w)(?:و?اذا|و?لو)(?!\w)', value)):
        return True
    if not has_order and (color_correction(value) or photo_replaces_selection(value) or preferred_clothing_size(value)):
        if not re.search(r'استبدال|تبديل|استرجاع|ارجاع|ترجيع|ارجع(?:ه|ها|هم|هن)?|رجعيلي|رجعولي', value):
            return False
    if re.search(
            r'(?<!\w)(?:ال)?(?:استبدال|تبديل|استرجاع|ارجاع|ترجيع)(?!\w)'
            r'|(?<!\w)(?:استبدل(?:ه|ها|هم|هن|لي|ولي)?|بدلولي|تبدلولي|تبدلون|تبدلو|تبدلوهم|ترجعوهم)(?!\w)'
            r'|(?<!\w)(?:رجعيلي|رجعولي|ترجعون|ترجعو|تردون\s+(?:ال)?قطع[هة])(?!\w)'
            r'|(?<!\w)(?:اريد|اكدر|ممكن|يصير|عادي)\s+(?:ارجع\w*|ابدل\w*|استبدل\w*)(?!\w)'
            r'|(?<!\w)(?:اذا|لو)\s+(?:ما\s*)?(?:عجب\w*|رهم\w*|طلع\w*|طابق\w*|ضبط\w*|يناسب\w*|ناسب\w*|كفى|كف[اه]|صار(?:وا|و|ت|لي)?|صغير|كبير).{0,35}(?:ارجع\w*|يرجع|ترجع|ابدل\w*|نبدل\w*|تبديل|استبدال|استرجاع|ارجاع)'
            r'|(?<!\w)(?:ارجع[هها]|ارجعهم|ارجعهن|نرجع(?:ه|ها|هم|هن)?|ابدل[هها]|ابدلهم|ابدلهن)\s*(?:مع|ويا|وياه|لل?مندوب|؟|\?|$)'
            r'|(?<!\w)(?:يرجع|ترجع)\s+(?:مع|ويا|وياه)\s+(?:ال)?مندوب'
            r'|(?:قياس|مقاس|لون|طلب|موديل)\s*(?:غلط|خطا|مخالف)'
            r'|مبدلين\s*(?:ال)?(?:الوان|لون|قطع|طلب|قياس)'
            r'|مو\s+نفس\s+(?:ال)?(?:الوان|القطع|الي\s+اريد|اللي\s+اريد|الموديل\s+اللي\s+طلبت)'
            r'|(?:جاني|اجاني|وصلني|وصلتني|جتني|اجتني).{0,28}(?:صغير|كبير|غلط|مختلف|غير\s+شكل|غير\s+علام|مخالف|تالف|مشكوك)'
            # «ماجاني نفس الصورة / جاني لون بنفسجي / شلون تجيني بنفسجي»
            r'|(?<!\w)(?:ما\s*)(?:جاني|اجاني|وصلني|جتني|اجتني)\s+نفس(?!\w)'
            r'|(?<!\w)(?:و)?(?:جاني|اجاني|وصلني|جتني|اجتني|وصلتني)\s+(?:ب?لون|مو\s+(?:نفس|مثل))(?!\w)'
            r'|(?<!\w)(?:شلون|اشون|شون|ليش)\s+(?:تجيني|يجيني|جتني|جاني|اجاني)(?!\w)',
            value):
        return True
    return False


def price_labels(text):
    """Prices used as a model's name: «ام 18», «ابو 12», «ام الـ 18 الف» → {18000, 12000}.

    «ب18» is left out: shoppers write it when bargaining.
    """
    value = normalized(text)
    return {int(hit[1]) * 1000 for hit in re.finditer(
        r'(?<!\w)(?:ال)?(?:ام|ابو|موديل(?:\s+ال)?)\s*(?:ال\s*)?(\d{1,3})(?![\d.])'
        r'(?!\s*(?:سن|اشهر|شهر|كيلو|كغم|قطع|حب))', value) if int(hit[1]) >= 5}


_MAYBE_WRONG_SIZE = (r'(?<!\w)و?(?:اذا|لو|خاف)\s+(?:(?:ا?طلع(?:ت)?|تطلع|يطلع|صار(?:ت)?)\s+)?(?:القياس\s+|كلش\s+|عليه\s+){0,2}'
                     r'(?:جبير|چبير|كبير|صغير|زغير|ضيق|ضيج)[هة]?(?!\w)')


def _return_typos(value):
    """«ماعجني» is «ما عجبني»; «لوتتبدل» is «لو تتبدل»; «ذا مو اصلي» is «اذا مو اصلي»."""
    value = re.sub(r'(?<!\w)ذا(?=\s+(?:مو|ما)(?!\w))', 'اذا', value)
    return re.sub(r'(?<!\w)لو(?=تتبدل|تبدل|ترجع)', 'لو ', re.sub(r'(?<=عج)(?=ن[يى](?!\w))', 'ب', value))


def prepurchase_return_question(text):
    """A shopper asking whether an unsuitable piece can go back, before buying anything.

    The caller checks that no order exists. Exchange questions and anything that
    mentions a received piece keep the staff route.
    """
    value = _return_typos(normalized(text))
    if re.search(r'استبدال|تبديل|بدل|اجاني|وصلن[يا]|وصلت|جاني|جتني|اجتني|غلط|تالف|مشكوك|طلبي|حجزي|اشتريت|'
                 r'استلمت|رجعيلي|رجعولي|بعد\s+(?:ال)?(?:دفع|استلام)|البارح|امس', value):
        return False
    policy = re.search(r'(?<!\w)(?:اكو|بي[هة]|عدكم|عندكم|يصير|ممكن)\s+(?:بي[هة]\s+)?(?:ال)?(?:ترجيع|ارجاع|استرجاع)(?!\w)', value)
    unsuitable = re.search(
        r'(?<!\w)و?(?:اذا|لو|في\s*حال)\s+(?:\w+\s+){0,2}?(?:ما\s*|م|مو\s+)'
        r'(?:ت|ي)?(?:عجب|رهم|ناسب|طابق|ضبط|صار)\w*.{0,30}?(?<!\w)(?:ا|ن|ي|ت)?رجع(?:ه|ها|هم|هن|و|ون)?(?!\w)', value, re.S)
    # «اذا طلع مو نفس الفيديو ارجعه»: a condition for buying, not a piece already received.
    different = re.search(
        r'(?<!\w)و?(?:اذا|لو|في\s*حال)\s+(?:\w+\s+){0,2}?(?:مو\s+(?:نفس|مثل|اصلي[هة]?|اصليه)|غير\s+شكل|(?:ي|م)ختلف|مخالف)(?!\w)'
        r'.{0,30}?(?<!\w)(?:ا|ن|ي|ت|م)?رجع(?:ه|ها|هم|هن|و|ون)?(?!\w)', value, re.S)
    # «اذا صغير ترجع»: only a worry about the size.
    wrong_size = re.search(_MAYBE_WRONG_SIZE + r'.{0,20}?(?<!\w)(?:ا|ن|ي|ت)?رجع(?:ه|ها|هم|هن|و|ون)?(?!\w)', value, re.S)
    # «هل يمكنني إرجاع القطعة إذا لم تناسبني؟»: Facebook's ready question puts the return first.
    unsuited = r'(?<!\w)و?(?:اذا|لو|في\s*حال)\s+(?:\w+\s+){0,2}?(?:لم\s+|ما\s*|م|مو\s+)(?:ت|ي)?(?:عجب|رهم|ناسب|طابق|ضبط|صار)\w*'
    asked_first = re.search(r'(?<!\w)(?:يمكنن[يى]|اكدر|اقدر|ممكن|يصير)\s+(?:ارجاع|ترجيع|ارجع\w*)(?!\w).{0,25}?' + unsuited, value, re.S)
    # «اذا معجبني اعطي بس فلوس التوصيل؟»: what refusing the piece at the door costs.
    fee_only = re.search(unsuited + r'.{0,12}?(?<!\w)(?:ا|ن)(?:نطي|عطي|دفع)\w*\s+(?:بس|فقط)\s+(?:\w+\s+)?(?:ال)?توصيل(?!\w)', value, re.S)
    # «حتى اذا ارجعها ياخذ التوصيل لازم»: whether sending it back still costs the delivery.
    back = r'(?<!\w)(?:حتى\s+)?(?:اذا|لو)\s+(?:\w+\s+){0,3}?و?(?:ا|ن)?رجع(?:ت)?(?:ه|ها|هم)?(?!\w)'
    pays = r'(?<!\w)(?:(?:ا|ن)(?:نطي|عطي|دفع)\w*|(?:ي|ت)اخذ\w*|(?:ي|ت)حاسب\w*)\s+(?:\w+\s+){0,2}?(?:ال)?توصيل(?!\w)'
    back_fee = re.search(back + r'.{0,25}?' + pays + '|' + pays + r'.{0,15}?' + back, value, re.S)
    turned_out = re.fullmatch(r'(?:زين\s+)?و?(?:اذا|لو|خاف)\s+(?:ا?طلع(?:ت)?|تطلع|يطلع)\s+(?:القياس\s+|كلش\s+|عليه\s+){0,2}'
                              r'(?:جبير|چبير|كبير|صغير|زغير|ضيق|ضيج)[هة]?(?:\s+عليه)?[\s؟?.،]*', value.strip())
    return bool(policy or unsuitable or different or wrong_size or asked_first or fee_only or back_fee or turned_out)


def prepurchase_exchange_question(text):
    """A shopper asking, before buying, what happens if the piece does not suit them.

    The caller checks that no order exists. A received piece, a direct request to
    exchange one, and anything about after delivery keep the staff route.
    """
    value = _return_typos(normalized(text))
    if re.search(r'اجاني|اجتني|وصلن[يا]|وصلتن[يا]|وصلت|جاني|جتني|غلط|تالف|مشكوك|مبدلين|طلبي|حجزي|اشتريت|شريت|'
                 r'استلمت|رجعيلي|رجعولي|بدلولي|بدليلي|بعد\s+(?:ما\s+)?(?:ال)?(?:دفع|استلام|استلم|ادفع)|البارح|امس|قبل\s+(?:يوم|اسبوع)', value):
        return False
    swap = r'(?<!\w)(?:ال)?(?:استبدال\w*|تبديل\w*|(?:ا|ن|ي|ت)(?:ست|ت)?بدل\w*)'
    unsuitable = (r'(?<!\w)(?:و?اذا|و?لو|ف?في\s*حال)\s+(?:\w+\s+){0,2}?(?:ما\s*|لم\s+|م|مو\s+)'
                  r'(?:ت|ي)?(?:عجب|رهم|ناسب|طابق|ضبط|صار)\w*')
    policy = re.search(r'(?<!\w)(?:اكو|بي[هة]|عدكم|عندكم|يصير|ممكن)\s+(?:بي[هة]\s+)?(?:ال)?(?:استبدال|تبديل)(?!\w)'
                       # The page's own ready question: «ما هي سياسة الاستبدال والاسترجاع لديكم».
                       r'|(?<!\w)سياس[ةه]\s+(?:ال)?(?:استبدال|تبديل|استرجاع|ارجاع|ترجيع)(?!\w)', value)
    return bool(policy or re.search(_MAYBE_WRONG_SIZE + r'.{0,25}?' + swap, value, re.S)
                or re.search(unsuitable + r'.{0,30}?' + swap, value, re.S)
                or re.search(swap + r'.{0,30}?' + unsuitable, value, re.S))


def constraint(text):
    value=normalized(text)
    # Politeness, fit questions and inspection questions do not suspend consent.
    if re.search(r'(?:اذا|لو)\s*(?:امكن|ممكن)|اذا\s+(?:انطي|وزن)|(?:اذا|لو)\s+(?:ما\s*)?(?:رهم|طلع|عجب)',value):
        return None
    # Pure hypothetical ETA questions ("اذا اطلبه اليوم يوصل باجر؟") without a hard ultimatum or booking command
    # should be answered honestly with the 24h-2d window instead of pausing the whole conversation!
    is_hypothetical_eta_q = bool(
        re.search(r'(?:اذا|لو)\s+(?:اطلب\w*|اوص[يى]\w*|طلبت\w*|وصيت\w*|احجز\w*).{0,30}(?:يوصل\w*|توصل\w*)', value)
        and not re.search(r'ضروري|لازم|بشرط|ما\s*اريد|ماريد|الغ[يى]|حجز(?:يلي|لي|ي)|ثبت(?:يلي|لي|ي)|الصبح|قبل\s+الظهر', value)
    )
    if is_hypothetical_eta_q:
        return None
    if re.search(r'(?<!\w)[وف]?(?:اريد[هة]|لازم|بشرط|ضروري|اذا|لو).{0,30}(?:باجر|باچر|غدا|الصبح|الخميس|الجمعه|السبت)',value):
        return dict(kind='delivery_deadline',text=text,status='pending')
    if re.search(r'(?:لازم|بشرط|ضروري|اذا|لو)\s+.{0,24}(?:يوصل\w*|توصل\w*|التوصيل)\s+اليوم(?!\w)', value):
        return dict(kind='delivery_deadline',text=text,status='pending')
    if re.search(r'(?<!\w)(?:لازم|بشرط|ضروري|اذا|لو)(?!\w).{0,30}'
                 r'(?:يوصل\w*|توصل\w*|التوصيل|الاستلام)'
                 r'\s+(?:قبل|بعد)\s*(?:الساع[هة]\s*)?(?:ال)?\s*\d', value):
        return dict(kind='delivery_deadline',text=text,status='pending')
    if (re.search(r'(?:اذا|لو|بشرط|بس\s+ب).{0,35}(?:ب\s*\d|بعشرين|بثلاثين)',value)
            and re.search(r'احجز|ثبت|اشتري|اطلب|اريد',value)):
        return dict(kind='price',text=text,status='pending')
    if re.search(r'بشرط|ما\s*احجز\s*الا|ما\s*اشتري\s*الا',value):
        return dict(kind='other',text=text,status='pending')
    return None


def _iraqi_affirmative_la_arid(value):
    """In Iraqi chat without a comma, 'لا اريد القمصله النيليه' means 'No [to other], I WANT the navy jacket!'."""
    # «لا اريدهم باجر يوصلن، محتاجتهم»: no to the slower date, still buying.
    if (re.match(r'^لا\s+اريد(?:ه|ها|هم|هن)?\s+(?:باجر|باچر|اليوم|بسرع[هة]|قبل|يوصل|توصل)', value)
            and not re.search(r'(?<!\w)(?:الغ|بطلت|كافي|خلص|ما\s*اريد|ماريد)', value)):
        return True
    return bool(re.match(
        r'^لا\s+اريد\s+(?:ال)?(?:قمصل|قنصلي|تراك|سوت|طقم|فستان|دشداش|روب|كيلوت|تنور|حذاء|جاكيت|كوت|'
        r'اسود|نيلي|وردي|احمر|بني|بيج|رصاصي|ابيض|جوزي|اخضر|ماروني|كريمي|سمائي|اصفر|بنفسجي|'
        r'هال|هذا|هاي|هذي|(?:ه)?(?:ذاك|ذيج|ذيك)(?!\w)|قياس|عمر|وحد[هة]|قطعتين|نفس|[\d٠-٩]{1,2}\s*سن)',  # «لا اريد ١٢ سنة»: that age, not the offered one
        value,
    ))


def purchase_selected(text):
    value=normalized(text)
    if re.fullmatch(r'\s*لا\s*\n\s*اريد\s+(?:قمصل[هة]|كوت|تراك|فستان|طقم|جاكيت|قبوط)\s*', value):
        return False  # «لا» to the model just shown, then the kind of piece they want instead: nothing is chosen yet.
    if re.search(r'(?<!\w)(?:كل\s*شي|كولشي|كلشي|كلما|شما|شو?\s*ما|ا?للي|الي)\s+اريد(?:ه|ها|هم)?\s+(?:ماكو|ما\s*موجود|مو\s*موجود|مخلص)(?!\w)', value):
        return False  # «كولشي اريده ماكو»: everything they wanted is missing; nothing is chosen.
    if _iraqi_affirmative_la_arid(value):
        return True
    if (re.search(r'لا\s*(?:تحجز|تثبت)|الغ[يى]', value)
            or re.search(r'ما\s*اريد|لا\s*اريد', value) and not color_correction(value)):
        return False
    iraqi_ship_order = bool(
        re.search(
            r'(?<!\w)(?:دز(?:لي|يلي|لنا|يها|ه|ها)|ارسل(?:لي|يلي|لنا)|ابعث(?:لي|يلي))\s+'
            r'(?:نفس\s+(?:هاي|هذا|هذي|الموديل|الصور[هة])|هذي|هاي|هذا|من[هها]|قطع[هة]|قطعتين|واحد[هة]?)(?!\w)',
            value,
        )
        and not re.search(r'صور[هة]|صورت[هها]|صوره[ما]|فيديو', value)
    )
    take_for_me = bool(
        re.search(r'(?<!\w)(?:اخذيلي|اخذلي|اخذي\s+لي|اخذيلنا)(?!\w)', value)
        and not re.search(r'[؟?]|صور|فيديو|رابط|شكد|بكم|(?<!\w)(?:لا|مو|ما|اذا|لو|بشرط)(?!\w)', value)
        and (product_variants.requested(value)['colors'] or product_variants.requested(value)['sizes']
             or product_variants.child_age(value) is not None)
    )
    return explicit_purchase(text) or take_for_me or iraqi_ship_order or bool(explicit_color_order(text) and
        re.search(r'(?<!\w)(?:ممكن\s+)?(?:ترسلي|ارسلي|دزي|اخذ)(?!\w)', value)) or bool(
        re.search(r'(?<!\w)اريد(?:ه|ها|هم|هن)?(?!\w)',value)) and not bool(
        re.search(r'اريد\s+(?:اعرف|استفسر|اسال|اشوف|خصم|تخفيض|تخيض|(?:ال)?(?:سعر|صور|فيديو|تفاصيل|قياسات|الوان))'
                  r'|شلون|بشكد|شكد\s*(?:سعر|واص|(?:راح\s+)?يسو[يى])',value))


def rejected_colors(text):
    """Return colors explicitly rejected by the customer (e.g. 'ما أريد كله أسود', 'مو أسود', 'غير التركوازي')."""
    value = product_variants.color_text(text)
    rejected = []
    for match in product_variants.COLOR_RE.finditer(value):
        before = value[max(0, match.start() - 28):match.start()]
        after = value[match.end():match.end() + 24]
        if (re.search(r'(?:مو|لا|ما)\s*(?:اريد\s*)?(?:كل[هة]\s*)?(?:ال)?(?:لون\s*)?$', before)
                or re.search(r'(?<!\w)(?:ب?غير|عدا|باستثناء|سوى|بلا|بدون)\s*(?:(?:ال)?لون\s*)?$', before)
                or re.match(r'\s+(?:ما\s*اريد(?:ه|ها)?|مو\s+مرغوب|(?:ما|مو|غير)\s*مقبول|ما\s*يعجب(?:ني|ه|ها))(?:\s|[،,.!?؟]|$)', after)
                or re.search(r'(?<!\w)(?:ال)?لون\s*(?:ال)?$', before)
                and re.match(r'\s+(?:ما\s*احبه?ا?|ماحبه?ا?|ماريده?ا?)(?!\w)', after)):
            color = product_variants.ALIASES[match[1]]
            if color not in rejected:
                rejected.append(color)
    return rejected


def is_just_browsing(text):
    """Customer explicitly states they are only browsing/looking right now (stop booking push)."""
    value = normalized(text).strip(' .!؟?،🌷🌹❤')
    if re.search(r'احجز|ثبت|اطلب|دز(?:لي|يلي)|ارسل(?:لي|يلي)', value):
        return False
    return bool(re.search(
        r'(?<!\w)(?:اي\s+)?بس\s+(?:دا?اشوف|داشوف|اشوف|اتفرج|استفسر|اسال|دا?اتفرج)(?!\w)',
        value,
    ))


_WILL_RETURN_RE = re.compile(
    r'(?<!\w)(?:(?:خل(?:ي|يني)?\s+)?ا?شاور|اسال\s+(?:زوجي|رجلي|اهلي|امي|ابو\w*|ال?بيت)|'
    r'[وف]?(?:ارجع|ارد)\s*ل(?:ج|چ|ك|كم)|[وف]?ا?راسل(?:ج|چ|ك|كم)|[وف]?انطي(?:ج|چ|ك|كم)\s+خبر|'
    r'[وف]?اك[لو]+(?:ج|چ|ك|كم)\s+اذا|(?:ب|ل)?(?:جعب|كعب|نهاي[هة]|راس)\s*(?:ال)?شهر)(?!\w)')


def will_return(text):
    """«أشاور الأهل وأرجعلج»: the customer closes for now; no question, price or booking left open."""
    value = normalized(text)
    if re.search(r'[؟?]|شكد|بيش|شنو|شلون|شوكت|وين|متوفر|اكو|ثبت|احجز|دز|طلع|وصل|غلط|كبير|جبير|صغير|تبديل|\d{7}', value):
        return False
    lines = [line for line in value.split('\n') if line.strip()]
    return bool(lines and _WILL_RETURN_RE.search(lines[-1]))


def is_scope_closed(text):
    """Customer explicitly closes the scope of their order (stop all extra suggestions/upsells)."""
    value = normalized(text).strip(' .!؟?،🌷🌹❤')
    if re.search(r'[؟?]|غير\s*موديل|موديل\s*ثاني|بعد\s+شنو|اكو\s+بعد', value):
        return False
    return bool(re.search(
        r'(?<!\w)(?:بس\s+(?:ال)?(?:قطعتين|قطعه|هذا|هاي|هذي|هذه|هذني|هذول|ذني|الطلب)(?:\s+(?:احجز(?:ي|يلي)?|ثبت(?:ي|يلي)?|اريد(?:ه|ها|هم|هن)?|عفي[هة]|حبيبتي|عيوني|فقط))?'
        r'|كافي\s+(?:بس\s+)?(?:هذا|هاي|هذني|القطعتين)|لا\s+تضيف(?:ين)?\s+شي)(?!\w)',
        value,
    ))


def wants_largest_size(text):
    """«اكبر قياس عدكم دزولي» chooses it; «شنو اكبر قياس؟» only asks."""
    value = normalized(text)
    return bool(re.search(r'(?<!\w)(?:ال)?اكبر\s+(?:قياس|سايز|نمر[هة])(?!\w)', value)
                and re.search(r'(?<!\w)(?:دز|ارسل|ثبت|اريد|احجز|خلي|انط|نطي)', value)
                and not re.search(r'[؟?]|(?<!\w)(?:شنو|شكد|كم|لو|اذا|ما\s*اريد|مو|صور[هة]?)(?!\w)|متوفر|موجود', value))


def largest_age(product):
    """The largest whole-year size that can really be sold, or None."""
    for years in range(17, 0, -1):
        if (child_size_index.available_for_age(product, years * 12)
                and not product_variants.order_choice_error(product, 'size', f'{years} سنوات')):
            return years
    return None


def purchase_declined(text):
    value = normalized(text)
    if _iraqi_affirmative_la_arid(value):
        return False
    if re.search(r'لا\s*(?:تحجز|تثبت)|الغ[يى]', value):
        return True
    if re.search(r'ما\s*اريد|لا\s*اريد', value) and not color_correction(value):
        # Rejecting a specific color ("ما أريد كله أسود") or garment category ("ما أريد تنورة وبلوز ردت فساتين")
        # narrows/pivots preferences rather than cancelling the entire conversation/order.
        from .. import catalog_profile as _cp
        if rejected_colors(value) or _cp.excluded_types(value):
            return False
        return True
    if (re.search(r'لا\s+(?:ال)?لون\s+ولا\s+(?:ال)?قياس\s+(?:يرهم|يناسب)|(?:ما\s*يرهم|ما\s*يناسب)(?:\s+(?:لي|الي|النا))?(?:\s|$|[.!،])', value)
            and not re.search(r'غير\s+موديل|موديل\s+ثاني|بديل|اكو|عندكم|عدكم|شوفي|دزي|دور|وريني|[؟?]', value)):
        return True
    return False


def accepts_purchase_prompt(state, reply):
    from .light_turns import offers_viewing
    return (reply.get('question_field') == 'purchase_intent' and not offers_viewing(reply.get('text'))
            and bool(state['cart']) and reply.get('cart_key') == digest(state['cart']))


def recapped_line(state, reply):
    """«قطعة وحدة لون جوزي قياس 3XL.» then «اي»: the customer confirms that exact piece."""
    said = normalized(reply.get('text') or '')
    if len(state['cart']) != 1 or not complete_choice(state) or reply.get('question_field') or re.search(r'[؟?]', said):
        return False
    line = state['cart'][0]
    size = normalized(str(line.get('size') or ''))
    return bool(line.get('color') and size and normalized(line['color']) in said and size in said
                and not re.search(r'مخلص|غير\s+متوفر|ما\s*(?:متوفر|يرهم|يلبس)', said))


def takes_single_piece(state, reply, text):
    """«تضيفين قطعة ثانية لو نثبت وحدة بس؟» answered «وحدة بس»: book that one."""
    clean = normalized(text)
    return bool(reply.get('second_item_offer') and len(state['cart']) == 1 and state['cart'][0].get('quantity') == 1
                and complete_choice(state) and re.search(r'(?<!\w)و?(?:وحد[هة]|واحد[هة]|قطع[هة])(?!\w)', clean)
                and not re.search(r'[؟?]|(?<!\w)(?:شكد|اشكد|بيش|شنو|ثاني[هة]?|لو|اذا|غير|ما)(?!\w)', clean))


def complete_choice(state):
    return bool(state['cart']) and all(
        line.get('color') and (line.get('size_system') == 'none' or line.get('size')
                              or line.get('age_months') is not None or line.get('weight_kg') is not None)
        for line in state['cart'])


def check_palette(state, product, text, event_id):
    """Do not silently drop a requested second color just because one line was valid."""
    if state.get('order_id') or not product or not product.get('colors'):
        return
    pid = product['product_id']
    clean = normalized(text)
    wanted = product_variants.requested(text)['colors']
    if not wanted or re.search(r'[؟?]|(?<!\w)(?:لو|او|اذا|متوفر|موجود|بدل|مو)(?!\w)', clean):
        return
    rows = state['cart']
    if len({line['product_id'] for line in rows} | {pid}) > 1:
        return
    available = product_variants.colors(product['colors'])
    rejected = [c for c in wanted if c not in available]
    conditions = state['conditions']
    if (len(wanted) >= 2 and rejected and available
            and re.search(r'قطعتين|ثنين|(?:^|\s)مع\s+|(?:احجز|ثبت|اريد)', clean)):
        conditions[:] = [c for c in conditions if c.get('kind') != 'palette']
        conditions.append(dict(kind='palette', status='pending', event_id=event_id, product_id=pid,
                               field='color', requested=' و'.join(rejected), available=product['colors'],
                               reason='لا تحجزي جزء من الاختيار ولا تستبدلي اللون بدون موافقة'))
    elif not rejected and rows and not purchase_declined(text):
        chosen = [line.get('color') or '' for line in rows for _ in range(line['quantity'])]
        if (len(chosen) == len(wanted) and set(product_variants.colors('، '.join(chosen))) == set(wanted)
                and (direct_color(text) or re.search(r'اريد|فقط|بس|وحد[هة]|بدال|اعتمد|احجز|ثبت', clean))):
            conditions[:] = [c for c in conditions if c.get('kind') != 'palette']


def apply_intent(state,plan,event_id,evidence,quote=None,last_reply=None, *, confirmed_color_correction=False):
    from .negotiation import pushback, request
    text=evidence['payload'].get('text','');value=normalized(text)
    bargaining = bool(state.get('price_request') and pushback(text))
    reply = last_reply or {}
    purchase_prompt = accepts_purchase_prompt(state, reply)
    confirmed_purchase = bool(is_confirmation(text) and state['cart'] and (
        state.get('purchase_event') or purchase_prompt or recapped_line(state, reply)))
    corrected = color_correction(value)
    fit_preference = re.search(r'(?<!\w)(?:خلي|اريد(?:ه|ها)?)\s+(?:(?:ال)?قياس\s+)?(?:كبير|اكبر|راهي|واسع)', value)
    weight_question = reply.get('text', '') if reply.get('question_field', '').endswith('.weight_kg') else ''
    requested_variants = product_variants.requested(text)
    variant_inquiry = bool(
        requested_variants.get('colors')
        or requested_variants.get('sizes')
        or re.search(r'(?:غير\s+موديل|بديل|موديل\s+ثان[يى]|متوفر[هة]?|موجود[هة]?|اكو|يا\s*(?:قياس|لون|مقاس))', value)
    )
    selection = bool(confirmed_color_correction or purchase_selected(text) or direct_color(text) or direct_clothing_size(text)
                     or explicit_color_order(text, accept_pair=bool(state.get('purchase_event')))
                     or product_variants.weight_answer(text, weight_question) or fit_preference)
    if explicit_cancellation(value) or (purchase_declined(value) and not confirmed_color_correction and not variant_inquiry) or (
        not corrected and plan['intent']=='withdraw' and not bargaining
        and not confirmed_purchase and not selection and not variant_inquiry):
        state.update(purchase_event=None,conditions=[])
        state.pop('checkout_prompt',None)
        state.pop('price_request',None)
        state.pop('delivery_note',None)
        return True
    # Remove legacy arbitrary "if" barriers. Real typed constraints remain.
    state['conditions']=[c for c in state['conditions'] if c.get('kind') and c.get('status')=='pending']
    pending=constraint(delivery_note(text)[0])
    price_request=request(text)
    if price_request and (state['cart'] or state.get('purchase_event')):
        if not price_request.get('discretionary') or not state.get('price_request'):
            state['price_request']=price_request
            pending=dict(kind='price',text=text,status='pending')
    if pending:
        pending['event_id']=event_id
        state['conditions']=[c for c in state['conditions'] if c['kind']!=pending['kind']]+[pending]
    if re.search(r'مو\s*شرط|ما\s*يحتاج|عادي\s+اي\s+وقت|ما\s*يخالف|ميخالف|عادي\s+(?:ثبت|احجز)',value):
        state['conditions']=[c for c in state['conditions'] if c['kind']!='delivery_deadline']
    elif (any(c.get('kind')=='delivery_deadline' for c in state['conditions'])
          and not pending and (explicit_purchase(text) or re.search(r'اريد\s+احجز|اشلون\s+احجز|شلون\s+احجز', value))):
        state['conditions']=[c for c in state['conditions'] if c['kind']!='delivery_deadline']
    elif (not pending and reply.get('question_field') in {'delivery_deadline.accept','purchase_intent'}
          and '؟' not in text and '?' not in text
          and (is_confirmation(text) or reply['question_field']=='delivery_deadline.accept'
               and re.search(r'(?<!\w)(?:عادي|يناسبني|ماكو\s+مشكل[هة])(?!\w)',value)
               and not re.search(r'(?<!\w)(?:لا|ما|مو)(?!\w)',value))):
        # «يناسبج هالوقت حتى نثبت؟» «تمام»: they took our window instead of «اريدهن باجر».
        state['conditions']=[c for c in state['conditions'] if c['kind']!='delivery_deadline']
    contacts=state.get('contact_events',{})
    contextual=state.get('checkout_prompt') and bool(state['cart']) and any(
        state['contact'].get(f) and contacts.get(f) == event_id for f in ('phone','address'))
    # Two independent delivery declarations in the current product conversation
    # also express checkout; a single price enquiry with contacts does not.
    declared=(bool(state['cart']) and all(state['contact'].get(f) for f in ('phone','address','province'))
              and contacts.get('phone') and contacts.get('address') and contacts['phone']!=contacts['address']
              and event_id in (contacts['phone'],contacts['address'],contacts.get('province')))
    explicit_shipping_choice = any(shipping_selection(line)[0] for line in text.splitlines())
    price_enquiry = bool(re.search(
        r'(?:شكد|اشكد|كم|بشكد)\s*(?:سعر|واصل|يطلع|يصير|حساب|مجموع|توصيل)|'
        r'واصل(?:ات|ة|ه)?\s*(?:شكد|اشكد|كم|بشكد)|(?:ال)?سعر\s*(?:شكد|اشكد|كم)',
        value,
    ))
    answered_with_details = bool((purchase_prompt or explicit_shipping_choice or complete_choice(state))
        and contacts.get('phone') == event_id == contacts.get('address')
        and state['contact'].get('province')
        and contact_only(text, quoted_total=(quote or {}).get('total')))
    full_details_booking = bool(
        state['cart']
        and (complete_choice(state) or purchase_prompt or explicit_shipping_choice or plan.get('intent') == 'buy')
        and all(state['contact'].get(f) for f in ('phone', 'address', 'province'))
        and event_id in (contacts.get('phone'), contacts.get('address'), contacts.get('province'))
        and not pending
        and not price_enquiry
        and not purchase_declined(value)
    )
    # Also commit when phone+address+province were already sent earlier in this purchase
    # and the customer now answers the final missing cart choice (e.g. color "اسود") or confirms ("تمام").
    asked_final_choice = bool(
        str(reply.get('question_field') or '').startswith(('cart.', 'product.'))
        or reply.get('question_field') in {'purchase_intent', 'price.accept'}
        or state.get('checkout_prompt')
    )
    completed_after_contacts = bool(
        state['cart']
        and not state.get('order_id')
        and complete_choice(state)
        and all(state['contact'].get(f) for f in ('phone', 'address', 'province'))
        and contacts.get('phone') and contacts.get('address')
        and asked_final_choice
        and (selection or is_confirmation(text) or plan.get('intent') == 'buy')
        and not pending
        and not price_enquiry
        and not purchase_declined(value)
        and not re.search(r'متوفر|موجود|اكو|قماش|خام[هة]|صور|الوان|طول', value)
    )
    if (confirmed_color_correction or purchase_selected(text) or takes_single_piece(state, reply, text) or contextual or declared
            or confirmed_purchase or answered_with_details or full_details_booking or completed_after_contacts):
        state['purchase_event']=event_id
    return False
