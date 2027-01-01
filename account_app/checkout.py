"""Deterministic contact and checkout guards; no model or network calls."""
import re
import unicodedata
try:
    from . import product_variants
except ImportError:
    import product_variants


DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")
COLOR_REVIEW_STATUS = 'يتطلب مراجعة اللون'


def normalized(value):
    text = unicodedata.normalize("NFKC", str(value or "")).translate(DIGITS)
    return re.sub(r"[ـ\u064b-\u065f\u0670]", "", text).translate(str.maketrans('أإآیک', 'ااايك')).lower()


_KURDISH_GEO_FOLD = str.maketrans({
    'ڵ': 'ل',
    'ێ': 'ي',
    'ۆ': 'و',
    'ە': 'ه',
    'ڕ': 'ر',
    'ک': 'ك',
    'ڤ': 'ف',
    'پ': 'ب',
    'ژ': 'ز',
})


def _fold_kurdish_geo(value):
    return normalized(value).translate(_KURDISH_GEO_FOLD)


def explicit_purchase(value):
    """Direct Iraqi purchase requests; capability questions and negation are not consent."""
    text = re.sub(r'(?<!\w)اثيبت(?!\w)', 'ثبتي', normalized(value))
    if re.search(r'(?<!\w)(?:ما\s*اريد|ماريد|لا\s*اريد|ما|مو|لا)\s*(?:ت?حجز\w*|ت?ثبت\w*|احجز\w*)(?!\w)', text):
        return False
    if re.search(r'(?<!\w)(?:شلون|كيف|اكدر|اگدر|يصير|ممكن)\s+(?:احجز|اطلب|اشتري)(?!\w)|'
                 r'(?<!\w)(?:اذا|لو)\s+(?:اريد|احجز|اطلب|اشتري)(?!\w)', text):
        return False
    # «نعم تثبيت», «اي حجز», «تثبيت الطلب»: the noun alone, said as the whole answer.
    if re.fullmatch(r'(?:(?:نعم|اي|اكيد|تمام|اوكي?|موافق[هة]?)\s+(?:اريد\s+)?(?:ال)?(?:تثبيت|حجز)|(?:اريد\s+)?(?:تثبيت|حجز))'
                    r'(?:\s+(?:ال)?(?:طلب|حجز|قطع[هة]))?(?:\s+(?:عيني|عيوني|حبيبتي|حياتي|رجاء|هسه|فدو[هة]))*[\s.!،]*', text.strip()):
        return True
    # «أثبت، ناحية كذا 07…»: the answer to «أثبتلك الطلب؟» written together with where it goes.
    if (re.match(r'\s*(?:(?:اي|نعم|تمام|خلص|اوكي?)[\s،,.]+)?ا?ثبت(?=[\s،,.]+\S)', text) and phone_number(text)
            and not re.search(r'[؟?]|(?<!\w)(?:اذا|لو|بشرط|بعدين|ما|مو)(?!\w)', text)):
        return True
    direct = r'(?<!\w)(?:ثبتي(?:لي|ه|ها|هن|هم)?|ثبت(?:\s*لي|ولي|وا)|ا?حجزي(?:لي|لنا|ه|ها|هن|هم)?|احجز(?:يلي|ي|لي|ولي|وا)?)(?!\w)'
    requested = (r'(?<!\w)(?:اريد(?:ج|ك)?|ممكن)\s+(?:ان\s+)?'
                 r'(?:ت?حجز(?:ينلي|يلي|لي|ولي|ين|ون)?|ت?ثبت(?:ينلي|يلي|لي|ولي|ين|ون|ي)?|اطلب|احجز|اشتري)(?!\w)')
    kurdish_buy = r'(?<!\w)(?:ئەمە\s*وێت|ئەمەوێت|دەمە\s*وێت|دەمەوێت|بۆم\s+بنێرە|بینێرە|حجز\s+بکە|تۆماری\s+بکە)(?!\w)'
    return bool(
        re.search(direct + '|' + requested + r'|(?<!\w)ثبت\s+(?:الطلب|الحجز)(?!\w)', text)
        or re.search(kurdish_buy, normalized(value))
    )


def declared_variant_purchase(value):
    """A stated variant choice is buying intent; enquiries and conditions are not."""
    text = normalized(value)
    if not re.match(r'^اريد(?:ه|ها|هم|هن)?\s+', text):
        return False
    if re.search(r'[؟?]|(?<!\w)(?:اذا|لو|او|لا|ما|مو|اعرف|استفسر|اسال|اشوف|'
                 r'شنو|شكد|كم|شلون|متوفر|موجود|خصم|تخفيض|سعر|اقارن|افكر|بعدين|'
                 r'محتار[هة]?|متردد[هة]?|بشرط)(?!\w)|صور|فيديو', text):
        return False
    choices = product_variants.requested(value)
    return bool((choices['colors'] or choices['sizes']) and not unresolved_purchase_terms(value))


_PHONE_SEPARATOR = r"[ \t\u00a0\u200e\u200f\u202a-\u202f\u2066-\u2069()\-]"
PHONE = re.compile(rf"(?<!\d)(?:(?:\+?964|00964){_PHONE_SEPARATOR}*7|0{_PHONE_SEPARATOR}*7)"
                   rf"(?:{_PHONE_SEPARATOR}*\d){{9}}(?!\d)")
PROVINCES = {
    "بغداد": ("بغداد",), "البصرة": ("البصرة", "البصره", "بصره", "بصرة"),
    "نينوى": ("نينوى", "الموصل", "موصل"), "أربيل": ("اربيل", "هولير", "هەولێر", "هه ولير"),
    "دهوك": ("دهوك", "دهۆك", "دهۆک"), "السليمانية": ("السليمانية", "سليمانية", "سليمانيه", "سليماني", "سليمانى", "السليمانى", "سلێماني", "سڵێمانی", "سڵێماني"),
    "كركوك": ("كركوك", "كەركوك", "کەرکوک", "كركووك"), "الأنبار": ("الانبار", "انبار"),
    "النجف": ("النجف", "نجف"), "كربلاء": ("كربلاء", "كربلا"),
    "بابل": ("بابل", "الحلة", "حلة", "حله"), "واسط": ("واسط", "الكوت", "كوت"),
    "ميسان": ("ميسان", "العمارة", "عمارة"), "ذي قار": ("ذي قار", "الناصرية", "ناصرية"),
    "المثنى": ("المثنى", "المثني", "السماوة", "سماوة"), "الديوانية": ("الديوانية", "ديوانية", "القادسية"),
    "صلاح الدين": ("صلاح الدين", "تكريت"), "ديالى": ("ديالى",),
}
DISTRICT_PROVINCES = {
    "بغداد": ("الكرادة", "كرادة", "الدورة", "دوره ميكانيك", "ميكانيك الدورة", "دورة زراعي", "دورة الزراعي",
              "الاعظمية", "اعظمية", "الكاظمية", "كاظمية", "الزعفرانية", "زعفرانية", "البنوك", "بنوك",
              "العامرية", "عامرية", "الغزالية", "غزالية", "الحارثية", "البياع", "بياع", "السيدية", "سيدية",
              "زيونة", "زيونه", "مدينة الصدر", "الشعلة", "شعلة", "المنصور", "منصور", "المشتل", "مشتل",
              "البلديات", "بلديات", "بغداد الجديدة", "الشعب", "لشعب", "حي الشعب", "جميلة", "الحسينية", "الراشدية",
              "الجادرية", "جادرية", "اليرموك", "يرموك", "حي الجامعة", "العطيفية", "الحرية", "الطالبية",
              "شارع فلسطين", "ساحة بيروت", "ساحه بيروت", "ساحة التحرير", "ساحة النسور", "ساحة عدن", "ساحة ميسلون",
              "حي الجهاد", "حي العامل", "حي العدل", "حي الخضراء", "حي اور", "حي القاهرة", "حي تونس",
              "حي الجوادين", "حي الاعلام", "باب المعظم", "الباب المعظم", "باب الشرقي", "الباب الشرقي", "المعالف", "كمب سارة", "الكمالية", "العبيدي", "الفضيلية",
              "سبع ابكار", "السبع ابكار", "الحبيبية", "الامين",
              "الصليخ", "الوزيرية", "ابو دشير", "جسر ديالى", "بسماية", "بسمايه",
              "ابو غريب", "المحمودية", "اليوسفية", "اللطيفية", "المدائن", "النهروان", "التاجي", "الطارمية"),
    "صلاح الدين": ("طوزخورماتو", "طوز خورماتو", "سامراء", "سامرا", "بلد", "بيجي", "الدجيل", "دجيل", "الشرقاط", "شرقاط", "الضلوعية", "ضلوعية", "الدور", "العلم", "الاسحاقي"),
    "الأنبار": ("الرمادي", "رمادي", "الفلوجة", "فلوجة", "هيت", "حديثة", "القائم", "راوه", "راوة", "عنه", "عانة", "الرطبة", "الكرمة", "كرمة", "الخالدية", "خالدية", "الحبانية", "عامرية الفلوجة"),
    "نينوى": ("تلعفر", "سنجار", "الحمدانية", "قرقوش", "برطلة", "تلكيف", "بعشيقة", "القيارة", "مخمور", "ربيعة", "الشيخان", "شيخان", "كلكجي", "حمام العليل", "بادوش"),
    "البصرة": ("الزبير", "ابو الخصيب", "شط العرب", "القرنة", "قرنة", "الفاو", "سفوان", "ام قصر", "الهارثة", "العشار", "عشار", "التنومة", "تنومة", "المعقل", "الجبيلة", "البراضعية", "خور الزبير"),
    "ذي قار": ("الشطرة", "شطرة", "الرفاعي", "رفاعي", "سوق الشيوخ", "الجبايش", "الغراف", "غراف", "قلعة سكر", "البطحاء", "الدواية", "الفجر", "سيد دخيل"),
    "ميسان": ("المجر الكبير", "مجر الكبير", "قلعة صالح", "علي الغربي", "علي الشرقي", "الكحلاء", "الميمونة", "كميت", "ناحية السلام", "ناحيه سلام", "قلعة قصاب", "قلعه قصاب"),
    "واسط": ("الصويرة", "صويرة", "العزيزية", "عزيزية", "النعمانية", "نعمانية", "بدرة", "جصان", "شيخ سعد", "الزبيدية", "الموفقية"),
    "بابل": ("المسيب", "مسيب", "المحاويل", "محاويل", "الهاشمية", "هاشمية", "القاسم", "قاسم", "الحمزة الغربي", "الاسكندرية", "اسكندرية", "سدة الهندية", "الشوملي", "شوملي", "الكفل", "كفل", "المدحتية", "مدحتية"),
    "ديالى": ("بعقوبة", "بعقوبه", "الخالص", "خالص", "خانقين", "بلدروز", "المقدادية", "مقدادية", "شهربان", "جلولاء", "جلولاه", "بني سعد", "كنعان", "مندلي", "كفري", "بهرز", "ابي صيدا"),
    "النجف": ("الكوفة", "كوفة", "المناذرة", "مناذرة", "المشخاب", "مشخاب", "العباسية", "الحيدرية"),
    "كربلاء": ("طويريج", "طوريج", "الطوريج", "عين التمر", "الحر", "الهندية", "الجدول الغربي"),
    "الديوانية": ("الشامية", "شامية", "عفك", "غماس", "السنية", "الدغارة", "دغارة", "الحمزة الشرقي", "المهناوية", "مهناوية", "الصلاحية"),
    "المثنى": ("الرميثة", "رميثة", "الخضر", "السلمان", "الوركاء", "المجد", "الهلال"),
    "دهوك": ("زاخو", "زاخۆ", "عقرة", "ئاكرێ", "ئاکرێ", "اكري", "العمادية", "عمادية", "ئامێدی", "سميل", "سێمێل", "سيميل", "بردرش", "بەردەڕەش", "دوميز", "دۆمیز", "باتيفا", "سرسنك", "سەرسەنگ"),
    "أربيل": ("سوران", "سۆران", "شقلاوة", "شەقڵاوە", "شقلاوه", "كويسنجق", "كوية", "کۆیە", "كويه", "خبات", "خەبات", "جومان", "چۆمان", "عينكاوة", "عنكاوة", "عەنکاوە", "عنكاوه", "كسنزان", "کەسنەزان", "دارتو", "دارەتوو", "بحركة", "بحركه", "بەحرکە", "رواندوز", "ڕواندز", "حرير", "هەریر", "بنصلاوة", "بنصلاوه", "بەنسڵاوە", "مصيف"),
    "السليمانية": ("طاسلوجة", "طاسلوجه", "طاسڵوجە", "تاسلوجة", "تاسلوجه", "تاسڵوجە", "حلبجة", "حلبجه", "هەڵەبجە", "هلبجه", "كلار", "كەلار", "کەلار", "رانية", "رانيه", "ڕانيە", "ڕانیە", "جمجمال", "چەمچەماڵ", "چمچمال", "دوكان", "دوکان", "قلعة دزة", "قەڵادزێ", "دربندخان", "دربنديخان", "دەربەندیخان", "بكرجو", "بەکرەجۆ", "بكرهجو", "بازيان", "بازیان", "شورش", "شۆڕش", "عربت", "عەربەت", "سيد صادق", "سەید سادق", "بنجوين", "پێنجوێن"),
    "كركوك": ("الحويجة", "حويجة", "داقوق", "دبس", "رحيماوة", "رحيماوه", "رەحیماوا", "شورجة", "شورجه", "شۆرجە", "التون كوبري", "پردێ"),
}


def phone_number(text):
    match = PHONE.search(str(text or "").translate(DIGITS))
    if not match:
        return ""
    digits = re.sub(r"\D", "", match.group())
    if digits.startswith("00964"):
        digits = "0" + digits[5:]
    elif digits.startswith("964"):
        digits = "0" + digits[3:]
    return digits


def invalid_shipping_address(text):
    """Reject known non-address declarations, including saved model guesses."""
    clean = re.sub(r"^محافظ[ةه]\s+", "", _fold_kurdish_geo(text).strip(" ,،.\n"))
    return (not clean or
            any(clean.replace('ة', 'ه') == _fold_kurdish_geo(alias).replace('ة', 'ه') for aliases in PROVINCES.values() for alias in aliases) or
            bool(re.search(r"(?:ليش\s+انتو|انتو\s+(?:في|ب)|وين\s+(?:مكانكم|محلكم)|لو\s+خارجها)", clean)))


def has_shipping_landmark(address):
    clean = normalized(address)
    return bool(re.search(r'(?<!\w)(?:قرب|مقابل|مقابيل|خلف|يم|مجاور|بجانب|بجوار)\s+\S{2,}', clean)
                or re.search(r'(?:اقرب\s+)?نقط[ةه](?:\s+دال[ةه])?\s*[:：-]?\s*\S{2,}', clean)
                or re.search(r'(?<!\w)(?:مدرس[ةه]|جامع[ةه]?|مستشفى|صيدلي[ةه]|مجمع)\s+\S{2,}', clean)
                or (re.search(r'محل[ةه]\s*\d+', clean) and re.search(r'زقاق\s*\d+', clean)
                    and re.search(r'دار\s*\d+', clean)))


CHECKOUT_ETA_SUFFIX = re.compile(r'(?:^|[\s،,.])و?(?:شوكت|يمتى|متى)\s+يوصل(?:ني|نا| الطلب)?[؟?!.\s]*$')
CHECKOUT_DONE_SUFFIX = re.compile(r'(?:[،,]|\.\s*|\s+)(?:ها صار|بعد تحتاجين شي)[؟?!.\s]*$')


def checkout_declaration(text):
    return CHECKOUT_DONE_SUFFIX.sub('', CHECKOUT_ETA_SUFFIX.sub('', text)).rstrip(' .،,')


_COAT_AFTER = re.compile(
    r'\s+(?:و?(?:ال)?(?:ك(?:ا)?روهات|ولادي|بناتي|رجالي|نسائي|نسواني|اطفال|شتوي|فرو|جلد|جوخ|طويل|قصير|سحاب|مبطن|'
    r'اسود|ابيض|احمر|ازرق|اخضر|بني|جوزي|رصاصي|بيجي?|وردي|نيلي|كحلي|سود[هة]|عمر|قياس|عدد|سعر|لون|الوان|صور[هة]?|قماش\w*|موجود|متوفر)|'
    r'لعمر|بعمر|ل?بنتي|لابني|لولدي|ا?لل?ي(?=\s+(?:عندكم|عدكم|ب|شفت|نازل|معروض|دزيت))|حلو|شنو|شلون|لو|لان|طوله|قياسه|سعره|لونه|بيش|بشكد|بكم|'
    r'بي[هة]?|بيهن|ماكو|يلبس|يجي|يدفي|وياه|فقط|بس|هذا|تخفيض|(?:شكد|كم)(?!\s+(?:ال)?(?:توصيل|اجور|يصير\s+(?:ال)?توصيل)))(?!\w)')
_COAT_BEFORE = re.compile(
    r'(?<!\w)(?:سعر|هذا|هاذا|هذ[هة]|هاي|هيج|هيجي|نفس|بس|فقط|يكون|اكو|عدكم|عندكم|اثنين|ثنين|قطعتين|شفت|قياس|صور[هة]|مال|بخصوص|'
    r'(?:ا?ثبت\w*|احجز\w*|نثبت\w*)(?:\s+(?:لي|على))?|عجبني|اخذ|ناخذ|اريد|اشتري|اطلب|رايد[هة]?)\s+(?:هذا\s+)?$')
_TOWN_BEFORE = re.compile(r'(?<!\w)(?:واسط|محافظ[هة]|مدين[هة]|عنوان\w*|العنوان|ساكن\w*|سكن\w*|من|توصيل(?:\s+(?:الى|الي|على))?|شحن)\s+$')
_TOWN_AFTER = re.compile(r'\s+(?:ال)?(?:حي|شارع|منطق[هة]|قرب|مقابل|محل[هة]|قضاء|ناحي[هة]|مركز|خلف|يم|واسط)(?!\w)')


def names_a_coat(clean, match):
    """«الكوت النيلي», «شفت الكوت اللي عندكم» are the garment; «الكوت شارع النهر», «اني من الكوت» are the city."""
    if match.group() not in {'كوت', 'الكوت'}:
        return False
    before, end = clean[:match.start()], match.end()
    if _TOWN_AFTER.match(clean, end) or _TOWN_BEFORE.search(before):
        return False
    return bool(_COAT_AFTER.match(clean, end) or _COAT_BEFORE.search(before))


def names_a_neighbourhood(clean, match):
    """«المحمودية مجمع القادسية», «عمارة 4»: a quarter many cities have, or a building; no province."""
    word = match.group().replace('ة', 'ه')
    if word == 'عماره':
        return bool(re.match(r'\s*(?:رقم\s*)?\d', clean[match.end():]))
    if not word.endswith('القادسيه'):
        return False
    before = clean[:match.start()]
    if re.search(r'(?<!\w)(?:حي|مجمع|منطق[هة]|محل[هة]|شارع|ساح[هة]|دور|شقق|مدين[هة]|قري[هة]|جامع[هة]?|مدرس[هة])\s+$', before):
        return True
    return any(re.search(r'(?<!\w)(?:بال|ب)?' + re.escape(_fold_kurdish_geo(alias)).replace('ة', '[ةه]') + r'(?!\w)', before)
               for canonical, aliases in DISTRICT_PROVINCES.items() if canonical != 'الديوانية' for alias in aliases)


def contact_fields(text, previous=None):
    """Extract declarations, never an address from a shipping question."""
    previous = previous or {}
    original = str(text or "").translate(DIGITS)
    # A hypothetical destination is not the buyer's delivery address.
    if not re.search(r'(?<!\w)(?:اذا|لو|الى|الي|توصيل|شحن)(?!\w)', normalized(original)):
        original = checkout_declaration(original)
    clean = normalized(original)
    if "http://" in clean or "https://" in clean:
        return {}
    result = {}
    phone = phone_number(original)
    if phone:
        result["phone"] = phone
    is_question = bool(re.search(r"[؟?]|\b(?:شكد|كم|بشكد|شوكت|يوصل|توصيل|يصير|ليش|وين)\b", clean))
    declaration = bool(re.search(r"(?:عنواني|العنوان|اني من|انا من)", clean))
    if phone and is_question:
        # A question after declared contact details does not erase the address.
        prefix = re.split(r'\s+(?:و?شكد|و?كم|و?شوكت|و?يمتى|و?متى|و?شلون|و?اكدر)\b', original, maxsplit=1)[0]
        if prefix != original and phone_number(prefix):
            result.update(contact_fields(prefix, previous))
    province = ""
    # A mall/hospital name must not overrule the city at the start of an address.
    locality_raw = re.split(r"(?:قرب|مقابل|مقابيل|خلف|يم|مجاور|شارع|مول|جامع|مستشفى)\s", clean, maxsplit=1)[0]
    if not locality_raw.strip():
        locality_raw = clean
    # «شيخان طابعة للموصل»: which province the place belongs to.
    belongs = re.search(r'(?<!\w)[تط]ابع(?:[هة]|ين)?\s+(?:الى\s+|الي\s+)?ل?(?:ل|محافظ[هة]\s+)?(?=\w)', clean)
    if belongs:
        locality_raw = clean[:belongs.start()] + ' ' + clean[belongs.end():]
    locality = _fold_kurdish_geo(locality_raw)
    if declaration or not is_question:
        province_hits = []
        for canonical, aliases in PROVINCES.items():
            for alias in aliases:
                folded_alias = _fold_kurdish_geo(alias)
                pat = r"(?<!\w)(?:بال|ب)?" + re.escape(folded_alias).replace('ة', '[ةه]') + r"(?!\w)"
                for m in re.finditer(pat, locality):
                    if names_a_neighbourhood(locality, m):
                        continue
                    # The text was cut at «شارع» or «قرب»: a street follows, so this is the city.
                    street_next = locality_raw != clean and not locality[m.end():].strip()
                    if not street_next and names_a_coat(locality, m):
                        continue
                    province_hits.append((m.start(), canonical))
        if province_hits:
            province_hits.sort(key=lambda item: item[0])
            province = province_hits[0][1]
            result["province"] = province
        if not province:
            district_hits = []
            for canonical, aliases in DISTRICT_PROVINCES.items():
                for alias in aliases:
                    folded_alias = _fold_kurdish_geo(alias)
                    pat = r"(?<!\w)(?:بال|ب)?" + re.escape(folded_alias).replace('ة', '[ةه]') + r"(?!\w)"
                    m = re.search(pat, locality)
                    if m:
                        district_hits.append((m.start(), canonical))
            if district_hits:
                district_hits.sort(key=lambda item: item[0])
                province = district_hits[0][1]
                result["province"] = province
    removal = re.fullmatch(r"(?:احذف|احذفي|شيل|شيلي)\s+(?:كلمة\s+)?(.+?)(?:\s+من العنوان)?[.!]?$", original.strip())
    if removal and previous.get("address"):
        token = removal.group(1).strip()
        address = re.sub(re.escape(token) + r"(?:\s+\d+)?", "", str(previous["address"])).strip()
        if address and address != previous["address"]:
            return {"address": address}
    without_phone = PHONE.sub("", original).strip(" ,،.\n")
    explicit = re.search(r"(?<!\w)(?:عنواني|العنوان|عنوان)(?!\w)\s*[:：-]?\s*(.+)", without_phone, re.S)
    location_marker = re.search(r"\b(?:حي|قرب|شارع|سريع|محلة|محله|زقاق|دار|قرية|قريه|قضاء|ناحية|ناحيه|مجمع|مستشفى|جامع|جامعة|جامعه|مدرسة|مدرسه|صيدلية|صيدليه|مول|محطة|محطه|مقابل|خلف|زون|منطقة|منطقه|مرتفعات|كراج|گراج|گەراج|شەقام|گەڕەک|نزیک)\b|(?:رقم\s*(?:ال)?دار|دار|زقاق)\s*\d+", normalized(without_phone))
    if explicit:
        address = explicit.group(1).strip(" ,،.\n")
    elif not is_question and not re.search(r"\b(?:اريد|احجز|فستان|سوت|قميص|وزن|قياس)\b", clean) and (location_marker or province):
        address = re.sub(r"^(?:اني من|انا من|من|[أا]?ثبت[\s،,.]+)\s*", "", without_phone).strip()
        address = re.sub(r"^ل(?=(?:ناحي|قضاء|قري|حي)\w*\s)", "", address)
    else:
        address = ""
    if belongs and province and (previous.get('address') or not clean[:belongs.start()].strip()):
        address = ''  # It names the province of the address they already wrote; it does not replace it.
    if province and address and not explicit:
        # Mixed bargaining + contact messages must not print the proposed price
        # or purchase instruction on the courier's address label.
        for alias in (*PROVINCES.get(province, ()), *DISTRICT_PROVINCES.get(province, ())):
            match = re.search(r'(?<!\w)(?:بال|ب)?' + re.escape(alias).replace('ة', '[ةه]') + r'(?!\w)', address)
            if match and re.search(r'اذا|ثبتي|احجزي|تخفيض|خصم|سعر', normalized(address[:match.start()])):
                address = address[match.start():].strip()
                break
    # A province on its own is not a delivery address.
    address_words = re.findall(r"\w+", normalized(address))
    folded_addr = _fold_kurdish_geo(address)
    province_only = any(re.sub(r"^محافظ[ةه]\s+", "", folded_addr).replace('ة', 'ه') == _fold_kurdish_geo(alias).replace('ة', 'ه') for aliases in PROVINCES.values() for alias in aliases)
    numbered_house = bool(re.search(r'(?:رقم\s*(?:ال)?دار|دار|زقاق)\s*\d+', normalized(address)))
    if address and not province_only and not invalid_shipping_address(address) and (len(address_words) >= 2 or numbered_house) and (location_marker or province or len(address_words) >= 3):
        # A landmark sent in the next bubble supplements the established area.
        previous_address = str(previous.get("address") or "").strip()
        if (previous_address and previous.get('province') and not province
                and re.match(r'^(?:جامع[ةه]?|مدرس[ةه]|صيدلي[ةه]|مستشفى|مول|محط[ةه])\s', normalized(address))
                and normalized(address) not in normalized(previous_address)):
            address = 'قرب ' + address
        if (previous_address and not invalid_shipping_address(previous_address) and
                not province and not explicit and re.match(r"^(?:(?:مقابل|قرب|خلف|يم|مجاور|بجانب|بجوار|اقرب\s+نقط[ةه]|نقط[ةه])\s|(?:رقم\s*(?:ال)?دار|دار|زقاق)\s*\d)", normalized(address)) and
                normalized(address) not in normalized(previous_address)):
            address = previous_address + "، " + address
        elif previous_address and normalized(address) in normalized(previous_address) and not explicit:
            address = previous_address  # Repeating an area must not erase its landmark.
        result["address"] = address[:500]
    return result


def is_confirmation(text):
    # Only affirmative words and courtesy fillers; corrections, questions and
    # negations must still invalidate a pending cart, including mixed bursts.
    raw = str(text or "").strip()
    if re.fullmatch(r"(?:👍|👌|✅)[\U0001f3fb-\U0001f3ff\ufe0f\s]*", raw):
        return True
    affirmative = r"(?:ا*ي+|اكيد|نعم|تمام|موافق|موافقة|اوكي|اوك|نكمل|كملي|ثبتي|ا?ثبت|ثبتيه|ثبتوا|اعتمدي|اعتمديه|اعتمدها|زۆر\s+باشە|زور\s+باشه|باشە|باشه|بەڵێ|بەلێ|ئەمە\s*وێت|ئەمەوێت|دەمە\s*وێت|دەمەوێت)"
    filler = r"(?:عيني|حياتي|حبيبتي|حبي|عمري|يمعوده|يمعودة|عفيه|عفية|الطلب|الحجز|هسه|رجاء|شكرا|والله|اكيد|بسرعه|بسرعة|زاد|فدوه|فدوة|بلا زحمه|بلا زحمة|ياريت|يا ريت|عادي|ماشي)"
    lead = r"(?:(?:يلا|يله|يالله)(?:\s+|\s*[,،]\s*))?"
    return bool(re.fullmatch(lead + affirmative + r"(?:\s+(?:" + affirmative + "|" + filler + r"))*[.!،\s]*",
                             normalized(text).strip()))


def accepts_inspection_offer(text):
    clean = normalized(text).strip()
    return bool(re.match(r'^(?:اي|نعم|تمام)(?!\w)', clean)
                and re.search(r'افحص|اقيس|اجرب|استلمه|استلمها|المندوب', clean)
                and not re.search(r'[؟?]|بدل|غير|خصم|مجاني|باجر|(?<!\w)(?:لا|مو|لو|او)(?!\w)|ما\s*اريد', clean))


def delivery_fee_inquiry(text):
    """A question about a single piece's shipping is not a condition of purchase."""
    clean = normalized(text)
    if not (re.search(r'توصيل|شحن', clean) and re.search(r'مجاني|بلاش|اجور|رسوم|شكد|كم', clean)):
        return False
    if re.search(r'بشرط|(?<!\w)شرط(?!\w)|فقط|احجز|حجز|ثبت|اشتري|اطلب|اخذ|اريد|رفض|ارجع|رجع|ما\s*عجب|استلام', clean):
        return False
    return bool(re.search(r'حتى\s*اذا|(?<!\w)(?:هل|يعني)(?!\w)|'
                          r'(?<!\w)اذا\s*(?:بس\s*)?(?:قطع[هة]|وحد[هة]|1)(?!\w)', clean))


def delivered_total_inquiry(text):
    """Checking item + shipping arithmetic is a question, not a lower-price demand."""
    clean = normalized(text)
    if (not re.search(r'توصيل|شحن', clean)
            or re.search(r'بشرط|(?<!\w)شرط(?!\w)|فقط|لازم|خصم|تخفيض|مجاني|بلاش|'
                         r'خلي|تحسب|تنزل|تنقص|اقل|ارخص|ثبتي|ثبتلي|احجزي|احجزلي|'
                         r'باجر|باچر|غدا|اليوم|يلحق|لا\s*تحجز|ما\s*ادفع|غير\s*هذا', clean)):
        return False
    if (re.search(r'شكد|كم|بشكد|المجموع|الحساب', clean)
            and re.search(r'قطعتين|ثنين|اثنين|[2-9]\s*(?:قطع|مع|ويا|ويه)|(?:مع|ويا|ويه)\s*(?:التوصيل|الشحن)', clean)):
        return True
    # Require the shipping-inclusive result after shipping, plus a clarification
    # cue. "إذا السعر 10 ثبتي" and arrival conditions keep their existing guards.
    return bool(re.search(r'يعني|المجموع|كلتو|قلت[وي]|تكول|تقول|'
                          r'اذا\s+(?:اطلب|اخذ|اشتري)\s+(?:قطع[ةه]|وحد[ةه]|قطعتين|\d+\s*قطع)', clean)
                and (re.search(r'(?:توصيل|شحن).{0,35}(?:ح\s*)?(?:يصير|تصير|يطلع|تطلع|يكون)\s*'
                               r'(?:ب\s*)?\d+(?:[,.٬]\d+)*', clean)
                     or re.search(r'المجموع.{0,45}(?:يصير|يطلع|هو|نفسه|هم)\s*\d+', clean)))


def unresolved_purchase_terms(text):
    """Do not treat price questions or conditional terms as purchase consent.

    An unconditional instruction can still ask about documented inspection at
    delivery. This guard targets unresolved payment/shipping conditions rather
    than blocking every question mark or every occurrence of "if".
    """
    clean = normalized(text)
    # Hypothetical delivery questions describe the published estimate. A real
    # deadline/demand remains unresolved and must never be promised by a model.
    if (re.search(r'اذا\s+(?:اطلب|احجز)',clean)
            and re.search(r'شوكت|متى|يمتى|شكد|شگد|كم|[؟?]',clean)
            and re.search(r'يوصل|توصل|توصيل',clean)
            and not re.search(r'بشرط|لازم|ضروري|مضمون|تضمن|ما\s*اريد|ماريد|ما\s*اطلب|ما\s*احجز|باجر|باچر|غدا|اليوم',clean)):
        return 'unanswered_price_or_shipping'
    # Inspection/return at the courier is the published policy, not a demand
    # for a discount or free shipping on a kept purchase.
    if (re.search(r'ارجع|يرجع|ترجع|رجع|فحص|افحص', clean)
            and not re.search(r'خصم|تخفيض|تحسب|تخلي|بشرط.{0,20}(?:سعر|يوصل|يلحق)', clean)):
        return ''
    if re.search(r'(?:شكد|بشكد|كم).{0,30}واص[للاتين]+', clean) and not re.search(r'خصم|تخفيض|بشرط|مجاني|بلاش', clean):
        return 'unanswered_price_or_shipping'
    if delivery_fee_inquiry(text) or delivered_total_inquiry(text):
        return 'unanswered_price_or_shipping'
    if re.search(
            r'(?:شكد|كم|بشكد|بيش|شنو).{0,22}(?:سعر|المجموع|توصيل|تحسب|يطلع|حساب)|'
            r'(?:سعر|توصيل|المجموع).{0,16}(?:شكد|كم|بيش)|'
            r'(?:شكد|بشكد|بيش)(?:\s+(?:هذا|هاي|هذ|الموديل|الحجز|حساب))?\s*[؟?]', clean):
        return 'unanswered_price_or_shipping'
    if re.search(
            r'(?<!\w)(?:اذا|لو|بشرط|شرط)(?!\w)[^.!؟?\n]{0,65}'
            r'(?:توصيل|سعر|مجاني|خصم|تخفيض|تحسب|يوصل|يلحق|اليوم|باجر|غدا|ساعه|ساعة|يومين|اسبوع)', clean):
        return 'conditional_purchase_terms'
    if re.search(r'(?<!\w)(?:اذا|لو)(?!\w)\s*(?:ب|على\s*)?\s*\d+(?:\s*(?:الف|الاف))?\s*(?:ثبتي|ثبت|احجزي|احجز|اطلب|حجزي)',clean):
        return 'conditional_purchase_terms'
    return ''


def unresolved_condition(history, text=''):
    """Unanswered conditions persist; a quoted refusal ends price haggling.

    Ending a negotiation is not purchase consent. The checkout caller still
    requires the customer's next unconditional purchase/contact action.
    Arrival promises never establish that an arrival condition was fulfilled.
    """
    pending = None
    entries = list(history or [])
    incoming = [row.get('text') or row.get('content') or '' for row in entries
                if row.get('direction') == 'incoming' or row.get('role') == 'user']
    if text and (not incoming or incoming[-1] != text):
        entries.append({'direction': 'incoming', 'text': text})
    for row in entries:
        entry = row.get('text') or row.get('content') or ''
        clean = normalized(entry)
        if row.get('direction') == 'outgoing' or row.get('role') == 'assistant':
            if pending and pending['kind'] in {'price', 'free_delivery'}:
                priced = bool(re.search(r'سعر|توصيل', clean) and re.search(r'\d', clean))
                declined = re.search(r'ما\s*(?:عدنا|عندنا|نكدر|اكدر|اگدر).{0,25}(?:تخفيض|خصم|ننزل|انزل|مجاني)|'
                                     r'(?:هذا|السعر)\s+(?:السعر\s+)?النهائي|ما\s*نكدر\s*ننزل\s*اكثر', clean)
                confirmed_free_offer = (pending['kind'] == 'free_delivery'
                                        and 'التوصيل مجاني بهذا العرض' in clean)
                if priced and (declined or confirmed_free_offer):
                    pending = None
            continue
        if not (row.get('direction') == 'incoming' or row.get('role') == 'user'):
            continue
        if re.search(r'بدون\s*(?:اي\s*)?شرط|الغ[يى]\s*الشرط|مو\s*شرط|'
                     r'(?:عادي|موافق[هة]?|ما\s*عندي\s*مانع).{0,30}(?:المد[هة]|يومين|ثلاث|التوصيل|السعر|موعد)|'
                     r'(?:المد[هة]|السعر|الموعد).{0,20}(?:عادي|موافق|يناسبني)', clean):
            pending = None
        elif unresolved_purchase_terms(entry) == 'conditional_purchase_terms':
            kind = ('arrival' if re.search(r'يوصل|يلحق|(?<!\w)(?:باچر|باجر|غدا|اليوم|ساع[هة]|يومين|اسبوع)(?!\w)', clean)
                    else 'free_delivery' if re.search(r'توصيل.{0,18}مجاني|مجاني.{0,18}توصيل', clean)
                    else 'price')
            pending = {'kind': kind, 'text': str(entry)}
        elif re.fullmatch(r'(?:لا\s*شكرا\s*)?(?:ما\s*اريد|ماريد|بطلت)(?:\s*(?:احجز|اطلب|اشتري|هسه|شكرا))*[ .!،]*', clean):
            pending = None
    return pending


_LATE_WORD = r'(?:طلبي|الطلب|طلبيتي|طلبيه|الطلبي[هة]|حجزي|لهسه|هسه|لحد|بعده|شو|ليش|اذا|اذه|بالموعد|بالوقت)'


def mask_mosul(clean):
    """Name the province where «موصل» is the city, so it never reads as "ما وصل"."""
    clean = re.sub(r'(?<!\w)(?:و|ف)?(?:ال|لل|بال|عال|ل|ب)موصل(?!\w)', 'نينوى', clean)
    late = re.search(_LATE_WORD + r'\s+موصل(?!\w)|(?<!\w)موصل\s+' + _LATE_WORD + r'(?!\w)', clean)
    if late and not re.search(r'توصيل|توصلون|توصلو|محافظ|شكد|سعر|بكم', clean):
        return clean
    return re.sub(r'(?<!\w)موصل(?!\w)', 'نينوى', clean)


def is_existing_order_followup(text):
    clean = mask_mosul(normalized(text))
    if (re.search(r'(?:كيف(?:ي[هة])?|شلون|طريق[هة])\s+(?:الطلب|الحجز|اطلب|احجز)',clean)
            and not re.search(r'طلبت|طلبي(?:تي|ه)?(?!\w)|وصيت|حجزت|حاجز[هة]|موصي[هة]|ما\s*وصل|مو\s*وصل|تاخر|تأخر|صارلي',clean)):
        return False  # "كيفية الطلب ... مكانكم وين" describes a new purchase.
    if re.search(r'(?:شوكت|يمتى|يمته|متى|وين).{0,35}(?:طلبي|طلبيه|طلبية|الطلب|حجزي)|(?:طلبي|الطلب|طلبية|طلبيه|حجزي).{0,35}(?:شوكت|يمتى|يمته|متى|يوصل)', clean) and not re.search(r'اذا|لو احجز|لو اطلب|اريد احجز|اريد اطلب', clean):
        return True
    if (not re.search(r'اذا|لو\s+(?:احجز|اطلب)|اريد\s+(?:احجز|اطلب)', clean)
            and re.search(r'(?:حاجزه|حاجزة|موصيه|موصية|وصيت|حجزت).{0,80}'
                          r'(?:شوكت|يمتى|يمته|متى).{0,20}(?:يوصل|توصل)', clean, re.S)):
        return True
    return bool(re.search(
        r"(?:طلبي|الطلب|طلب|حاجزه|حاجزة|موصيه|موصية|مصيه|مصية|وصيت|حجزت|فستان).{0,65}(?:ماوصل|ما وصل|ماوصني|ما وصني|موصل|مو وصل|مايوصل|ما يوصل|مايوصني|ما يوصني|وين|تاخر|سبوع|ايام)"
        r"|(?:وين|شو ماوصل|شو ما وصل|شو ماوصني|شو ما وصني).{0,20}(?:طلبي|الطلب|طلب|فستان)"
        r"|(?:صارلي|صار الي|صارله|صار له).{0,35}(?:حاجزه|حاجزة|موصيه|وصيت|حجزت|(?:\d+|يومين|ثلاث|اربع|خمس)\s*ايام)",
        clean, re.S,
    ))


def unsupported_order_action(reply):
    text = normalized(reply)
    return bool(re.search(
        r"(?:لغيت|الغيت|الغينا|لغينا|عدلت|عدلنا|غيرت|غيرنا|حذفت|حذفنا|شلت|شلنا|ضفت|ضفنا|اضفت|اضفنا|ثبتنالج|ثبتنا|سجلنالج|سجلنا|بلغت|بلغنا|كتبت|كتبنا).{0,50}(?:قميص|فستان|سوت|قطعة|طلب|حجز|مندوب|ملاحظة|استعجال|قياس|عنوان|رقم|لون|كمية)|(?:تم).{0,12}(?:الغاء|تعديل|تغيير|تثبيت|اضافة|حذف|تسجيل)|(?:الطلب|الحجز)\s*(?:صار|اصبح)|(?:اثبتلج|اثبتلك|نثبت|احجزلج|احجزلك).{0,55}[؟?]",
        text, re.S,
    ))


def ambiguous_measurement(value):
    clean = normalized(value)
    # Owner accepts adjacent numeric sizes as a range, not two unresolved choices.
    if re.fullmatch(r'\d{2}\s*[-،,/]\s*\d{2}', clean):
        return False
    return bool(re.search(r"\b(?:او|لو)\b|واذا|[/–-]", clean))


def measurement_history_error(items, messages):
    """An unresolved customer size alternative cannot be settled by model output."""
    kinds = ("فستان", "سوت", "قميص", "عباء", "تنورة")
    for item in items:
        if item.get("size_type") == "weight":
            continue
        name = normalized(item.get("product_name"))
        kind = next((k for k in kinds if k in name), "")
        unresolved = False
        for message in messages:
            for line in normalized(message).splitlines():
                numbers = re.findall(r"(?<!\d)\d{2,3}(?!\d)", line)
                if not numbers or re.search(r"وزن|وزني|كيلو|كغم|طول|سعر|الف|[؟?]", line):
                    continue
                mentioned_kinds = [k for k in kinds if k in line]
                if mentioned_kinds and kind not in mentioned_kinds:
                    continue
                if not mentioned_kinds and len(items) > 1:
                    continue
                if "قياس" in line or mentioned_kinds:
                    unresolved = len(numbers) > 1 and ambiguous_measurement(line)
        if unresolved:
            return f"ذكرتِ أكثر من قياس لـ{item.get('product_name') or 'القطعة'}؛ أي قياس نعتمد قبل تثبيت الطلب؟"
    return ""


def child_cart_error(items, messages, catalog):
    """An explicit purchase for two ages cannot silently become one piece."""
    try:
        from .conversation_quality import child_ages, child_age
    except ImportError:
        from conversation_quality import child_ages, child_age
    ids = {str(item.get('product_id') or '') for item in items}
    if len(ids) != 1:
        return ''  # Different-model allocation needs its own source evidence.
    product = next((p for p in catalog if str(p.get('product_id')) in ids), {})
    if not product_variants.size_data(product.get('sizes'))['years']:
        return ''
    wanted = []
    for message in messages:
        clean = normalized(message)
        if re.search(r'(?:بس|فقط)\s*(?:قطعه|قطعة|وحده|واحد[ةه]?|عمر)', clean):
            wanted = []
        ages = child_ages(clean)
        correction = product_variants.child_age_correction(clean)
        if correction and correction[1] in wanted:
            # Replace the rejected child's age; the other children retain their
            # allocation. Never compare the final cart with a superseded age.
            wanted = [correction[0] if age == correction[1] else age for age in wanted]
            continue
        if len(ages) > 1 and re.search(r'اريد|اخذ|احتاج|قطعتين|ثنين|توام', clean) and not re.search(r'[؟?]|\b(?:لو|او)\b', clean):
            wanted = ages
    if not wanted:
        return ''
    supplied = []
    for item in items:
        age = child_age('عمر ' + str(item.get('size') or ''))
        supplied.extend([age] * int(item.get('quantity') or 1))
    for age in wanted:
        if age not in supplied:
            return 'اختيارات الأعمار محفوظة؛ باقي نحدد قطعة مستقلة لكل عمر قبل تثبيت الطلب.'
        supplied.remove(age)
    return ''


def chosen_color_error(items, history, catalog):
    """A model may not substitute a different color for a single-model cart."""
    ids={str(i.get('product_id') or '') for i in items if isinstance(i,dict)}
    if len(ids)!=1:return ''
    try:
        from . import sales_context,sales_playbook
    except ImportError:
        import sales_context,sales_playbook
    # Shipping details can contain color words ("الحي الأخضر"). A contact-only
    # message is not a garment selection and cannot replace the chosen color.
    choices=[]
    for item in history:
        text=item.get('text') or ''
        if (item.get('direction')=='incoming' and contact_fields(text)
                and not re.search(r'اريد|اخذ|قياس|عمر|قطعة|قطعه|لون|ثبت|حجزي',normalized(text))
                and not product_variants.color_replacement(text)):
            continue
        choices.append(item)
    selected=sales_playbook.customer_selection(sales_context.advance({},choices))
    wanted=selected['colors'] or ([selected['color']] if selected['color'] else [])
    if not wanted:return ''
    product=next((p for p in catalog if str(p.get('product_id')) in ids),{})
    offered=product_variants.colors(product.get('colors'))
    actual=product_variants.colors(' '.join(str(i.get('color') or '') for i in items))
    same=lambda a,b:a==b or {a,b}=={'أزرق','أزرق ملكي'}
    if any(not any(same(c,o) for o in offered) for c in wanted):
        return 'اللون المطلوب مو متوفر، الموجود '+ ' و'.join(offered)+'. يا لون نعتمد؟'
    if actual and any(not any(same(c,a) for a in actual) for c in wanted):
        return 'باقي نحدد لون كل قطعة مثل اختيارج حتى أثبت الطلب.'
    return ''


def optional_order_weight(item, product):
    """A chosen garment size does not require an exact body-weight value.

    Keep imprecise customer evidence in conversation memory, not the numeric
    weight column sent to fulfillment. Weight-based orders remain strict.
    """
    value = normalized(item.get('weight')).strip()
    if (item.get('size_type') != 'weight' and item.get('size')
            and not product_variants.order_choice_error(product, 'size', str(item['size']))
            and not re.fullmatch(r'\d{1,3}(?:\.\d{1,2})?', value)):
        return ''
    return value


def order_line_error(raw_items, catalog, *, review_color=False):
    """Reject an invalid line instead of silently dropping it from a purchase."""
    by_id = {str(p.get("product_id")): p for p in catalog}
    if not isinstance(raw_items, list) or not raw_items or len(raw_items) > 20:
        return "حددي القطع المطلوبة أولاً حتى أثبت الطلب."
    for item in raw_items:
        if not isinstance(item, dict):
            return "تفاصيل إحدى القطع غير واضحة؛ نحتاج نحددها قبل التثبيت."
        product = by_id.get(str(item.get("product_id") or ""))
        if not product:
            return "نحتاج نحدد الموديل من منتجات هذا المتجر قبل التثبيت."
        supplied_name = normalized(item.get("product_name"))
        if supplied_name and supplied_name != normalized(product.get("product_name")):
            return "اسم الموديل لا يطابق المنتج الحالي؛ نحتاج نتأكد من القطعة قبل التثبيت."
        label = product.get("product_name") or "القطعة"
        if str(product.get("status", "active")) != "active":
            return f"{label} غير متاح للحجز حالياً."
        try:
            quantity = int(str(item.get("quantity", 1)).translate(DIGITS))
        except (ValueError, TypeError):
            quantity = 0
        if not 1 <= quantity <= 20:
            return f"نحتاج كمية صحيحة من {label} قبل التثبيت."
        weight = (normalized(item.get('weight') or item.get('size')).strip() if item.get('size_type') == 'weight'
                  else optional_order_weight(item, product))
        if weight and (not re.fullmatch(r'\d{1,3}(?:\.\d{1,2})?', weight) or float(weight) <= 0):
            return f'حتى نسجل {label} بصورة صحيحة، شكد الوزن بالكيلو برقم واحد؟ النطاق وحده ما يكفي لتسجيل الطلب.'
        if item.get('size_type') == 'weight' and not weight:
            if product_variants.owner_adult_labels(product):
                return f'باقي نحدد قياس {label} بشكل واضح حتى أثبت الطلب.'
            return f'باقي الوزن بالكيلو برقم واحد لـ{label} حتى نكمل تسجيل الطلب.'
        bounds=product_variants.weight_only_ranges(product)
        if bounds and weight and not any(low<=float(weight)<=high for low,high in bounds):
            return f'الوزن المذكور مو ضمن مجال {label}؛ نحتاج نراجع الاختيار قبل التثبيت.'
        for key, field, name in (("color", "colors", "لون"), ("size", "sizes", "قياس")):
            value = str(item.get(key) or "").strip()
            if key == 'size' and item.get('size_type') == 'weight':
                value = product_variants.canonical_weight_size(product, value, weight)
            if key == "color" and not value and review_color:
                continue
            if product.get(field) and (not value or ambiguous_measurement(value)):
                return f"باقي نحدد {name} {label} بشكل واضح حتى أثبت الطلب."
            problem=product_variants.order_choice_error(product,key,value)
            if problem:
                return f'{label}: {problem}.'
    return ""
