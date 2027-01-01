"""Parse catalog choices independently of prose used to guide staff."""
import re
try:
    from .customer_copy import normalized
except ImportError:
    from customer_copy import normalized

COLORS = {
    'أسود': ('اسود', 'اسودا', 'black'), 'أبيض': ('ابيض', 'white', 'اوف وايت', 'اوفوايت', 'off white'),
    'أحمر': ('احمر', 'red'), 'أزرق ملكي': ('ازرق ملكي', 'ملكي'),
    'أزرق': ('ازرق', 'blue'), 'سماوي': ('سماوي', 'سماي', 'سمائي'),
    'وردي': ('وردي', 'pink'), 'بيج': ('بيج', 'بيجي', 'beige'),
    'زيتي': ('زيتي', 'زيتوني'), 'بنفسجي': ('بنفسجي', 'purple'),
    'أخضر': ('اخضر', 'اخظر', 'green'), 'فستقي': ('فستقي', 'pistachio'), 'جوزي': ('جوزي', 'بني', 'brown'),
    'رصاصي': ('رصاصي', 'رصاص', 'رمادي', 'gray', 'grey'), 'نيلي': ('نيلي', 'كحلي', 'navy'),
    'كريمي': ('كريمي', 'كريم', 'cream'), 'ماروني': ('ماروني', 'maroon'),
    'تركوازي': ('تركوازي', 'تركواز', 'turquoise'), 'أصفر': ('اصفر', 'yellow'),
    'خردلي': ('خردلي', 'mustard'),
    'برتقالي': ('برتقالي', 'orange'), 'ذهبي': ('ذهبي', 'gold'),
    'فضي': ('فضي', 'silver'), 'خمري': ('خمري', 'عنابي'),
}
# «الخضرا», «الخضراء», «الخضره»: how shoppers name the colour of a قمصلة or بدلة.
FEMININE = {'أسود': 'سود', 'أبيض': 'بيض', 'أحمر': 'حمر', 'أزرق': 'زرق', 'أخضر': 'خضر', 'أصفر': 'صفر'}
ALIASES = {alias: color for color, aliases in COLORS.items() for alias in aliases}
ALIASES.update({stem + end: color for color, stem in FEMININE.items()
                for end in ('ا', 'اء') + (() if stem == 'بيض' else ('ه', 'ة'))})
# «كرمة بني سعيد» and «حي الخضراء» are addresses.
_PLACE = ''.join(f'(?<!{word} )' for word in ('الانوار', 'الدار', 'العماره', 'العمارة', 'عماره', 'عمارة', 'البنايه', 'البناية', 'بنايه', 'بناية', 'المجمع', 'مجمع', 'الجامع', 'جامع', 'قرب', 'حي', 'منطقه', 'منطقة', 'شارع', 'قريه', 'قرية', 'كرمه', 'كرمة', 'ناحيه', 'ناحية', 'عشيره', 'عشيرة'))
# «بيجي الشارع العام قرب المحطة» is the town in صلاح الدين.
_BAIJI = r'(?!\s+(?:ال)?(?:حي|شارع|قرب|مقابل|محط[هة]|منطق[هة]|قضاء|مركز|خلف|مصفى|صلاح)(?!\w))'
_TRIBE = r'(?!\s+(?:سعيد|سعد|مسلم|هاشم|تميم|ركاب|اسد|خيكان|حسن|مالك|لام|زيد|حجيم|عارض|خالد|كعب|ويس|زيج|طرف)(?!\w))'
COLOR_RE = re.compile(_PLACE + r'(?<!\w)(?:و?ال|و?لل|و?ل|و)?(' + '|'.join(re.escape(x) + {'بني': _TRIBE, 'بيجي': _BAIJI}.get(x, '') for x in sorted(ALIASES,key=len,reverse=True)) + r')(?!\w)', re.I)
SIZE_RE = re.compile(r'(?<!\w)(?:[2-6]xl|xxxl|xxl|xl|xs|s|m|l)(?!\w)',re.I)
FREE_SIZE_RE = re.compile(r'(?<!\w)(?:فري\s*سايز|free\s*size|قياس\s*موحد|مقاس\s*موحد)(?!\w)', re.I)
RANGE_RE = re.compile(r'(\d{1,3})\s*(?:(?:كيلو(?:\s*[غج]رام)?|كغم|كجم|kg)\s*)?(?:الي|[-–—]|لحد)\s*(\d{1,3})')
WIDTH_REQUEST_PATTERN = (r'(?<!\w)(?:و?ال)?عرض(?:ه|ها)(?!\w)|'
                        r'(?<!بعد )(?<!قبل )(?<!ضمن )(?<!سعر )(?<!\w)و?العرض\s+(?:شكد|كم|اشكد)(?!\w)(?!\s+سعر)|'
                        r'عرض\s+(?:القطعة|الصدر|الورك|الخصر|الكتف)|'
                        r'عرض.{0,25}(?<!\w)(?:سم|سانتي|سنتيمتر)(?!\w)|تحت الابط|محيط الصدر')


ADULT_LABELS = ('S', 'M', 'L', 'XL', 'XXL', '3XL', '4XL', '5XL')


def normalize_size_words(value):
    text = str(value or '').translate(str.maketrans('٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹', '01234567890123456789'))
    text = re.sub(r'(?<!\w)([2-6])\s*x(?:l)?(?!\w)',
                  lambda match: 'XXL' if match[1] == '2' else match[1] + 'XL', text, flags=re.I)
    text = re.sub(r'(?<!\w)(x{2,6})l(?!\w)',
                  lambda match: 'XXL' if len(match[1]) == 2 else f'{len(match[1])}XL', text, flags=re.I)
    for pattern, label in (
        (r'(?<!\w)(?:[2٢]\s*اكس(?:ات)?(?:\s+لارج)?|اكسين(?:\s+لارج)?|اكس\s+اكس(?:\s+لارج)?|(?:دبل|دوبل|دابل|تو)\s*اكس(?:ات)?(?:\s+لارج)?)(?!\w)', 'XXL'),
        (r'(?<!\w)(?:[3٣]|ثلاث[ةه]?)\s*اكس(?:ات)?(?:\s+لارج)?(?!\w)', '3XL'),
        (r'(?<!\w)(?:[4٤]|اربع[ةه]?)\s*اكس(?:ات)?(?:\s+لارج)?(?!\w)', '4XL'),
        (r'(?<!\w)(?:[5٥]|خمس[ةه]?)\s*اكس(?:ات)?(?:\s+لارج)?(?!\w)', '5XL'),
        (r'(?<!\w)(?:[6٦]|ست[ةه]?)\s*اكس(?:ات)?(?:\s+لارج)?(?!\w)', '6XL'),
        (r'(?<!\w)(?:[1١]\s*اكس(?:\s+لارج)?|اكس\s*لا(?:ر)?ج|لكس\s*لا(?:ر)?ج|اكسترا لارج)(?!\w)', 'XL')):
        pattern = pattern.replace(r'(?<!\w)', r'(?<!\w)(?:و)?(?:(?:بال|ال)\s*)?', 1)
        pattern = pattern.replace('اكس', '[اأإ]كس')
        text = re.sub(pattern, label, text, flags=re.I)
    return re.sub(r'(?<!\w)(?:بال|ال)?(?:لا?رج|large)(?!\w)', 'L', text, flags=re.I)


def size_choice_text(value):
    """Keep the new label in an explicit correction, without guessing alternatives."""
    text = normalized(normalize_size_words(value))
    accepted = re.fullmatch(r'(\d{2})\s+(?:هاي|هذه)\s*(?:هي|هيا)', text.strip())
    if accepted:
        return 'قياس ' + accepted[1]
    if re.search(r'[؟?]|(?<!\w)(?:اذا|لو|او)(?!\w)', text):
        return text
    atom = r'(?:[2-6]xl|xxl|xl|xs|[sml]|\d{2})(?!\w)'
    label = r'(?:(?:ال)?(?:قياس|مقاس|سايز)\s*)?'
    # "46 بدل 44" and "قياس 46 مو 44" explicitly reject the second label.
    pattern = r'(?<!\w)' + label + '(' + atom + r')\s+(?:بدل|مو|وليس)\s+' + label + atom
    matches = list(re.finditer(pattern, text, re.I))
    if len(matches) == 1:
        hit = matches[0]
        return text[:hit.start()] + 'قياس ' + hit[1] + text[hit.end():]
    # "غيري قياس 44 إلى 46" explicitly chooses the second label.
    pattern = r'(?:غيري|بدلي|عدلي)\s+' + label + atom + r'\s+(?:الي|لـ?|الى)\s*(' + atom + ')'
    matches = list(re.finditer(pattern, text, re.I))
    if len(matches) == 1:
        hit = matches[0]
        return text[:hit.start()] + 'قياس ' + hit[1] + text[hit.end():]
    return text


def shared_age_unit(text):
    """Give each child in "11 و10 سنة" or "واحد 6 واللخ 9" the unit written once."""
    year = r'(?:سنوات|سنين|سن[هة])'
    # "عمر 7-8 سنوات" is one child between two sizes; the larger one is the safe fit.
    text = re.sub(r'(?<![\d.])(\d{1,2})\s*[-–—]\s*(\d{1,2})\s*(?=' + year + r'(?!\w))',
                  lambda hit: hit[2] + ' ' if int(hit[2]) - int(hit[1]) == 1 else hit[0], text)
    bare = re.fullmatch(r'\s*(\d{1,2})\s*و\s*(نص|نصف)[\s.،!]*', text)
    if bare and 1 <= int(bare[1]) <= 16:
        return f'{bare[1]} سنوات و{bare[2]}'

    def both(hit):
        before = text[max(0, hit.start() - 14):hit.start()]
        if (not (1 <= int(hit[1]) <= 16 and 1 <= int(hit[2]) <= 16)
                or re.search(r'(?:وزن\w*|سعر\w*|عدد|رقم|موديل|قطع[هة]?|قياس\w*|ب|[-–—/.]|الي|لحد|من)\s*$', before)):
            return hit[0]
        return f'{hit[1]} سنوات و {hit[2]} {hit[3]}'
    text = re.sub(r'(?<![\d.])(\d{1,2})\s*و\s*(\d{1,2})\s*(' + year + r')(?!\w)', both, text)

    def pair(hit):
        if not (1 <= int(hit[1]) <= 16 and 1 <= int(hit[2]) <= 16):
            return hit[0]
        return f'عمر {hit[1]} سنوات وعمر {hit[2]} سنوات'
    return re.sub(r'(?<!\w)واحد[هة]?\s+(\d{1,2})\s*و\s*(?:ال)?(?:لخ|لاخ|اخر|ثاني)[هة]?\s+(\d{1,2})(?![\d.])'
                  r'(?!\s*(?:الف|الاف|كيلو|كغم|شهر|اشهر|قطع|سن))', pair, text)


def normalize_age_words(value):
    """Written numbers need an age unit; prices and unrelated counts stay intact."""
    # "٧ـ٨" uses the Arabic stretch mark as a dash; dropping it would read 78.
    text = normalized(re.sub(r'(?<=\d)\s*ـ+\s*(?=\d)', '-', str(value or ''))).replace('ە', 'ه')
    # «لعمر (٩) سنه»: the brackets hid the number and left «سنه», one year.
    text = re.sub(r'\(\s*(\d{1,2})\s*\)', r' \1 ', text)
    # «العمر 14الوزن50الطول130» is written without spaces.
    text = re.sub(r'(\d)(?=(?:ال)?(?:وزن|طول|عمر)(?!\w*(?:ي|ك)\w))', r'\1 ', text)
    # «٤سنواات»: a doubled letter hid the unit and the age with it.
    text = re.sub(r'س+ن+و+ا+ت+(?!\w)', 'سنوات', text)
    text = re.sub(r'س+ن+(?:ة+|ه+)(?!\w)', 'سنه', text) if re.search(r'سن(?:ةة|هه)|سنن|سسن', text) else text
    # «٣» «٧» «سنه» «سنه» sent as four messages: each number owns one unit.
    def pair_units(hit):
        numbers, units = hit[1].split(), hit[2].split()
        if len(numbers) != len(units):
            return hit[0]
        return '\n'.join(f'{number} {unit}' for number, unit in zip(numbers, units)) + '\n'
    text = re.sub(r'(?m)((?:^[ \t]*\d{1,2}[ \t]*\n){2,4})((?:^[ \t]*(?:سن[هة]|سنوات|سنين)[ \t]*(?:\n|\Z)){2,4})',
                  pair_units, text)
    # «ثالث.سنوات» / «ثالث سنين» is «ثلاث» misspelt; «الثالث» stays the third child.
    text = re.sub(r'(?<!\w)ثالث[\s.]*(?=(?:سنوات|سنين)(?!\w))', 'ثلاث ', text)
    # «لم يبق من الشتاء إلى شهرين»: how long the winter lasts, not a child of two months.
    text = re.sub(r'((?<!\w)[وب]?(?:ال)?(?:شتاء?|صيف|موسم|برد)(?!\w)(?:(?!عمر)[^\n\d]){0,20}?)(?<!\w)(?:\d{1,2}\s*)?(?:شهرين|شهر|اشهر|شهور)(?!\w)',
                  r'\1', text)
    # «لولد عشر السنوات»: the article moved from the number to the unit.
    text = re.sub(r'(?<!\w)((?:ال)?(?:ثلاث|اربع|خمس|ست|سبع|ثمان[يى]?|تسع|عشر)[هة]?|\d{1,2})\s+ال(سنوات|سنين)(?!\w)', r'\1 \2', text)
    # «كمل التلث سنين», «ال3 سنين»: three, misspelt or with the article stuck to the digit.
    text = re.sub(r'(?<!\w)(ال)?(?:تلث|تلاث|ثلث)\s+(?=(?:سنوات|سنين)(?!\w))', 'ثلاث ', text)
    text = re.sub(r'(?<!\w)ال(\d{1,2})\s*(?=(?:سنوات|سنين|سن[هة])(?!\w))', r'\1 ', text)
    # «توه كمل ال3»: a child has just turned three; «كمل ال3 قطع» is not an age.
    text = re.sub(r'(?m)(?<!\w)((?:توه|توها|هسه)\s+(?:م?كمل\w*|صار\w*|دخل\w*)|م?كمل(?:ت|[هة])?)\s+'
                  r'((?:ال)?)(\d{1,2})(?=[ \t.،!]*$)',
                  lambda hit: f'{hit[1]} {hit[3]} سنوات' if 1 <= int(hit[3]) <= 16 and (hit[2] or hit[1].startswith('تو'))
                  else hit[0], text)
    text = shared_age_unit(text)
    # Normalize common Iraqi/Kurdish year typos right after a digit (e.g. "٤سوات", "٣سنوان", "13 ساڵ", "٣سال", "4 سنە")
    # and compacted ranges like "7ال8 سنه" so they NEVER mis-parse as bare "سنه" (= 1 year)!
    text = re.sub(r'(\d{1,2}(?:\.\d+)?)\s*(?:سوات|سنوان|ينوات|شنوات|سنرات|سنولت|سنواو|سنوت|شنوت|سين|ساڵ|سال)(?!\w)', r'\1 سنوات', text)
    text = re.sub(r'(\d{1,2})\s*ال\s*(\d{1,2})\s*(?=سنوات|سن[هة]|سنين)', r'\1 الي \2 ', text)
    # «يدخل ل7 سنه»: the joined preposition hid the number and left a bare "سنه" (= 1 year).
    text = re.sub(r'(?<!\w)([لب])(?=\d{1,2}(?:\.\d+)?\s*(?:سنوات|سن[هة]|سنين|اشهر|شهور|شهر)(?!\w))', r'\1 ', text)
    # «عمره 6 سنه وبين 7 سنه» is one child between two sizes, not two children.
    year = r'\s*(?:سنوات|سن[هة]|سنين)'
    for between in (rf'(\d{{1,2}})(?:{year})?\s*و\s*بين\s*(?:ال)?(\d{{1,2}})', rf'بين\s*(?:ال)?(\d{{1,2}})(?:{year})?\s*و\s*(?:ال)?(\d{{1,2}})'):
        text = re.sub(rf'(?<!\w)(عمر(?:ه|ها)\s*){between}(?={year})',
                      lambda hit: f'{hit[1]}{hit[2]} الي {hit[3]}' if int(hit[3]) == int(hit[2]) + 1 else hit[0], text)
    # «سنه 11شهر» without «و» is one child of a year and eleven months, never eleven years.
    text = re.sub(r'(?<!\w)((?:\d{1,2}[ \t]*)?(?:سن[هة]|سنتين|سنوات|سنين))[ \t]+(\d|1[01])[ \t]*(اشهر|شهور|شهر)(?!\w|[ \t]*\d)',
                  r'\1 و\2 \3', text)
    # Iraqi declarations also put the unit first: "سنه 3، سنه 5".
    # Do not let the standalone word "سنة" become a separate one-year child.
    def unit_first(hit):
        if not hit[1] and re.search(r'\d[ \t]*\Z', text[:hit.start()]):
            return hit[0]  # In "3 سنوات 5 سنوات", the unit belongs to the 3.
        return hit[1] + hit[3] + ' ' + hit[2]
    text = re.sub(r'(?<!\w)(و?)(سن[هة]|سنوات|سنين|اشهر|شهور|شهر)\s*(\d{1,2}(?:\.\d+)?)(?![\d.])',
                  unit_first, text)
    text = re.sub(r'([لب]?عمر(?:ه|ها)?\s*\d{1,2}(?:\.\d+)?)(?![\d.])\s*و\s*(نص|نصف|ربع)(?!\w)',
                  r'\1 سنوات و\2', text)
    # "عندي طفلين، الأول 3 ونص والثاني 5" and "واحد 5 ونص
    # والثاني 6 سنوات" refer to ages, not an unlabeled clothing size or price.
    age_context = bool(re.search(r'طفلين|طفلتين|اولادي|بناتي|عمر|سنوات|سنين|سن[هة]', text))
    if age_context and not re.search(r'الف|دينار|سعر|مجموع|اشهر|شهور|شهر', text):
        def ordinal_age(hit):
            tail = text[hit.end():]
            if re.match(r'\s*(?:سنوات|سنين|سن[هة]|اشهر|شهور|شهر|الف|دينار)', tail):
                return hit[0]
            return hit[1] + ' عمر ' + hit[2] + ' سنوات' + ((' و' + hit[3]) if hit[3] else '')
        text = re.sub(r'(?<!\w)(و?(?:الاول[ىي]?|الثاني[هة]?|واحد[هة]?|وحد[هة]))\s+(\d{1,2}(?:\.\d+)?)(?![\d.])'
                      r'(?:\s*و\s*(نص|نصف))?', ordinal_age, text)
    words = {'ثلاث': 3, 'ثلاثه': 3, 'اربع': 4, 'اربعه': 4, 'خمس': 5, 'خمسه': 5,
             'ست': 6, 'سته': 6, 'سبع': 7, 'سبعه': 7, 'ثمان': 8, 'ثماني': 8,
             'ثمانيه': 8, 'ثمنيه': 8, 'ثمن': 8, 'تسع': 9, 'تسعه': 9, 'عشر': 10, 'عشره': 10}
    # «عمر ثنعش»: the spoken teens are never anything but a number.
    teens = {11: r'(?:ا?ح|ا|ه)?دعشر?', 12: r'ا?(?:ثن|طن|تن|ثنا|ثني)\s?عشر?', 13: r'(?:ث|ت)ل(?:اث|ث)?[هة]?[طت]?\s?عشر?',
             14: r'ا?ربع[هة]?[طت]?\s?عشر?', 15: r'خمس[هة]?[طت]?\s?عشر?', 16: r'س[هة]?ت?[هة]?[طت]?\s?عشر?'}
    unit = r'(?=\s*(?:سنوات|سنين|سن[هة])(?!\w))'
    for number, spoken in teens.items():
        text = re.sub(r'(?<!\w)' + spoken + unit, str(number), text)
        text = re.sub(r'(?<!\w)([لب]?عمر(?:ه|ها)?\s+)' + spoken + r'(?!\w)', r'\g<1>' + str(number) + ' سنوات', text)
    words.update({word[:-1] + 'ة': number for word, number in list(words.items()) if word.endswith('ه')})
    text = re.sub(r'(?<!\w)(عمر(?:ه|ها)?\s+)(' + '|'.join(sorted(words, key=len, reverse=True)) +
                  r')(?=\s*(?:[،,.!?؟]|$|اقصد|قصدي))',
                  lambda m: m[1] + str(words[m[2]]) + ' سنوات', text)
    text = re.sub(r'((?:قياس|عمر(?:ه|ها)?)\s+)ال(سنتين|سنتان|سن[هة]|شهرين|شهر)(?!\w)',r'\1\2',text)
    text = re.sub(r'(?<!\w)(و?)(?:ال)?(' + '|'.join(sorted(words, key=len, reverse=True)) +
                  r')(?=\s*(?:سنوات|سنين|سن[هة]|اشهر|شهور|شهر)(?!\w))',
                  lambda hit: hit[1] + str(words[hit[2]]), text)
    # In a correction the rejected value often omits its repeated unit:
    # "أربع سنوات مو ثلاث، والثانية ست سنوات". Resolve only that local
    # rejection, never arbitrary unlabelled numbers elsewhere in the message.
    old_number=r'(?:\d{1,2}|'+'|'.join(sorted(words,key=len,reverse=True))+')'
    text=re.sub(r'(\d{1,2}\s+(سنوات|سنين|سن[هة]|اشهر|شهور|شهر)\s+(?:مو|بدل|وليس)\s+)('
                +old_number+r')(?=\s*(?:[،,.!?؟]|$|و(?=\w)|الثاني|الثانية))',
                lambda h:h[1]+str(words.get(h[3],h[3]))+' '+h[2],text)
    return text


def age_choice_text(value):
    """Remove only a rejected age, retaining every other child's declaration."""
    text = normalize_age_words(value)
    # «مو هسه، جعب شهر»: they pay at the month's end; nobody is one month old.
    text = re.sub(r'(?<!\w)(?:ب|ل)?(?:جعب|كعب|نهاي[هة]|اخر|راس|هذا)\s*(?:ال)?شهر(?!\w)', ' ', text)
    # «١٣ عمره»: the number written before the word, alone on its line.
    text = re.sub(r'(?m)^([ \t]*(?:هو|هي)?[ \t]*)(\d{1,2})[ \t]+عمر(?:ه|ها|ة)[ \t]*$', r'\1عمره \2', text)
    future = re.search(r'(?:بعدل[هة]|باقيل[هة]|بعد)\s*(شهرين|شهر|\d{1,2}\s*(?:اشهر|شهور|شهر))'
                       r'\s*(?:يلا\s*)?يصير\s*((?:\d{1,2}\s*(?:سنوات|سن[هة]|سنين)|سن[هة]|سنتين)'
                       r'(?:\s*و\s*(?:نص|نصف|ربع|\d{1,2}\s*(?:اشهر|شهر)|شهرين))?)', text)
    if future:
        duration, target = child_age(future[1]), child_age(future[2])
        if duration is not None and target is not None and 0 < target - duration < 18:
            text = text[:future.start()] + 'عمر ' + normalized(age_text(target - duration)) + text[future.end():]
    if re.search(r'[؟?]|(?<!\w)(?:اذا|لو|او)(?!\w)', text):
        return text
    atom = r'(?:\d{1,2}(?:\.\d+)?\s*(?:سنوات|سنين|سن[هة]|اشهر|شهور|شهر)|سنتين|سنتان|سن[هة])'
    # Explicit requested garment size overriding child's actual age
    # e.g. "ابني عمره 3 أريد قياس 4" or "عمرهن 3 بس قياس 3 سنوات يجي زغير عليهن أريد عمر 4"
    wanted_atom = r'(?:\d{1,2}(?:\.\d+)?\s*(?:سنوات|سنين|سن[هة]|اشهر|شهور|شهر)|سنتين|سنتان|سن[هة]|\d{1,2}(?:\.\d+)?)'
    def _override_size(m):
        raw_w = m.group(1).strip()
        if re.fullmatch(r'\d{1,2}(?:\.\d+)?', raw_w):
            return 'عمر ' + raw_w + ' سنوات'
        return 'عمر ' + raw_w
    text = re.sub(
        r'(?<!\w)(?:(?:ابن[يى]|بنت[يى]|ولد[يى]|طفل[يى]|اطفال[يى]|بنات[يى])?\s*)?'
        r'عمر(?:ه|ها|هم|هن)?\s*' + wanted_atom
        + r'[^.\n؟?]{0,65}?(?:اريد|نريد|خلي(?:ه|ها|لي)?|دز(?:ي|يلي|لي)?|احجز(?:ي|يلي|لي)?|ثبت(?:ي|يلي|لي)?|اطلب|ناخذ|اخذ)\s+'
        r'(?:(?:ال)?قياس|(?:ال)?مقاس|(?:ال)?سايز|عمر)\s*(' + wanted_atom + r')(?!\w)',
        _override_size,
        text,
    )
    text = re.sub(r'(?<!\w)عمر(?:ه|ها)?\s*' + atom + r'[\s،,.]+(?:اقصد|قصدي)\s+عمر(?:ه|ها)?\s*('
                  + atom + r')(?!\w)', lambda m: 'عمر ' + m[1], text)
    return re.sub(r'(?<!\w)(?:عمر(?:ه|ها)?\s*)?(' + atom + r')\s+(?:بدل|مو|وليس)\s*(?:عمر(?:ه|ها)?\s*)?' + atom + r'(?!\w)',
                  lambda hit: 'عمر ' + hit[1], text)


def child_age_correction(value):
    text = normalize_age_words(value)
    if age_choice_text(text) == text:
        return None
    atom = r'(?:\d{1,2}(?:\.\d+)?\s*(?:سنوات|سنين|سن[هة]|اشهر|شهور|شهر)|سنتين|سنتان|سن[هة])'
    hit = re.search('(' + atom + r')\s+(?:بدل|مو|وليس)\s*(?:عمر(?:ه|ها)?\s*)?(' + atom + ')', text)
    return (child_age(hit[1]), child_age(hit[2])) if hit else None


def chosen_child_size(value):
    text = normalized(value)
    if not re.search(r'سن[هة]|سنتين|سنوات|سنين|شهر|اشهر|اعوام', text):
        return ''
    if not re.search(r'قياس|(?:صور\w*\s+)?مال\s*(?:ال)?(?:سنتين|سن[هة]|\d)', text):
        return ''
    text = normalize_age_words(value)
    text = re.sub(r'مال\s*(?:ال)?(?=سنتين|سن[هة]|\d)', 'قياس ', text)
    ages = child_ages(text)
    return age_text(ages[0]) if len(ages) == 1 else ''


def is_free_size_product(product):
    return bool(FREE_SIZE_RE.search(normalized((product or {}).get('sizes'))))


def owner_adult_labels(product):
    """Store-owner stock declaration; never a universal weight conversion."""
    try:
        from . import catalog_profile
    except ImportError:
        import catalog_profile
    if catalog_profile.shoe(product) or (product or {}).get('audience') in {'boys', 'girls', 'children'} or (product or {}).get('size_system') == 'none':
        return ()
    text = normalized(' '.join(str((product or {}).get(k) or '') for k in ('product_name', 'category', 'sizes')))
    if re.search(r'اطفال|طفل|بناتي|ولادي|سنوات|سنين|سن[ةه]|شهر', text):
        return ()
    sizes = size_data((product or {}).get('sizes'))
    if sizes['labels']:
        return ()  # An explicit variant inventory takes precedence over store defaults.
    adult_chart = bool(sizes['weights'] or any(lo >= 30 for lo, hi in sizes['ranges']))
    return ADULT_LABELS if 'نسائي' in text or adult_chart else ()


def garment_labels(product):
    """Product labels, including the owner's adult labels for legacy cards."""
    product = product or {}
    labels = size_data(product.get('sizes'))['labels']
    return tuple(labels) or (owner_adult_labels(product) if product.get('size_system') in (None, '', 'legacy')
                             and not is_free_size_product(product) else ())


def colors(value):
    return list(dict.fromkeys(ALIASES[m[1]] for m in COLOR_RE.finditer(color_text(value))))


def color_text(value):
    return re.sub(r'(?<!\w)ما\s+روني(?!\w)', 'ماروني', normalized(value))


def single_color(value):
    """Accept one explicit color label, never free-form recognition prose."""
    match = COLOR_RE.fullmatch(normalized(value).strip())
    return ALIASES[match[1]] if match else ''


def nearby_color(wanted, available):
    """Suggest an explicitly named alternative; never normalize it into a choice."""
    groups = (('خمري','ماروني','أحمر'),('سماوي','تركوازي','أزرق'),('زيتي','فستقي','أخضر'),
              ('كريمي','بيج','أبيض'),('رصاصي','فضي'))
    if wanted in available:
        return ''
    return next((color for group in groups if wanted in group for color in group if color in available),'')


def chosen_colors(value):
    """A positive color list is a choice; alternatives and availability questions are not."""
    text = normalized(value)
    if re.search(r'[؟?]|(?<!\w)(?:لو|او|بين)(?!\w)|/|متوفر|موجود|اكو|شنو|يا لون', text):
        return []
    return requested(text)['colors']


def color_replacement(value):
    """Read an explicit replacement or one specific replacement question, never infer one."""
    text = normalized(value).strip(' .!؟?')
    text = re.sub(r'[.،,\n]\s*(?:(?:ثبتي|احجزي) (?:وحدة|وحده|قطعة)|الثانية (?:تبقى|تبقي) نفس ما اتفقنا)[.! ]*$', '', text)
    text = re.split(r'[.\n]', text)[-1].strip(' .!؟?')
    text = re.sub(r'^لا لحظة[،, ]+|^لا لحظه[،, ]+', '', text)
    text = re.sub(r'\s+بالقطعة (?:الاولى|الاولي) بس$', '', text)
    hits = list(COLOR_RE.finditer(text))
    if len(hits) != 2 or not re.fullmatch(r'\s*بدل\s*', text[hits[0].end():hits[1].start()]):
        return None
    if not re.fullmatch(r'(?:تحبين|تحبون|تحب|تريدين|تريدون|تريد|خلي|خليها|خليلي|بدلي|اريد)\s*', text[:hits[0].start()]):
        return None
    if text[hits[1].end():].strip():
        return None
    return ALIASES[hits[0][1]], ALIASES[hits[1][1]]


def child_age(value):
    """Read the whole age expression; years and months belong to the same child."""
    text = age_choice_text(value)
    if re.search(r'\d+\s*(?:سنوات|سنه|سنة|سنين|اشهر|شهر|شهور)?\s*(?:الي|لحد|[-–—])\s*\d+', text):
        return None
    if re.search(r'سن[هة]\s*(?:الي|لحد)\s*سنتين', text):
        return None
    years = re.compile(r'(?<!\w)(?:(\d+(?:\.\d+)?)\s*(?:سنوات|سن[هة]|سنين|اعوام|عام)|'
                       r'(سنتين|سنتان|عامين|سن[هة]))(?=\W|$|و)')
    months = re.compile(r'(?<!\w)(?:(\d+)\s*(?:اشهر|شهر|شهور)|(شهرين|شهر))(?!\w)')

    def read(fragment, explicit=False):
        match = years.match(fragment) if explicit else years.search(fragment)
        if match:
            age = float(match[1]) if match[1] else (2 if match[2] in {'سنتين', 'سنتان', 'عامين'} else 1)
            extra = re.match(r'\s*(?:و\s*(?:(\d+)\s*(?:اشهر|شهر|شهور)|(شهرين|شهر))|(?:و|او)\s*(نصف|نص|ربع))(?!\w)',
                             fragment[match.end():])
            if extra:
                age += (int(extra[1]) / 12 if extra[1] else
                        (2 if extra[2] == 'شهرين' else 1) / 12 if extra[2] else
                        .25 if extra[3] == 'ربع' else .5)
            return age
        match = months.match(fragment) if explicit else months.search(fragment)
        if match:
            return (int(match[1]) if match[1] else 2 if match[2] == 'شهرين' else 1) / 12
        match = re.match(r'\d+(?:\.\d+)?(?![\d\w])', fragment) if explicit else None
        return float(match[0]) if match else None

    explicit = re.search(r'عمر(?:ه|ها)?\s*', text)
    if explicit:
        age = read(text[explicit.end():].lstrip(), explicit=True)
        if age is not None:
            return age
    return read(text)


def age_text(value):
    """Customer-facing ages use years and months, never fractional-year decimals."""
    try:
        total_months = round(float(value) * 12)
    except (ValueError, TypeError, OverflowError):
        return ''
    if total_months < 1:
        return 'أقل من شهر'
    years, months = divmod(total_months, 12)
    parts = []
    if years:
        parts.append('سنة' if years == 1 else 'سنتين' if years == 2 else
                     f'{years} سنوات' if years <= 10 else f'{years} سنة')
    if months:
        parts.append('شهر' if months == 1 else 'شهرين' if months == 2 else
                     f'{months} أشهر' if months <= 10 else f'{months} شهر')
    return ' و'.join(parts)


def child_age_mentions(value):
    """Keep year-and-month expressions together, including in multi-child turns."""
    text = age_choice_text(value)
    unit = r'(?:سنوات|سنين|سن[هة]|اعوام|عام|اشهر|شهور|شهر)'
    text = re.sub(r'\d+\s*(?:' + unit + r')?\s*(?:الي|لحد|[-–—])\s*\d+\s*' + unit, '', text)
    text = re.sub(r'سن[هة]\s*(?:الي|لحد)\s*سنتين', '', text)
    amount = r'(?:\d{1,2}(?:\.\d+)?\s*' + unit + r'|سنتين|سنتان|عامين|سن[هة]|شهرين|شهر)'
    extra = r'(?:\s*و\s*(?:\d+\s*(?:اشهر|شهور|شهر)|شهرين|شهر|نصف|نص|ربع))?'
    expression = r'(?:(?:(?:ال|[لب])?عمر(?:ه|ها)?\s*)?' + amount + extra + r'|(?:ال|[لب])?عمر(?:ه|ها)?\s*\d{1,2}(?:\.\d+)?)'
    # «عمر 7 وعندي عمر 9 وعندي 11»: a bare number joined to a stated age is one more child.
    chain = re.compile(r'(عمر(?:ه|ها)?\s*\d{1,2}(?:\s*(?:سنوات|سن[هة]))?\s*و\s*(?:عندي\s*)?)(1[0-7]|[1-9])(?=\s*(?:[.،,؟?\n]|$|و\s*(?:عندي|\d)))')
    while True:
        joined = chain.sub(r'\1عمر \2', text, count=1)
        if joined == text:
            break
        text = joined
    ages = []
    for hit in re.finditer(r'(?<!\w)(?:و)?' + expression + r'(?=\W|$|و)', text):
        age = child_age(hit[0][1:] if hit[0].startswith('و') else hit[0])
        if age is not None:
            ages.append(age)
    return ages


def child_ages(value):
    """Distinct requested ages; quantity-bearing callers can retain mentions."""
    return list(dict.fromkeys(child_age_mentions(value)))


def age_wording(value):
    """Normalize fractional year labels without touching prices or kilogram weights."""
    text = re.sub(r'(?<![\w.])(\d+\.\d+)\s*(?:سنوات|سنة|سنه|سنين)(?!\w)',
                  lambda match: age_text(match[1]), str(value or ''))
    return re.sub(r'((?:عمر(?:ه|ها)?|بعمر|قياس(?:ه|ها)?)\s+)([12])\s+سنوات(?!\w)',
                  lambda match: match[1] + age_text(match[2]), text)


def year_size(value):
    """A selected year label; an age in months is never garment size N years."""
    text = normalized(value).strip()
    if re.fullmatch(r'(?:قياس|مقاس|عمر)?\s*\d+(?:\s*(?:سنوات|سنه|سنة|سنين|عام|اعوام))?', text):
        return int(re.search(r'\d+', text)[0])
    return 2 if text in {'سنتين', 'سنتان'} else None


def requested_age(product, question):
    data = _product_sizes(product)
    if not data['years'] or data['known']:
        return None
    age = child_age(question)
    if age is not None:
        return age
    sizes = requested(question)['sizes']
    return year_size(sizes[0]) if len(sizes) == 1 else None


def child_build(text):
    """Use the customer's body description, never fabric softness or a name."""
    text = normalized(text)
    if re.search(r'قماش|خامه|خامة|ملمس|فستان|موديل|ملابس|حبيب|عيني', text) and not re.search(r'جسم|بنيتي|بنتي|ابني|ولدي|طفل|عمر', text):
        return ''
    hits = []
    for kind, pattern in [('large', r'خشن[هة]?|ممتل[يئ][هة]?|متين[هة]?|سمين[هة]?'),
                          ('slim', r'ناعم[هة]?|نحيف[هة]?|ضعيف[هة]?')]:
        for match in re.finditer(r'(?<!\w)(?:و)?(?:' + pattern + r')(?!\w)', text):
            before = text[max(0, match.start()-30):match.start()]
            if re.search(r'قماش|خام[هة]|ملمس|فستان|موديل|ملابس', before) and not re.search(r'جسم|بنتي|ابني|ولدي|طفل', before):
                continue
            if not re.search(r'(?:مو|ما|غير|ليس|لا)\s*(?:كلش\s*)?$', text[max(0, match.start()-16):match.start()]):
                hits.append(kind)
    return hits[0] if len(set(hits)) == 1 else ''


def boundary_fit(product, age):
    """Owner-approved nearby fits for the 3-year and 7-year endpoints only."""
    years = _product_sizes(product)['years']
    if not years or age is None or any(lo <= age <= hi for lo, hi in years):
        return None
    low, high = min(lo for lo, hi in years), max(hi for lo, hi in years)
    if low == 3 and age == 2:
        return {'size': 3, 'build': 'large', 'condition': 'جسمه خشن شوي'}
    if high == 7 and age == 8:
        return {'size': 7, 'build': 'slim', 'condition': 'جسمه ناعم'}
    return None


def _product_sizes(product):
    try:
        from . import customer_copy
    except ImportError:
        import customer_copy
    return size_data(customer_copy.fact(product.get('sizes'), 'sizes'))


def listed_ages(text):
    """Read warehouse age lists ("7 سنوات، 8 سنوات، 10 سنوات") without filling the gaps."""
    year, month = r'(?:سنوات|سن[هة]|سنين)', r'(?:اشهر|شهور|شهر)'
    # "من 7 سنوات الى 10 سنوات" is one range whose unit was written twice.
    for unit in (year, month):
        text = re.sub(r'(\d{1,3})\s*' + unit + r'\s*(الي|لحد|[-–—])\s*(\d{1,3}\s*' + unit + ')', r'\1 \2 \3', text)
    item = r'(?:\d{1,3}\s*(?:' + year + '|' + month + r')|سنتين|سنتان|سن[هة])'
    entry = r'(?:\d{1,3}\s*(?:الي|لحد|[-–—])\s*)?' + item
    if (not re.fullmatch(r'\s*' + entry + r'(?:\s*[،,/]\s*' + entry + r')*\s*\.?\s*', text)
            or all(RANGE_RE.search(part) for part in re.split(r'[،,/]', text))):
        return text, []
    spans = []
    for part in re.findall(entry, text):
        numbers = [int(n) for n in re.findall(r'\d+', part)] or [2 if 'سنت' in part else 1]
        scale = 1 if re.search(month, part) else 12
        spans.append((numbers[0] * scale, numbers[-1] * scale))
    rows = []
    for low, high in sorted(set(spans)):
        # Neighbouring sizes leave no real gap: 7 then 8 years, or 6 then 12 months.
        near = 12 if rows and low % 12 == 0 and rows[-1][1] % 12 == 0 else 6
        if rows and low - rows[-1][1] <= near:
            rows[-1][1] = max(rows[-1][1], high)
        else:
            rows.append([low, high])
    return text, [tuple(n // 12 if n % 12 == 0 else n / 12 for n in row) for row in rows]


def size_data(value):
    text=normalized(normalize_size_words(value))
    # Written year endpoints carry an age unit even when the other end is numeric.
    text=re.sub(r'(?<!\w)(سن[هة]|سنتين|سنتان)\s*(?:الي|لحد|[-–—])\s*'
                r'(\d{1,2}|سنتين|سنتان)(?:\s*(?:سنوات|سن[هة]|سنين|اعوام|عام))?(?!\w)'
                r'(?!\s*(?:اشهر|شهر|شهور|كيلو|كغم|كغ))',
                lambda m: ('2' if m[1] in {'سنتين','سنتان'} else '1')+' الي '+
                          ('2' if m[2] in {'سنتين','سنتان'} else m[2])+' سنوات',text)
    ranges, years, weights = [], [], []
    text, years = listed_ages(text)
    spans=[]
    for match in RANGE_RE.finditer(text):
        lo,hi=int(match[1]),int(match[2])
        if lo>hi:
            continue
        if years and any(low <= lo and hi <= high for low, high in years):
            continue  # Already read from the written age list.
        before=text[max(0,match.start()-60):match.start()]
        inside=text[match.start():match.end()]
        after=text[match.end():match.end()+15]
        explicit=bool(re.search(r'(?:قياس(?:ات)?|مقاس(?:ات)?)\s*(?:هذا المنتج\s*)?(?:من\s*)?$',before))
        if re.match(r'\s*(?:سن[ةه]|سنوات|اعوام|عام)',after):
            years.append((lo,hi))
        elif re.match(r'\s*(?:اشهر|شهر|شهور)', after):
            years.append((lo / 12, hi / 12))
        elif not explicit and (re.search(r'كيلو|كغم|كجم|kg', inside) or re.search(r'وزن\s*(?:من\s*)?$',before)
                               or re.match(r'\s*(?:كيلو|كغم|كغ|كجم|kg)',after)):
            weights.append((lo,hi))
        elif explicit or (lo>=10 and hi<=80 and not re.search(r'وزن|كيلو|سنوات',text)):
            ranges.append((lo,hi))
        spans.append(match.span())
    labels=list(dict.fromkeys([m[0].upper() for m in SIZE_RE.finditer(text)]+
        re.findall(r'(?<!\d)\d{2}\.5(?!\d)',text)))
    numbers=[]
    if re.fullmatch(r'[\d\s،,./–—\-]+',text):
        numbers=[int(n) for n in re.findall(r'\d+',re.sub(r'\d{2}\.5','',text))
                 if 10<=int(n)<=80]
    return {'ranges':ranges,'numbers':numbers,'labels':labels,'years':years,'weights':weights,
            'known':bool(ranges or numbers or labels)}


def display(value,field):
    if field=='colors':
        return '، '.join(colors(value))
    data=size_data(value)
    result=[f'{lo} إلى {hi}' for lo,hi in data['ranges']]
    result += [str(n) for n in data['numbers'] if not any(lo<=n<=hi for lo,hi in data['ranges'])]
    result += data['labels']
    if result:
        return '، '.join(dict.fromkeys(result))
    if data['years']:
        # This canonical form is also used by fact sanitization and parsed again.
        # Keep numbers explicit here; natural year/month labels belong in replies.
        return '، '.join((age_text(lo) if float(lo).is_integer() else f'{round(lo * 12)} ' + ('أشهر' if lo * 12 <= 10 else 'شهر')) if lo == hi else f'{int(lo)} إلى {int(hi)} سنوات' if float(lo).is_integer() and float(hi).is_integer()
                         else f'{round(lo * 12)} إلى {round(hi * 12)} أشهر' for lo,hi in data['years'])
    if data['weights']:
        return 'يناسب تقريباً وزن ' + '، '.join(f'{lo} إلى {hi} كيلو' for lo,hi in data['weights'])
    return ''


def weight_only_ranges(product):
    data=_product_sizes(product or {})
    return data['weights'] if not any(data[k] for k in ('ranges','numbers','years','labels')) else []


def canonical_weight_size(product, size, weight):
    """A catalog weight band is guidance; the declared kg value is the order unit."""
    bounds = weight_only_ranges(product)
    value = normalized(weight).strip()
    if not bounds or not re.fullmatch(r'\d{1,3}(?:\.\d{1,2})?', value):
        return size
    if not any(lo <= float(value) <= hi for lo, hi in bounds):
        return size
    supplied = size_data(size)
    if supplied['weights'] and supplied['weights'] == bounds:
        return value
    return size


_WEIGHT_TENS={'خمسين':50,'ستين':60,'سبعين':70,'ثمانين':80,'تسعين':90}
_WEIGHT_UNITS={'واحد':1,'واحده':1,'واحدة':1,'اثنين':2,'اثنان':2,'ثنين':2,
               'ثلاث':3,'ثلاثه':3,'ثلاثة':3,'اربع':4,'اربعه':4,'اربعة':4,
               'خمس':5,'خمسه':5,'خمسة':5,'ست':6,'سته':6,'ستة':6,
               'سبع':7,'سبعه':7,'سبعة':7,'ثمان':8,'ثمانيه':8,'ثمانية':8,
               'تسع':9,'تسعه':9,'تسعة':9}


def _written_weight_values(text):
    """Parse common Iraqi written kilogram values only inside weight answers."""
    tens='|'.join(_WEIGHT_TENS)
    units='|'.join(_WEIGHT_UNITS)
    values=[]
    occupied=[]
    for match in re.finditer(rf'(?<!\w)({units})\s*و\s*({tens})(?!\w)',text):
        values.append(_WEIGHT_UNITS[match[1]]+_WEIGHT_TENS[match[2]])
        occupied.append(match.span())
    for match in re.finditer(rf'(?<!\w)({tens})(?:\s*و\s*({units}))?(?!\w)',text):
        if any(start<=match.start()<end for start,end in occupied):continue
        values.append(_WEIGHT_TENS[match[1]]+(_WEIGHT_UNITS.get(match[2],0) if match[2] else 0))
    for match in re.finditer(r'(?<!\w)(ميه|مية|مئه|مئة)(?:\s*و\s*(عشره|عشرة|عشرون|عشرين))?(?!\w)',text):
        values.append(100+(20 if match[2] in {'عشرون','عشرين'} else 10 if match[2] else 0))
    return list(dict.fromkeys(values))


def weight_answer(value, question=''):
    """Return a declared kilogram value, or an explicit unresolved answer."""
    text=normalized(value).strip()
    written=_written_weight_values(text)
    explicit=bool(re.search(r'وزن(?:ي|ه|ها)?\s*[:=]?\s*\d|\d\s*(?:كيلو|كغم|كغ)',text)
                  or written and re.search(r'وزن|كيلو|كغم|كغ',text))
    bare=bool(re.fullmatch(r'\d{1,3}(?:[.,]\d{1,2})?',text) and
              re.search(r'وزن|كيلو|كغم',normalized(question)) and
              not re.search(r'عمر|عدد|كمية|قطعة',normalized(question)))
    if not explicit and not bare:return None
    if re.search(r'\d\s*(?:لو|او|/|الي|لحد|[-–—])\s*\d',text):
        return {'value':None,'ambiguous':True}
    if written:
        if len(written)!=1 or re.search(r'(?<!\w)(?:لو|او)(?!\w)',text):
            return {'value':None,'ambiguous':True}
        return {'value':str(written[0]),'ambiguous':False}
    hits=(re.findall(r'وزن(?:ي|ه|ها)?\s*[:=]?\s*(\d{1,3}(?:[.,]\d{1,2})?)(?!\d)',text)
          or re.findall(r'(?<!\d)(\d{1,3}(?:[.,]\d{1,2})?)\s*(?:كيلو|كغم|كغ)',text)
          or ([text] if bare else []))
    values=list(dict.fromkeys(hit.replace(',','.') for hit in hits))
    if len(values)!=1 or not 1<=float(values[0])<=300:return {'value':None,'ambiguous':True}
    return {'value':values[0],'ambiguous':False}


def quantity_number(value):
    text=normalized(value).strip(' .،!')
    words={'قطعة':1,'قطعه':1,'واحدة':1,'واحده':1,'واحد':1,'وحدة':1,'وحده':1,
           'قطعتين':2,'اثنين':2,'ثنين':2,'ثنتين':2,'ثلاث':3,'ثلاثة':3}
    if text in words:return words[text]
    hit=re.fullmatch(r'(?:عدد\s*)?(\d{1,2})(?:\s*قطع[ةه]?)?',text)
    return int(hit[1]) if hit and 1<=int(hit[1])<=20 else None


def color_quantities(value):
    text=re.sub(r'(?<=[\u0600-\u06ff])(?=\d)|(?<=\d)(?=[\u0600-\u06ff])',' ',normalized(value))
    hits=list(COLOR_RE.finditer(text));result={}
    requested_colors=requested(text)['colors']
    quantity=r'قطعتين|اثنين|ثنين|ثنتين|قطع[ةه]\s*واحد[ةه]?|قطع[ةه]|واحد[ةه]?|وحد[ةه]|\d{1,2}'
    for index,hit in enumerate(hits):
        color=ALIASES[hit[1]]
        if color not in requested_colors:continue
        tail=text[hit.end():hits[index+1].start() if index+1<len(hits) else len(text)]
        after=re.match(r'\s*(?:عدد\s*)?('+quantity+r')(?!\w)',tail)
        before=text[hits[index-1].end() if index else 0:hit.start()]
        preceding=re.search(r'(قطعتين|ثنتين|اثنين|ثنين|قطع[ةه]\s*واحد[ةه]?|قطع[ةه])\s*$',before)
        token=after[1] if after else preceding[1] if preceding else ''
        if token.startswith(('قطعة واحد','قطعه واحد')):token='واحدة'
        if not token:continue
        unresolved=bool(re.search(r'[؟?]|(?<!\w)(?:لو|او)(?!\w)|ما\s*اريد|ماريد',text))
        result[color]=None if unresolved else quantity_number(token)
    return result


def requested(question):
    text=color_text(size_choice_text(question))
    sizes=list(dict.fromkeys((m[1] or m[2]).upper() for m in re.finditer(
        r'(?:قياس(?:ي|ه|ها)?|مقاس(?:ي|ه|ها)?|سايز)\s*(?:هو\s+|هي\s+)?(\d{1,3}(?:\.5)?|[2-6]xl|xxxl|xxl|xl|xs|s|m|l)(?![\w.])|'
        r'(?:ان[يى]\s+|انا\s+)?البس\s*(\d{2,3}(?:\.5)?|[2-6]xl|xxxl|xxl|xl|xs|s|m|l)(?![\w.])',text)))
    # A narrow stock question supplies a preferred garment size, never consent.
    # Do not read an amount, weight, age or size range as a clothing size.
    stock_size=re.fullmatch(r'(?:متوفر[هة]?|موجود[هة]?|اكو)\s*(\d{2}(?:\.5)?)\s*[؟?!.،]*|'
                           r'(\d{2}(?:\.5)?)\s*(?:متوفر[هة]?|موجود[هة]?|اكو)\s*[؟?!.،]*',text.strip())
    if stock_size:
        sizes=list(dict.fromkeys(sizes+[stock_size[1] or stock_size[2]]))
    sizes = list(dict.fromkeys(sizes + [m[0].upper() for m in SIZE_RE.finditer(text)]))
    if FREE_SIZE_RE.search(text) and 'فري سايز' not in sizes:
        sizes.append('فري سايز')
    choices=[]
    for match in COLOR_RE.finditer(text):
        before=text[max(0,match.start()-22):match.start()]
        if re.search(r'(?:مو|لا|ما)\s*(?:اريد\s*)?(?:اللون\s*)?$',before):
            continue
        # "غير لون الأسود متوفر؟" asks for another color. The imperative
        # "غيري اللون للأسود" still selects black and must not be excluded.
        if re.search(r'(?<!\w)(?:ب?غير|عدا|باستثناء|سوى)\s*(?:(?:ال)?لون\s*)?$', before):
            continue
        after = text[match.end():match.end()+24]
        if re.match(r'\s+(?:ما\s*اريد(?:ه|ها)?|مو\s+مرغوب)(?:\s|[،,.!?؟]|$)', after):
            continue
        color=ALIASES[match[1]]
        if color not in choices:
            choices.append(color)
    return {'sizes':sizes,'colors':choices}


def assess(product,question):
    request=requested(question)
    # Strip staff guidance before parsing to avoid learning facts from examples.
    try:
        from . import customer_copy
    except ImportError:
        import customer_copy
    data=size_data(customer_copy.fact(product.get('sizes'),'sizes'))
    data['labels'] = list(dict.fromkeys(data['labels'] + list(owner_adult_labels(product))))
    data['known'] = data['known'] or bool(data['labels'])
    offered=colors(customer_copy.fact(product.get('colors'),'colors'))
    result=[]
    sizes = request['sizes']
    age = requested_age(product, question)
    ages = child_ages(question) if data['years'] and not data['known'] else []
    if age is not None and (not sizes or re.search(
            r'(?:قياس|مقاس|سايز)\s*\d+\s*(?:اشهر|شهر|شهور)', normalized(question))):
        sizes = [str(int(item)) if float(item).is_integer() else str(item) for item in (ages or [age])]
    for size in sizes:
        supported=None
        age_based = bool(data['years'] and not data['known'])
        numeric_known = bool(data['ranges'] or data['numbers'])
        if size == 'فري سايز' and is_free_size_product(product):
            supported = True
        elif (numeric_known if size.isdigit() else bool(data['labels'])):
            supported=(int(size) in data['numbers'] or any(lo<=int(size)<=hi for lo,hi in data['ranges'])) if size.isdigit() else size in data['labels']
        elif age_based:
            value = float(size) if re.fullmatch(r'\d+(?:\.\d+)?', size) else None
            supported = bool(value is not None and any(lo <= value <= hi for lo, hi in data['years']))
        check = {'field':'size','value':size,'supported':supported}
        if age_based:
            check['age_based'] = True
        result.append(check)
    for color in request['colors']:
        supported=color in offered if offered else None
        if color=='أزرق' and 'أزرق ملكي' in offered:
            supported=True
        result.append({'field':'color','value':color,'supported':supported})
    return result


def is_lookup(question):
    text=normalized(normalize_size_words(question))
    return (any(requested(question).values())
            and bool(re.search(r'متوفر|موجود|اكو|عندكم|عندج|عندك|[؟?]',text))
            and not re.search(r'احجز|ثبت|طلبية|توصيل|فيديو|قماش|خامة|مناسب|وزن|عمر|طول|عرض|غالي|ارخص|ميزاني|خصم|تخفيض',text))


def reply_error(reply,product,question):
    """Reject explicit positive claims about a missing requested variant."""
    text=normalized(reply)
    for check in assess(product,question):
        if check['supported'] is not False:
            continue
        target=((r'(?:قياس|مقاس|عمر)' if check.get('age_based') else r'(?:قياس|مقاس)')+r'\s*'+re.escape(check['value'].lower()) if check['field']=='size'
                else r'(?:اللون\s*)?(?:ال)?'+re.escape(normalized(check['value'])))
        if check.get('age_based') and age_text(check['value']):
            target = '(?:' + target + r'|(?:قياس|مقاس|عمر)\s*' + re.escape(normalized(age_text(check['value']))) + ')'
        for match in re.finditer(target+r'[^.؟?\n،؛]{0,35}(?:متوفر|موجود|عدنا)|(?:متوفر|موجود|عدنا)\s*(?:ب)?'+target,text):
            before=text[max(0,match.start()-10):match.start()]
            if not re.search(r'\b(?:مو|ما|غير|ليس|لا)\b',before+' '+match[0]):
                return 'الخيار المطلوب غير موجود في بيانات هذا الموديل؛ أجب عن القياس أو اللون المطلوب دون تأكيد توفره.'
    return ''


def order_choice_error(product,field,value):
    """Reject only choices that contradict explicit, current catalog options."""
    try:
        from . import customer_copy,catalog_profile
    except ImportError:
        import customer_copy,catalog_profile
    text=normalized(value)
    if field=='color':
        offered=colors(customer_copy.fact(product.get('colors'),'colors'))
        choices=colors(text)
        if offered and (not choices or any(c not in offered and not (c=='أزرق' and 'أزرق ملكي' in offered) for c in choices)):
            return 'اللون '+str(value)+' مو موجود بهالموديل، المتوفر '+ '، '.join(offered)
    else:
        data=size_data(customer_copy.fact(product.get('sizes'),'sizes'))
        if FREE_SIZE_RE.fullmatch(text) and is_free_size_product(product):
            return ''
        if data['years'] and not data['known']:
            age = child_age(value)
            if age is None:
                age = year_size(value)
            try:
                from . import child_fit
            except ImportError:
                import child_fit
            if age is None or not any(lo <= age <= hi for lo, hi in child_fit.expand_years(product, data['years'])):
                return 'قياس '+str(value)+' مو موجود بهالموديل، قياساته '+customer_copy.fact(product.get('sizes'),'sizes')
            return ''
        data['labels'] = list(dict.fromkeys(data['labels'] + list(owner_adult_labels(product))))
        data['known'] = data['known'] or bool(data['labels'])
        requested_range = re.fullmatch(r'(\d{2})\s*[-،,/]\s*(\d{2})', text)
        if requested_range:
            lo, hi = map(int, requested_range.groups())
            valid = lo <= hi and all(n in data['numbers'] or any(a <= n <= b for a, b in data['ranges']) for n in (lo, hi))
            return '' if valid else 'نطاق القياس المطلوب مو موجود بهالموديل'
        if not data['known'] or (text.isdigit() and not (data['ranges'] or data['numbers']) and not catalog_profile.shoe(product)):
            return ''  # Weight/age guidance is not a garment size inventory.
        numeric=re.fullmatch(r'\d{1,3}',text)
        if numeric:
            valid=int(text) in data['numbers'] or any(lo<=int(text)<=hi for lo,hi in data['ranges'])
        else:
            valid=text.upper() in data['labels']
        if not valid:
            return 'قياس '+str(value)+' مو موجود بهالموديل، قياساته '+customer_copy.fact(product.get('sizes'),'sizes')
    return ''
