"""Owner-entered catalog classification used by the editor and recommendations."""
import math
import re

AUDIENCES = {'boys': 'ولادي', 'girls': 'بناتي', 'children': 'أطفال للجنسين',
             'women': 'نسائي', 'men': 'رجالي', 'adults': 'بالغين للجنسين'}
TYPES = {'dresses': 'فستان', 'sets': 'طقم / سوت', 'abaya': 'عباية', 'skirts': 'تنورة',
         'tracksuits': 'تراك', 'dishdasha': 'دشداشة',
         'trousers': 'بنطلون', 'tops': 'قميص / بلوزة', 'outerwear': 'جاكيت / معطف',
         'shoes': 'أحذية', 'bags': 'حقائب', 'accessories': 'إكسسوارات', 'other': 'أخرى'}
SIZE_SYSTEMS = {'legacy': 'المقاسات المحفوظة', 'age': 'عمر الطفل', 'clothing': 'قياس الملابس',
                'weight': 'نطاق وزن تقريبي', 'shoe': 'قياس الحذاء', 'none': 'لا يحتاج قياساً'}
OCCASIONS = {'everyday': 'يومي', 'birthday': 'عيد ميلاد', 'eid': 'العيد',
             'home': 'بيتي', 'outing': 'طلعة / خروج',
             'occasion': 'مناسبات', 'school': 'مدرسة', 'winter': 'شتوي', 'summer': 'صيفي'}
FIELDS = ('reply_category', 'audience', 'product_type', 'product_type_label', 'product_family', 'size_system', 'age_min_months', 'age_max_months',
          'weight_min_kg', 'weight_max_kg', 'occasions', 'recommendation_groups',
          'recommendation_enabled', 'recommendation_priority', 'recommendation_notes')


def custom_type(value):
    return isinstance(value,str) and bool(re.fullmatch(r'cat_[a-f0-9]{32}',value))


def family(product):
    key=(product or {}).get('product_type')
    return key if key in TYPES else (product or {}).get('product_family') or ''


def no_size(product):
    return (product or {}).get('size_system')=='none'


def shoe(product):
    return family(product)=='shoes' or (product or {}).get('size_system')=='shoe'


_QUERY_TYPE_PATTERNS = {
    'shoes': r'حذاء|احذيه|جوتي|قندر|نعال|صندل|\bshoes?\b|sneaker',
    'bags': r'حقيب|حقائب|جنط|شنط|\bbags?\b',
    'tracksuits': r'تراك(?:ات)?|(?<!\w)(?:ال|و)?ترك(?:ات|سوت)(?!\w)|tracksuit',
    'dishdasha': r'دشداش|دشاديش',
    'robes': r'(?<!\w)(?:ال)?روب(?:ات)?(?!\w)',
    'dresses': r'فستان|فساتين|فساتن|فصاطين|\bdress',
    'sets': r'سوت(?:ات)?|طقم|اطقم|بدل[هة]|بدلات|\bsets?\b',
    'skirts': r'تنور|تنانير|\bskirt',
    'trousers': r'بنطل|بنطر|بناط[يل]|شروال|ك[يو]لوت(?:ات)?|كيلووات|كلوت(?:ات)?|\bculottes?\b|\bpants?\b',
    'tops': r'قميص|قمصان|بلوز|\bshirt',
    'abaya': r'عباي|عباء|\babaya',
    'outerwear': r'قمصل[هة]?|قمصال[هة]?|كمصل[هة]?|قماصل|جاكيت|جكت|كوت|معطف|ترانشكوت|\bcoat',
}
_NEGATE_PREFIX_RE = re.compile(
    r'(?<!\w)(?:(?:لا\s*)?(?:ما\s*اريد|ماريد)|مو\s*اريد|مو|بدل|بغير|غير|عدا|باستثناء|بدون|بلا|لا)\s*(?:ال)?$'
)


def _kut_city(text, hit):
    """«كوت الحيدرية قرب…» and «توصيل للكوت» name the city of Kut, not a coat."""
    if hit.group() != 'كوت' or re.match(r'\w', text[hit.end():]):
        return False
    before = text[text.rfind('\n', 0, hit.start()) + 1:hit.start()]
    after = text[hit.end():].split('\n', 1)[0]
    return bool(re.search(r'(?<!\w)(?:لل|بال|اهل\s+ال|محافظ[هة]\s+(?:ال)?|واسط\s*[/،,-]?\s*(?:ال)?|توصيل\s+(?:ل|الى\s+)?(?:ال)?)$', before)
                or re.fullmatch(r'\s*(?:(?:ال)?عنوان\w*\s*[:/]?\s*|واسط\s*[/،,-]?\s*)?(?:ال)?', before)
                and re.search(r'(?<!\w)(?:قرب|حي|شارع|مقابل|يم|محل[هة]|ناحي[هة]|قضاء|قري[هة]|منطق[هة]|مجمع|الحيدري[هة])(?!\w)|[\d٠-٩]{10}', after))


def _negated(text, hit):
    before = text[max(0, hit.start() - 24):hit.start()]
    # «تراك سود ماريده»: the refusal follows the garment and ends the line.
    if re.match(r'(?:\s+(?!و|(?:ال)?لون)\w+){0,2}\s+(?:ما\s*(?:اريد|احب|نريد)|ماريد|ماحب)(?:ه|ها|هم|هن)\s*[.،!]*\s*$',
                text[hit.end():].split('\n', 1)[0]):
        return True
    if not _NEGATE_PREFIX_RE.search(before):
        return False
    # «لا، قماصل بناتي اريد»: the «لا» answers our question; the garment is wanted.
    line = text[text.rfind('\n', 0, hit.start()) + 1:hit.start()]
    after = text[hit.end():].split('\n', 1)[0]
    # «لا القمصله الخضرة وبيضة»: a described item corrects us, it is not a refusal.
    if re.fullmatch(r'\s*لا[\s،,]+ال', line) and re.match(r'\s+ال(?:خضر|بيض|سود|حمر|زرگ|زرق|وردي|رصاصي|بني|جوزي)', after):
        return bool(re.search(r'(?<!\w)(?:ما\s*(?:اريد|احب|نريد)|ماريد|ماحب)', after))
    return not (re.fullmatch(r'\s*لا[\s،,]+(?:ال)?', line) and re.search(r'(?<!ما )(?<!لا )(?<!\w)اريد(?!\w)', after))


def query_types(text):
    text = str(text or '').translate(str.maketrans('أإآةؤ', 'اااهو')).lower()
    hits = []
    for kind, pattern in _QUERY_TYPE_PATTERNS.items():
        for hit in re.finditer(pattern, text):
            if not _kut_city(text, hit) and not _negated(text, hit):
                hits.append((hit.start(), kind))
    hits.sort(key=lambda item: item[0])
    return list(dict.fromkeys(kind for _, kind in hits))


def excluded_types(text):
    """Return garment families explicitly excluded by the customer (e.g. 'غير القماصل', 'ما أريد قماصل')."""
    text = str(text or '').translate(str.maketrans('أإآةؤ', 'اااهو')).lower()
    excluded = []
    for kind, pattern in _QUERY_TYPE_PATTERNS.items():
        for hit in re.finditer(pattern, text):
            if not _kut_city(text, hit) and _negated(text, hit):
                if kind not in excluded:
                    excluded.append(kind)
                break
    return excluded


def query_type(text):
    kinds=query_types(text)
    return kinds[0] if len(kinds)==1 else ''


def effective_family(product):
    explicit=family(product)
    if explicit and explicit!='other':return explicit
    identity=' '.join(str(product.get(k) or '') for k in ('category','product_name','reply_category'))
    # A set may name its components; those are not separate product types.
    if re.match(r'^\s*(?:طقم|سوت|بكج)',identity.strip()):return 'sets'
    inferred=query_type(identity)
    return inferred or explicit


def normalize(product, strict=False):
    result = dict(product)
    def invalid(message):
        if strict:
            raise ValueError(message)
    label = result.get('reply_category') or ''
    if not isinstance(label, str) or len(label.strip()) > 60 or '\n' in label or '\r' in label:
        invalid('اكتب فئة الرد بكلمات قليلة في سطر واحد (60 حرفاً كحد أقصى).')
        label = ''
    result['reply_category'] = label.strip()
    for field, allowed, default in (('audience', AUDIENCES, ''), ('product_type', TYPES, ''),
                                    ('size_system', SIZE_SYSTEMS, 'legacy')):
        value = result.get(field) or default
        if not isinstance(value, str) or (value and value not in allowed and not (field=='product_type' and custom_type(value))):
            invalid('قيمة غير صحيحة لحقل ' + field)
            value = default
        result[field] = value
    for field in ('product_type_label','product_family'):
        value=result.get(field) or ''
        if not isinstance(value,str) or len(value)>60 or '\n' in value or '\r' in value or (field=='product_family' and value and value not in TYPES):
            invalid('بيانات الفئة غير صحيحة.')
            value=''
        result[field]=value.strip()
    if strict and custom_type(result['product_type']) and (not result['product_type_label'] or not result['product_family']):
        invalid('الفئة اليدوية تحتاج اسماً ونوع منتج صحيحين.')
    if strict and shoe(result) and result['size_system'] in {'age','weight','none'}:
        invalid('الأحذية تحتاج قياس الحذاء، وليس العمر أو الوزن.')
    for field in ('occasions', 'recommendation_groups'):
        raw = result.get(field)
        if raw in (None, ''):
            raw = []
        if not isinstance(raw, list) or any(not isinstance(item, str) for item in raw):
            invalid('القوائم يجب أن تحتوي نصوصاً فقط: ' + field)
            raw = []
        values = list(dict.fromkeys(item.strip() for item in raw if item.strip()))
        if len(values) > 20 or any(len(item) > 60 for item in values):
            invalid('الحد 20 مجموعة، و60 حرفاً لكل اسم.')
            values = []
        if field == 'occasions' and any(item not in OCCASIONS for item in values):
            invalid('اختاري مناسبة من القائمة المعتمدة.')
            values = []
        result[field] = values
    enabled = result.get('recommendation_enabled', True)
    if enabled in (None, ''):
        enabled = True
    if type(enabled) is not bool:
        invalid('خيار السماح بالاقتراح يجب أن يكون نعم أو لا.')
        enabled = True
    result['recommendation_enabled'] = enabled
    priority = result.get('recommendation_priority')
    if priority in (None, ''):
        priority = 3
    if type(priority) is not int or not 1 <= priority <= 5:
        invalid('أولوية الاقتراح يجب أن تكون بين 1 و5.')
        priority = 3
    result['recommendation_priority'] = priority
    result['recommendation_notes'] = str(result.get('recommendation_notes') or '').strip()[:1000]
    for field, maximum in (('age_min_months', 216), ('age_max_months', 216),
                            ('weight_min_kg', 400), ('weight_max_kg', 400)):
        value = result.get(field)
        if value in (None, ''):
            result[field] = None
            continue
        try:
            number = float(str(value).translate(str.maketrans('٠١٢٣٤٥٦٧٨٩', '0123456789')))
            if type(value) is bool or not math.isfinite(number) or not 0 <= number <= maximum:
                raise ValueError
            if not number.is_integer():
                raise ValueError
            result[field] = int(number) if number.is_integer() else number
        except (ValueError, TypeError, OverflowError):
            invalid('العمر بالأشهر والوزن بالكيلو يحتاجان أرقاماً صحيحة ضمن النطاق.')
            result[field] = None
    for mode, low, high, unit in (('age', 'age_min_months', 'age_max_months', 'أشهر'),
                                  ('weight', 'weight_min_kg', 'weight_max_kg', 'كيلو')):
        if result['size_system'] != mode:
            continue
        a, b = result[low], result[high]
        if a is None or b is None or a > b or (mode == 'weight' and a <= 0):
            invalid('حددي بداية ونهاية صحيحتين للعمر أو الوزن؛ البداية لا تتجاوز النهاية.')
            continue
        if mode == 'age' and result['audience'] in {'women', 'men', 'adults'}:
            invalid('عمر الطفل لا يستخدم مع جمهور البالغين.')
        if mode == 'weight' and result['audience'] in {'boys', 'girls', 'children'}:
            invalid('استخدمي عمر الطفل أو قياس الملابس للأطفال، وليس الوزن.')
        result['sizes'] = f'{a} إلى {b} {unit}' if mode == 'age' else f'وزن {a} إلى {b} {unit}'
    if result['size_system'] == 'none':
        result['sizes'] = ''
    return result


def compatible_audience(candidate, requested):
    if not requested:
        return not candidate
    return candidate == requested or (requested in {'boys', 'girls'} and candidate == 'children') or (
        requested in {'women', 'men'} and candidate == 'adults')


def query_audience(text):
    text = str(text or '').replace('أ', 'ا').replace('إ', 'ا')
    groups = {'boys': r'ولادي|اولاد|ابني|ولدي|للولد', 'girls': r'بناتي|بنات|بنتي|بنيتي|للبنت',
              'women': r'نسائي|نساي|نسوان|حريمي', 'men': r'رجالي|للرجال'}
    hits = [group for group, pattern in groups.items() if re.search(pattern, text)]
    return hits[0] if len(hits) == 1 else ''


def query_occasions(text):
    text = str(text or '').translate(str.maketrans('أإآة','اااه'))
    patterns = {'birthday': r'عيد ميلاد|ميلاد', 'eid': r'(?<!ميلاد )\bالعيد\b',
                'school': r'مدرس[هة]|دوام', 'winter': r'شتوي|شتاء', 'summer': r'صيفي|صيف',
                'occasion': r'مناسب[هة]|عرس|حفله', 'everyday': r'يومي',
                'home':r'بيتي|بيتيات|للبيت|بالبيت|للمنزل', 'outing':r'طلعه|طلعات|للخروج|خروج|برا البيت'}
    return [key for key, pattern in patterns.items() if any(not re.search(
        r'(?:ما\s*اريد|ماريد|مو|بدل|بغير|بدون|لا)\s*(?:ال)?$',text[max(0,hit.start()-20):hit.start()])
        for hit in re.finditer(pattern,text))]


def discovery_candidates(text, products):
    """Filter suggestions by explicit facts; the direct selected item is untouched."""
    try:
        from . import product_variants, product_albums
    except ImportError:
        import product_variants, product_albums
    audience = query_audience(text)
    requested_type=query_type(text)
    ages = product_variants.child_ages(text)
    sizes = product_variants.requested(text)['sizes']
    occasions = query_occasions(text)
    result = []
    for product in products:
        if product.get('recommendation_enabled') is False or product_albums.stock_state(product) != 'available':
            continue
        if requested_type and effective_family(product)!=requested_type:
            continue
        if audience:
            try:
                from .product_links import _audience
            except ImportError:
                from product_links import _audience
            if not compatible_audience(_audience(product), audience):
                continue
        if ages and not shoe(product) and not no_size(product):
            ranges = product_variants.size_data(str(product.get('sizes') or ''))['years']
            if not ranges or not all(any(lo <= age <= hi for lo, hi in ranges) for age in ages):
                continue
        if sizes and not no_size(product):
            checks = product_variants.assess(product, text)
            if not checks or any(check['supported'] is not True for check in checks):
                continue
        if occasions and not set(occasions).issubset(product_occasions(product)):
            continue
        result.append(product)
    return sorted(result, key=lambda p: -normalize(p)['recommendation_priority'])


def product_occasions(product):
    tags=set(product.get('occasions') or [])
    if not tags & {'winter','summer'}:
        try:
            from . import sales_answers
        except ImportError:
            import sales_answers
        tags.update(set(query_occasions(sales_answers.season_fact(product))) & {'winter','summer'})
    return tags


def contextual_candidates(text, products, context):
    """Carry the buyer's recipient and sizing filters into later catalogue pages."""
    try:
        from . import sales_playbook, product_variants
    except ImportError:
        import sales_playbook, product_variants
    context = context or {}
    evidence = list(context.get('evidence') or [])
    audience = query_audience(text) or next((query_audience(item.get('text')) for item in reversed(evidence)
                                           if query_audience(item.get('text'))), '')
    selected = sales_playbook.customer_selection(context)
    ages = product_variants.child_ages(text) or selected.get('ages') or (
        [selected['age']] if selected.get('age') is not None else [])
    size = selected.get('size')
    query = AUDIENCES.get(audience, '')
    requested_type=query_type(text) or next((query_type(item.get('text')) for item in reversed(evidence)
                                            if query_type(item.get('text'))),'')
    if requested_type:query+=' '+TYPES[requested_type]
    occasions=set()
    for question in [item.get('text') for item in evidence]+[text]:
        found=set(query_occasions(question))
        for dimension in ({'home','outing'},{'winter','summer'},set(OCCASIONS)-{'home','outing','winter','summer'}):
            if found & dimension:occasions=(occasions-dimension)|(found & dimension)
    query+=' '+' '.join(OCCASIONS[key] for key in occasions)
    query += ' ' + ' '.join('عمر ' + product_variants.age_text(age) for age in ages)
    if size and not ages and requested_type!='bags':
        query += ' قياس ' + str(size)
    return discovery_candidates(query, products)
