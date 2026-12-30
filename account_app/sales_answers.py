"""Small factual recovery for compound questions; never infers a basket or consent."""
import re

try:
    from . import catalog_profile, customer_copy, sales_strategy, product_variants
    from .checkout import normalized
    from .pricing import terms, offer_tiers, quote, money
    from .sales_playbook import requested_quantity
except ImportError:
    import catalog_profile, customer_copy, sales_strategy, product_variants
    from checkout import normalized
    from pricing import terms, offer_tiers, quote, money
    from sales_playbook import requested_quantity


def same_day_delivery(question):
    text = normalized(question)
    arrival = r'(?:يوصل\w*|توصل\w*|يلحق\w*|التوصيل)'
    if re.search(r'وصلني|وصلتني|تاخر|وين\s+وصل|وين\s+صار|ما\s+وصل', text):
        return False
    return bool(re.search(rf'(?<!\w){arrival}\s+(?:(?:لنا|لي|ل\S+|داخل\s+\S+|الى\s+\S+)\s+)?اليوم(?!\w)|'
                          rf'(?<!\w)اليوم\s+(?:راح\s+)?{arrival}(?!\w)', text))


def arrival_day(question):
    """«باجر يجي التوصيل الصبح» after booking asks when it comes, not what it costs."""
    day = r'(?:باجر|بكر[هة]|اليوم|الصبح|العصر|الليل[هة]?)'
    return bool(re.search(rf'(?<!\w){day}\s+(?:راح\s+)?(?:يجي|يوصل)\s+(?:ال)?توصيل(?!\w)|'
                          rf'(?<!\w)(?:ال)?توصيل\s+(?:راح\s+)?(?:يجي|يوصل)\s+{day}(?!\w)', normalized(question)))


def fit_question(question):
    text = normalized(question)
    return bool(re.search(r'(?:يا|اي|شنو|شكد|كم)\s*(?:ال)?(?:قياس|مقاس|سايز)\s*'
                          r'(?:ترهم|يرهم|يناسب\w*|الانسب|اختار|البس)|'
                          r'(?:وزن|كيلو|كغم).{0,28}(?:ترهم|يرهم|يناسب\w*)', text, re.S))


def same_day_reply(window):
    return f'ما أگدر أضمن الوصول اليوم. عادةً التوصيل {str(window).strip(" .،")}.' if window else ''


def current_question_gaps(reply, question, *, fit=None, delivery_window=''):
    """Require the current fit or timing answer before a sales follow-up."""
    clean = normalized(reply)
    statements = [line for line in re.split(r'(?<=[؟?])|[.!،؛\n]+', clean)
                  if not re.search(r'[؟?]|(?:^|\s)(?:شنو|شكد|يا\s*لون|اي\s*لون|تحبين|تريدين)', line)]
    answer = ' '.join(statements)
    missing = []
    if same_day_delivery(question):
        denial = r'(?:ما\s*(?:اقدر|اگدر|نكدر|نگدر|نقدر|نضمن|اضمن|اوعد|راح)|مو\s*(?:مضمون|مؤكد)|غير\s*(?:مضمون|مؤكد)|ماكو\s+ضمان)'
        approved_window = normalized(delivery_window)
        is_24_48 = bool(re.search(r'(?:24\s*ساع[ةه]|24)\s*(?:الى|الي|لحد|[-–]|ل)\s*(?:يومين|48\s*ساع[ةه])', approved_window))
        if is_24_48:
            has_window = re.search(
                r'(?:24\s*(?:ساع[ةه]\s*)?|يوم\s*)(?:الى|الي|لحد|او|[-–]|ل)\s*(?:يومين|48\s*ساع[ةه])',
                answer,
            )
        else:
            has_window = approved_window and approved_window in answer
        qualifies_today = rf'{denial}.{{0,55}}اليوم|اليوم.{{0,18}}{denial}'
        claims_today = (r'(?:يوصل\w*|توصل\w*|التوصيل|التسليم|مضمون|مؤكد).{0,14}اليوم|'
                        r'اليوم.{0,14}(?:يوصل\w*|توصل\w*|مضمون|مؤكد)')
        unsupported_today = any(re.search(claims_today, line) and not re.search(qualifies_today, line)
                                for line in statements)
        answered = has_window if approved_window else re.search(qualifies_today, answer)
        unrelated_price = (not set(topics(question)) & {'price', 'delivery'}
                           and re.search(r'سعر|\bالف\b|دنانير', answer))
        if not answered or unsupported_today or unrelated_price:
            missing.append('جاوب عن وصول اليوم بمدة التوصيل المعتمدة ومن دون وعد بوصوله اليوم')
    if fit_question(question):
        suitability = r'(?<!\w)(?:يرهم\w*|ترهم\w*|يناسب\w*|تناسب\w*|مناسب\w*)(?!\w)'
        negative = rf'(?<!\w)(?:ما|مو|غير|لا)\s*{suitability}|خارج\s+(?:مجال|نطاق)'
        positive = r'ضمن\s+(?:المجال|المدى|الوزن|القياس|نطاق)|(?:قياسج|مقاسج|قياسك)\s+(?:موجود|متوفر)'
        size_label = re.search(r'(?:قياس|مقاس|سايز)\s*\d{2,3}(?!\d)', answer) or product_variants.SIZE_RE.search(answer)
        if fit is not None and not fit['within_catalog_range']:
            covered = re.search(negative, answer)
        elif fit is not None:
            fit_weight = re.escape(format(fit['weight_kg'], 'g'))
            personal = re.search(rf'(?<!\d){fit_weight}(?!\d)|(?:وزن|قياس|مقاس)(?:ج|چ|ك)|'
                                 r'(?<!\w)(?:يرهم|يناسب)(?:ج|چ|ك)(?!\w)|'
                                 r'(?:يرهم|يناسب)\s*ل?(?:لج|لچ|لك)', answer)
            covered = personal and not re.search(negative, answer) and re.search(rf'{positive}|{suitability}', answer)
        else:
            covered = (size_label or re.search(rf'{suitability}|{positive}|فري\s*سايز|'
                                               r'(?:شكد|كم)\s+(?:وزن|كيلو)|(?:دزي|ارسل)\w*\s+وزن', clean))
        if not covered:
            missing.append('جاوب عن القياس الملائم حسب الوزن المعروف قبل سؤال اللون')
    return missing


def topics(question):
    text = normalized(question).translate(str.maketrans('یک','يك'))
    text = re.sub(r'(?<!\w)(ال)?توسيل(?!\w)',r'\1توصيل',text)
    text = re.sub(r'(?<!\w)متي(?=\s)','متى',text)
    result = []
    patterns = {
        'price': r'(?:كم|شكد|شگد|اشكد).{0,30}واص(?:لة|له|لات|لين|ل)|سعر|بشكد|بكم|بيش|حساب|المجموع|غالي|ميزاني|خصم|تخفيض|عرض\s*(?:ال)?(?:قطعتين|قطعتان|\d+\s*قطع)|'
                 r'(?:شكد|شگد|اشكد|كم)\s*(?:ال)?(?:ثنين|قطعتين|قطعة|الاول|اول|الثاني|ثاني|\d+\s*قطع)|'
                 r'(?:قطعتين|قطعتان|القطعة)\s+(?:شكد|شگد|بشكد|بكم|بيش)|'
                 r'(?:هيه|هي|هو|هوه|هذا|هاي|هذي|ذني|القطعة|القطعه|الفستان|التراك|القمصلة|القمصله|الطقم|البدلة|البدله|السوت|الدشداشة|الدشداشه|التنورة|التنوره)\s+(?:و(?:ال)?|مع\s+(?:ال)?|ويا\s+(?:ال)?|ويه\s+(?:ال)?|وي\s+(?:ال)?)توصيل(?:ها|ه)?\s*(?:شكد|شگد|اشكد|كم|بيش|بكم|بشكد)|'
                 r'(?:شكد|شگد|اشكد|كم|بيش|بكم|بشكد)\s+(?:هيه|هي|هو|هوه|هذا|هاي|هذي|ذني|تطلع|يطلع|تصير|يصير)?\s*(?:و(?:ال)?|مع\s+(?:ال)?|ويا\s+(?:ال)?|ويه\s+(?:ال)?|وي\s+(?:ال)?)توصيل(?:ها|ه)?|'
                 r'(?:يعني\s*)?\d+\s*(?:مع|ويا|ويه|وي)\s*(?:ال)?توصيل',
        'advice': r'شنو\s+تنصح|شنو\s+راي|شنو\s+تقترح|اختار\s+شنو',
        'colors': r'الوان|الاوان|(?<!\w)(?:و?ال)?لون(?:ه|ها)?(?!\w)|الاسود|الابيض|الوردي|الجوزي',
        'sizes': r'قياس|مقاس|سايز|(?:شكد|كم)\s+يلب[سش]|(?:شكد|شنو|كم|يا)\s*(?:ال)?(?:عمره|عمرها|عمر|اعمار(?:ه|ها)?|العمر)(?!\w)',
        'availability': r'متوفر|موجود|(?:شنو|ايش)\s+(?:ال)?باقي',
        'fabric': r'قماش|قوماش|قناش|خام[ةهت]|'
                  r'من\s+(?:اي|يا)\s+ماد[ةه]\s+مصنوع[ةه]?|'
                  r'(?:الماد[ةه]|المواد)\s+(?:ال)?(?:مصنوع[ةه]?\s+منه[ا]?|'
                  r'(?:مستخدم[ةه]|مستعمل[ةه])\s+في\s+(?:ال)?'
                  r'(?:تنور[ةه]|فستان|قميص|طقم|سوت|بنطرون|بنطلون|عباي[ةه]|حقيب[ةه]|حذاء|قطع[ةه]|موديل))',
        'cut': r'تتوسع من (?:جوه|الاسفل)|وسعها من (?:جوه|الاسفل)|(?<!\w)(?:و?ال|و)?(?:[كک]لوش|(?:كص|قص)(?:[هةت]|(?=\s|$)))|'
               r'(?:ال)?ظهر.{0,18}(?:ساد[ةه]|مطبوع|رسم[ةه]|مطعم|شي)|اكو\s+شي\s+بالظهر',
        'fabric_feel': r'(?:قماش|خام[ةهت]|سمك|ملمس).{0,45}(?:ثقيل|ثخين|سميك|خفيف|بارد|ناعم|تحسس|مريح)|'
                       r'(?:ثقيل|ثخين|سميك|خفيف|بارد|ناعم).{0,20}(?:القماش|خامته|باللبس)|(?<!\w)(?:ثقيل|ثخين|سميك|خفيف)(?!\w)|'
                       r'يسبب\s*تحسس|مطر[ييةه]|و?وتر\s*بروف|ضد\s*(?:ال)?م(?:اء|طر)',
        'season': r'(?<!قما)شتو[يى]?|شتائ[يى]?|صيف[يى]?|بهار[يى]?|خريف[يى]?|الموسم|يدف[يى]|مطر[ييةه]',
        'care': r'غسل|غسيل|يكش|ينكمش|يذب\s*لون|يثبت\s*لون|(?<!\w)(?:ال)?كوي(?!\w)|ينكوي|مكوى|مكوا[ةه]|يتعكش|يتجعد|يتكرمش',
        'delivery': r'توصيل|شحن|(?<!\w)واصل(?:[هة]|ات|ين)?(?!\w)|(?:كيف|شلون).{0,18}توصل(?:ون|وا)',
        'payment': r'دفع|ادفع',
        'delivery_time': r'(?:شوكت|يمتى|متى|كم يوم|شكد وقت).{0,30}(?:يوصل|توصيل|الطلب)|'
                         r'(?:ال)?مد[هة]\s*(?:الزمني[هة]\s*)?(?:لل)?توصيل|(?:شكد|كم)\s*(?:ياخذ|يستغرق|تاخذ)\s*(?:ال)?توصيل|'
                         r'(?:وقت|مده)\s+(?:ال)?توصيل',
        'inspection': r'فحص|افحص|ارجع|يرجع',
        'video': r'فيديو',
        'photo_source': r'(?:صور[ةه]?|فيديو|اعلان).{0,30}(?:ذكاء|مولد|تصوير|حقيقي)|(?:ذكاء|تصوير|حقيقي).{0,30}(?:صور[ةه]?|فيديو|اعلان)',
        'wholesale': r'(?<!\w)(?:(?:ب|و|ل)?ال|لل)?(?:درزن|دزين[ةه]|سيري[ةه])(?!\w)|البيع\s+بالجمل[ةه]',
        'weight_fit': r'وزن|كيلو|كغم',
        'width': product_variants.WIDTH_REQUEST_PATTERN,
        'length': r'طول(?:ه|ها|هة)|(?<!\w)الطول(?!\w)|طول (?:ال)?(?:قطعة|قطعه|فستان|قميص|موديل|بنطرون|بنطلون|كيلوت|اكيلوت|تنورة|تنوره|عباءة|عبايه)',
        'lining': r'بطان|مبطن',
        'stretch': r'مطاط|ليكرا|يتمدد|ينطي\s+(?:باللبس|باللبسه|ويا\s+اللبس)',
        'closure': r'ينفتح|سحاب|(?<!\w)(?:و?ال)?سح?اب(?!\w)|اغلاق|ازرار|زرار|كبس|لاستيك|استيك|(?<!\w)(?:و?ال)?(?:دگم|دكم)(?!\w)',
        'location': r'وين\s+(?:المحل|محلكم|موقعكم|مكانكم|عنوانكم|عنوان\s*محلكم)|(?:عنوانكم|مكانكم|موقعكم|محلكم)\s+وين|(?:عنوان|موقع)\s+(?:ال)?محل(?:كم)?|(?:ال)?عنوان.{0,28}زيار|ازوركم',
        'checkout_help': r'شلون\s+(?:اطلب|احجز)|كيف\s+(?:اطلب|احجز)|طريقة\s+(?:الطلب|الحجز)|'
                         r'(?:تحتاج(?:ون|ين)?|ناقص|ادز|ارسل).{0,20}(?:عنوان|رقم|موبايل)',
        'specifications': r'مواصفات|تفاصيل\s+(?:الموديل|الفستان|القطعة)',
        'composition': r'هو\s+قطعتين|قطعتين\s+يعني|(?:هو|هي|الموديل|الفستان)\s+قطعة\s+وحد[ةه]|(?:فستان|تنور[ةه])\s+لو\s+(?:فستان|تنور[ةه]|قطعتين)',
    }
    for key, pattern in patterns.items():
        evidence = text
        if key == 'cut':
            evidence = re.sub(r'(?:شارع|حي|منطق[هة]|قرب|فرع)\s+(?:ال)?(?:كص|قص)(?!\w)', '', evidence)
        elif key == 'closure':
            # A courier receiving a location on WhatsApp or photos failing to open
            # are not questions about a garment zipper/closure.
            evidence = re.sub(r'(?<!\w)(?:بال|ال|ب)?وات\s*س\s*ا?ب(?!\w)', '', evidence)
            evidence = re.sub(r'(?:صور\w*|فيديو|رابط|ملف).{0,22}ينفتح\w*|(?:ما|مجاي|ما\s*جاي)\s*ينفتح\w*', '', evidence)
        elif key == 'care':
            evidence = re.sub(r'(?:شارع|فرع|حي|مقابل|قرب|مجاور)\s+[^.!؟?\n]{0,25}غسل\w*', '', evidence)
        elif key == 'wholesale':
            evidence = re.sub(r'(?<!\w)(?:مو|ما|لا|بدون|غير)\s+(?:ال)?(?:درزن|دزين[ةه]|سيري[ةه]|جمل[ةه])(?!\w)', '', evidence)
            # «دزينه صوره» = send it to us, not a dozen.
            evidence = re.sub(r'(?<!\w)دزين[ةه]\s+(?:ال)?(?:صور|فيديو|موديل|الوان|عنوان|رقم|رابط)\w*', '', evidence)
        elif key == 'length':
            # «طوله الطفل ٩٦ سم ووزنه ١٧»: the child's height, not the garment's.
            evidence = re.sub(r'(?<!\w)و?طول(?:ه|ها)?\s+(?:(?:ال)?(?:طفل|ولد|بنت|بنوت)\w*|ابني|بنتي|ولدي)(?!\w)', '', evidence)
            if re.search(r'(?<!\w)و?(?:وزنه|وزنها|عمره|عمرها)(?!\w)', evidence):
                evidence = re.sub(r'(?<!\w)و?طول(?:ه|ها)\s*[4-9٤-٩][\d٠-٩](?![\d٠-٩])', '', evidence)
            # Customer's own body height (140-205 cm) is not a garment-length fact question.
            if re.search(r'(?<!\w)و?وزن(?:ه|ها)(?!\w)', evidence):
                evidence = re.sub(r'(?<!\w)و?طول(?:ه|ها)\s*(?:1|١)[\d٠-٩]{2}(?![\d٠-٩])', '', evidence)
            evidence = re.sub(
                r'(?<!\w)(?:(?:امي|بنتي|ابني|اني|انا|اختي|زوجتي)\s+)?(?:طول(?:ي|ها|ه)|الطول)\s*(?:تقريبا|حوالي)?\s*1[4-9]\d(?!\d)',
                '', evidence,
            )
        elif key == 'width':
            # "اذا ممكن عرضها" = show/display the item, not garment width.
            evidence = re.sub(r'(?:ممكن|اريد|احب|دزي\w*|ارسلي\w*|اعرض\w*)\s+عرض(?:ها|ه|هن|هم|الصور|الموديل\w*)', '', evidence)
        if re.search(pattern, evidence):
            result.append(key)
    if 'delivery_time' not in result and same_day_delivery(question):
        result.append('delivery_time')
    if 'delivery_time' in result and 'delivery' in result and not re.search(
            r'(?:شكد|اشكد|كم|بشكد|بكم|بيش|سعر|اجور|كلف[ةه]|تكلف[ةه]|مجان[يى]|بلاش)\s*(?:ال)?(?:توصيل|شحن)|'
            r'(?:ال)?(?:توصيل|شحن)\s*(?:شكد|اشكد|كم|بشكد|بكم|بيش|مجان[يى]|بلاش|متوفر|للمحافظات|لكل)', text):
        result.remove('delivery')
    if 'care' in result and 'colors' in result:
        color_question = re.sub(r'(?:يذب|يثبت|ثبات|يغير)\s*(?:ال)?لون', '', text)
        if not re.search(patterns['colors'], color_question):
            result.remove('colors')
    if re.search(r'(?:سعر|بشكد|بكم|بيش)\s*(?:ال)?(?:توصيل|شحن)', text) and not re.search(
            r'(?:سعر(?:ه|ها)|سعر\s+(?:القطعة|الموديل|الفستان)|السعر\s*و)', text):
        result = [key for key in result if key != 'price']
    if re.fullmatch(r'(?:هسه\s+)?(?:اشكد|شكد|جكد|كم)\s+(?:يطلع|صار|يصير)(?:\s+(?:كله|هسه|بالكامل))?[؟?!.،\s]*',text):
        result.append('price')
    return result


def isolated_gap(question):
    """A fast missing-fact answer must never consume a buying or mixed turn."""
    return (len(topics(question)) == 1 and not re.search(
        r'ثبت|احجز|اطلب|اريد.{0,20}(?:اخذ|اشتري)|077|078|079|075', normalized(question)))


def product_fragments(question, product):
    """Return only sanitized requested facts and precise gaps for staff review."""
    if not product:
        return [], []
    selected = topics(question)
    facts, gaps = [], []
    if 'specifications' in selected:
        selected = list(dict.fromkeys(selected + ['price', 'fabric', 'colors', 'sizes']))
    if 'composition' in selected or 'specifications' in selected:
        recorded = normalized(' '.join(customer_copy.fact(product.get(k)) for k in
                                       ('faq', 'bundle_contents', 'sale_unit', 'description')))
        if re.search(r'فستان', normalized(product.get('product_name'))) and re.search(
                r'قطعة\s+وحد[ةه]|قطعه\s+وحد[ةه]', recorded):
            facts.append('الفستان قطعة وحدة.')
        elif 'composition' in selected:
            gaps.append('عدد قطع الموديل يحتاج تأكيد من المتجر.')
    if 'price' in selected:
        try:
            count, price, _ = terms(product)
            unit = wholesale_unit(product)
            if not (unit and 'wholesale' in selected):
                facts.append((f'سعر البكج من {count} قطع: {price:,} د.ع.' if count > 1
                              else f'سعر {unit}: {price:,} د.ع.' if unit else f'سعر الموديل: {price:,} د.ع.'))
            for quantity, amount in offer_tiers(product):
                facts.append(f'عرض {quantity} قطع: {amount:,} د.ع.')
            requested = requested_quantity(question)
            if requested and not unit:
                amount = quote([{'product_id': product['product_id'], 'quantity': requested}], [product], 0)['product_total']
                facts.append(f'سعر {requested} قطع: {amount:,} د.ع.')
        except (ValueError, TypeError, KeyError):
            gaps.append('سعر الموديل يحتاج تأكيد من المتجر.')
    if 'wholesale' in selected:
        lines = wholesale_lines(product)
        if lines:
            facts.extend(lines)
        else:
            gaps.append('عدد قطع وحدة البيع بالجملة يحتاج تأكيد من المتجر.')
    if 'photo_source' in selected:
        source = customer_copy.fact(product.get('real_photo_notes'), 'real_photo_notes').strip()
        if source and len(source) <= 220 and not customer_copy.has_instructions(source):
            facts.append(source)
        else:
            gaps.append('مصدر الصورة يحتاج تأكيد من المتجر.')
    if 'season' in selected:
        recorded_season = season_fact(product)
        if recorded_season:
            facts.append(recorded_season)
        else:
            gaps.append('الموسم يحتاج تأكيد من المتجر.')
    if 'care' in selected:
        value = care_fact(product)
        (facts if value else gaps).append(value or 'العناية بالقماش تحتاج تأكيد من المتجر.')
    if 'availability' in selected:
        try:
            from .product_albums import stock_state
        except ImportError:
            from product_albums import stock_state
        state = stock_state(product)
        if state in {'available', 'out'}:
            facts.append('هالموديل متوفر حالياً.' if state == 'available' else 'هالموديل غير متوفر حالياً.')
        else:
            gaps.append('توفر هالموديل يحتاج تأكيد من المتجر.')
    if 'fabric_feel' in selected:
        value = fabric_feel_fact(product)
        (facts if value else gaps).append(value or 'سمك القماش وملمسه يحتاج تأكيد من المتجر.')
    fields = [('colors', 'ألوان الموديل'), ('sizes', 'قياسات الموديل'),
              ('fabric', 'القماش'), ('lining', 'البطانة'),
              ('stretch', 'المطاط'), ('closure', 'الإغلاق'), ('cut', 'قصة القطعة')]
    for key, label in fields:
        if key not in selected:
            continue
        value = field_fact(product, key)
        # A field is evidence only if it can be rendered without staff directions.
        if value and not customer_copy.has_instructions(value) and len(value) <= 1200:
            facts.append(f'{label}: {value}.')
        else:
            gaps.append(f'{label} يحتاج تأكيد من المتجر.')
    for key, label in [('width', 'عرض القطعة بالسنتيمتر'), ('length', 'طول القطعة')]:
        if key in selected:
            measurement = sales_strategy.measurement_fact(product, key)
            if measurement:
                if measurement not in facts:
                    facts.append(measurement)
            else:
                gaps.append(f'{label} يحتاج قياس من المتجر حتى نتأكد من الرقم الصحيح.')
    if 'video' in selected and not product.get('video_url'):
        facts.append('هسه ما عندي فيديو لهالموديل، المتوفر صوره.')
    if 'location' in selected:
        location = field_fact(product,'shop_address')
        (facts if location else gaps).append(location or 'عنوان المحل يحتاج تأكيد من المتجر.')
    # Unrecognized clauses remain visible to staff instead of disappearing
    # behind the parts we can answer. Customer choices/statements are not gaps.
    clauses = re.split(r'\n+|[؟?]|\s+و(?=شنو|شكد|كم|منين|وين|متى|شلون|هل)', str(question or ''))
    try:
        from .sales_context import discovery_request
    except ImportError:
        from sales_context import discovery_request
    for clause in clauses:
        if (re.search(r'شنو|شكد|منين|وين|متى|شلون|كيف|هل\s', normalized(clause))
                and not clarification_question(clause) and not topics(clause)
                and not discovery_request(clause)):
            gaps.append('بقية التفاصيل المطلوبة تحتاج تأكيد من المتجر.')
            break
    return list(dict.fromkeys(facts)), list(dict.fromkeys(gaps))


def clarification_question(text):
    clean = normalized(text).strip(' ؟?!.،')
    return bool(re.fullmatch(r'(?:يعني\s+)?(?:شنو\s+(?:قصد[كج]|قصدكم|تقصد(?:ين|ون)?)|'
                             r'يعني\s*شنو|ما\s*فهمت|مفهمت)(?:\s+عيني)?', clean))


def wholesale_lines(product):
    """Only explicit unit/count declarations; no inferred retail or quarter price."""
    text = customer_copy.fact((product or {}).get('description'), 'description')
    return [line.strip(' .') + '.' for line in text.splitlines()
            if len(line) <= 220 and re.search(r'(?:سعر\s+(?:ال)?(?:درزن|سيري[ةه])\s*(?:[:：]|بـ?)|أ?قل\s+كمي[ةه]\s+للطلب\s*[:：])', line)
            and re.search(r'\d', line) and not customer_copy.has_instructions(line)]


def fabric_feel_fact(product):
    if field_fact(product, 'fabric_feel'):
        return field_fact(product, 'fabric_feel')
    recorded = '\n'.join(customer_copy.fact((product or {}).get(key), key)
                         for key in ('fabric', 'description', 'fit_notes'))
    return '، '.join(part.strip() for part in re.split(r'[.\n،]+', recorded)
                     if len(part) <= 220 and re.search(r'ثقيل|ثخين|سميك|خفيف|بارد|ناعم', part)
                     and not customer_copy.has_instructions(part))


def care_fact(product):
    if field_fact(product, 'care_instructions'):
        return field_fact(product, 'care_instructions')
    recorded = '\n'.join(customer_copy.fact((product or {}).get(key), key)
                         for key in ('fabric', 'description', 'fit_notes', 'faq', 'care_instructions'))
    return '، '.join(part.strip() for part in re.split(r'[.\n،]+', recorded)
                     if len(part) <= 220 and re.search(r'غسل|غسيل|يكش|ينكمش|يذب\s*لون|ثبات\s*اللون|كوي|يتعكش|يتجعد|يتكرمش', part)
                     and not customer_copy.has_instructions(part))


def season_fact(product):
    if saved := field_fact(product, 'season'):
        return saved
    recorded = '\n'.join(customer_copy.fact((product or {}).get(key), key)
                        for key in ('fabric', 'description', 'fit_notes', 'notes', 'faq'))
    described = '، '.join(part.strip() for part in re.split(r'[.\n،]+', recorded)
                          if len(part) <= 220 and re.search(r'(?<!\w)(?:شتوي[هة]?|صيفي[هة]?|بهاري[هة]?|خريفي[هة]?)(?!\w)', part)
                          and not customer_copy.has_instructions(part))
    if described:
        return described
    tags = (product or {}).get('occasions')
    if isinstance(tags, (list, tuple)):
        return '، '.join(catalog_profile.OCCASIONS[key] for key in ('winter', 'summer') if key in tags)
    return ''


def field_fact(product, key):
    value = customer_copy.fact((product or {}).get(key), key).strip()
    if value and not customer_copy.has_instructions(value):
        return value
    patterns = {'stretch': r'ليكرا|مطاط|يتمدد|ينطي\s+(?:باللبس|باللبسه|ويا\s+اللبس)',
                'cut': r'كلوش|قص[هةت]|كص[هةت]|راه[ييةه]+|(?:يجي|تجي)\s+(?:ضيق[هة]?|واسع[هة]?)',
                'lining': r'بطان', 'closure': r'سحاب|ازرار|دكم|دگم|لاستيك|استيك'}
    if key not in patterns:
        return ''
    recorded = '\n'.join(customer_copy.fact((product or {}).get(k), k) for k in ('fabric','description','fit_notes','faq'))
    return '، '.join(line.strip() for line in re.split(r'[.\n،]+', recorded)
                     if len(line) <= 220 and re.search(patterns[key], normalized(line))
                     and not customer_copy.has_instructions(line))


def wholesale_unit(product):
    try:
        _, price, _ = terms(product)
    except (ValueError, TypeError):
        return ''
    for line in wholesale_lines(product):
        hit = re.search(r'سعر\s+((?:ال)?(?:درزن|سيري[ةه]))\s*(?:[:：]|بـ?)\s*(\d[\d,٬.]*(?:\s*(?:ألف|الف|آلاف|الاف))?)', line)
        if hit:
            try:
                if money(hit[2]) == price:
                    return hit[1]
            except (ValueError, TypeError):
                pass
    return ''


def wholesale_unit_reply(product, reply, question=''):
    """Correct a retail-unit claim using a matching documented wholesale unit."""
    unit=wholesale_unit(product)
    if not unit or not re.search(r'سعر\s*(?:ال)?(?:قطعة|قطعه|مفرد)|(?:لل|بال)(?:قطعة|قطعه|مفرد)|سعر\s+جملة\s+للقطعة', normalized(reply)):
        return ''
    _,price,_=terms(product)
    amount=f'{price // 1000} ألف' if price % 1000 == 0 else f'{price:,} دينار'
    unit_price='لل'+unit.removeprefix('ال')
    if re.search(r'لا\s*شكرا|ما\s*اريد|غالي|مرتفع',normalized(question)):
        return f'أفهمج عيني، السعر {amount} {unit_price}، والبيع عدنا جملة. بالخدمة إذا احتجتي أي تفصيل.'
    return f'السعر {amount} {unit_price}، والبيع عدنا جملة. شكد الكمية المطلوبة للمحل؟'


def evidence_text(item):
    """Interpret a short answer only when the saved question establishes its unit."""
    value = str(item.get('text') or '')
    question = normalized(item.get('in_reply_to'))
    clean = normalized(value).strip(' .!،؟?')
    if (re.search(r'ميزاني|حدود السعر|سقف السعر', question)
            and re.fullmatch(r'\d{1,7}\s*(?:الف|الاف)?(?:\s+(?:ويا|مع)\s+التوصيل)?', clean)):
        return 'ميزانيتي ' + clean
    if re.fullmatch(r'\d{1,3}|[2-6]?xl|xxl|xxxl|xs|[sml]', clean):
        # Several different numeric slots in one question are ambiguous.
        if re.search(r'قياس|مقاس|سايز', question) and not re.search(r'عمر|وزن|عدد|كمية|كم قط|شكد قط', question):
            return 'قياس ' + clean
        if (re.search(r'عمر', question) and re.search(r'بالسنوات|سنوات|سنين|سنة|سنه', question)
                and not re.search(r'شهر|اشهر|قياس|مقاس|وزن|عدد|كمية', question)):
            return 'عمر ' + clean + ' سنوات'
    return value


def known_budget(question, context=None):
    """Read the latest explicit user budget, never an assistant's offered price."""
    sources = [evidence_text(item) for item in (context or {}).get('evidence') or []]
    sources.append(question)
    for value in reversed(sources):
        text = normalized(value).replace(',', '').replace('٬', '')
        match = re.search(r'(?:ميزاني(?:تي|ه|ة)?|بحدود|ما اتجاوز|حدي|سقفي)\s*(\d{1,7})\s*(الف|الاف)?', text)
        if match:
            amount = int(match[1])
            return amount * 1000 if match[2] or amount < 1000 else amount
    return None


def missing_answers(reply, question, product):
    """Check a few unambiguous facts so a mixed question gets every answer.

    These checks request one repair; they never manufacture an order or pretend
    that a generic size range answers a personal fit question.
    """
    selected = topics(question)
    if (len(selected) < 2 and not set(selected) & {'photo_source', 'wholesale'}) or not product:
        return []
    text, clean = normalized(question), normalized(reply)
    missing = []
    if 'price' in selected and re.search(r'سعر|بكم|بشكد|بيش|عرض\s*(?:ال)?(?:قطعتين|قطعتان|\d+\s*قطع)|(?:شكد|اشكد|كم)\s*(?:ثنين|قطعتين|\d+\s*قطع)', text):
        try:
            _, price, _ = terms(product)
            requested = requested_quantity(question)
            if requested:
                price = quote([{'product_id': product['product_id'], 'quantity': requested}], [product], 0)['product_total']
            flat = clean.replace(',', '').replace('٬', '')
            values = [r'(?<!\d)' + str(price) + r'(?!\d)']
            if price % 1000 == 0:
                values.append(r'(?<!\d)' + str(price // 1000) + r'\s*(?:الف|الاف)(?!\w)')
            if not any(re.search(value, flat) for value in values):
                missing.append('مجموع القطع الصحيح' if requested else 'سعر المنتج الصحيح')
        except (ValueError, TypeError, KeyError):
            pass
    if 'fabric' in selected:
        value = normalized(customer_copy.fact(product.get('fabric'), 'fabric'))
        if value and len(value.split()) == 1 and value not in clean:
            missing.append('القماش')
    if 'video' in selected and not product.get('video_url') and 'فيديو' not in clean:
        missing.append('عدم توفر فيديو حالياً')
    if 'photo_source' in selected and not re.search(r'مصدر|طريق[ةه]|تصوير|مولد|مو موضح|ما عندي', clean):
        missing.append('مصدر الصورة أو عدم توثيقه')
    if 'wholesale' in selected and wholesale_lines(product) and not re.search(r'\d+\s*قطع', clean):
        missing.append('عدد القطع في وحدة البيع بالجملة')
    if 'delivery' in selected and not re.search(r'توصيل|شحن|مجاني', clean):
        missing.append('التوصيل')
    # Check coverage separately from factual accuracy. A fee alone does not
    # answer an arrival question, and a price cannot replace a lining answer.
    coverage = {
        'delivery_time': ('مدة الوصول', r'يوم|ايام|اسبوع|باجر|باكر|خلال|مد[ةه]|وقت.{0,16}(?:وصول|توصيل)|موعد.{0,16}(?:تاكيد|مضمون)'),
        'payment': ('طريقة الدفع', r'دفع|ادفع|استلام|كاش|نقد|بطاق|تحويل'),
        'inspection': ('الفحص والإرجاع', r'فحص|افحص|ارجاع|يرجع|ترجع|استبدال'),
        'lining': ('البطانة', r'بطان|مبطن'),
        'stretch': ('المطاط', r'مطاط|ليكرا|يتمدد|تمدد'),
        'closure': ('الإغلاق', r'سحاب|كبس|ازرار|زرار|اغلاق|ينفتح'),
        'width': ('عرض القطعة', r'عرض|ابط|محيط الصدر'),
        'length': ('طول القطعة', r'طول'),
        'location': ('عنوان المحل', r'محل|عنوان|موقع|شارع|منطق[ةه]'),
        'checkout_help': ('طريقة الحجز', r'حجز|طلب|نحدد|رقم|عنوان'),
        'weight_fit': ('ملاءمة القياس', r'وزن|كيلو|كغم|قياس|مقاس|سايز|جدول'),
        'composition': ('محتويات الموديل', r'قطعتين|قطع[ةه]|طقم|مكون|محتو'),
    }
    for key, (label, pattern) in coverage.items():
        if key == 'weight_fit' and sales_strategy._declared_size(question):
            continue
        if key in selected and not re.search(pattern, clean):
            missing.append(label)
    # A declared choice ("الأسود قياس 44، شنو قماشه؟") is not a second
    # question. Require an actual options/availability question here.
    if ('colors' in selected and re.search(r'الوان|(?:لون|الاسود|الابيض|الوردي|الجوزي).{0,16}(?:متوفر|موجود)|(?:متوفر|موجود).{0,16}(?:لون|الاسود|الابيض|الوردي|الجوزي)', text)
            and not product_variants.colors(clean) and not re.search(r'لون|الوان', clean)):
        missing.append('الألوان')
    if ('sizes' in selected and re.search(r'قياسات|مقاسات|(?:شنو|شكد|كم).{0,12}(?:قياس|مقاس)|(?:قياس|مقاس)(?:ه|ها)\s*(?:شكد|شنو)|(?:قياس|مقاس)\s*\d+\s*(?:متوفر|موجود)', text)
            and not re.search(r'قياس|مقاس|سايز', clean)
            and not product_variants.size_data(clean)['known']):
        missing.append('القياسات')
    return missing
