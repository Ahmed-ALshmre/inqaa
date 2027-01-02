"""Single factual view over product fields, measurements and store policies."""
import re
try:
    from .. import sales_answers,sales_strategy,customer_copy
except ImportError:
    import sales_answers,sales_strategy,customer_copy

PRODUCT_FACT_FIELDS=('fabric','description','notes','colors','sizes','price','offer','product_type','size_system','stock','wholesale',
                     'length','width','thigh_width','stretch','lining','closure','cut','care','season','fabric_feel','origin','composition','faq')
POLICY_FIELDS=('inspection_policy','delivery_time','delivery_fee','payment','shop_address')


def staff_fabric_feel(product):
    """Recognize an explicit staff specification when it was saved in the guidance field."""
    notes = [row['guidance'] for row in product.get('_staff_guidance', ()) if row.get('topic') == 'fabric_feel']
    if not notes:
        return None
    value = customer_copy.fact(notes[-1]).strip(' .،')
    thickness = r'ثخين[هة]?|ثقيل[هة]?|سميك[هة]?|خفيف[هة]?'
    texture = r'ناعم[هة]?|خشن[هة]?'
    if re.fullmatch(rf'(?:(?:القماش|قماشه|قماشها)\s+)?(?:{thickness}|{texture})'
                    rf'(?:\s*[،,]?\s*(?:و\s*)?(?:ملمسه|ملمسها)\s+(?:{texture}))?',
                    customer_copy.normalized(value)):
        return value
    return None


def product_fact(product,field):
    if field == 'price':
        from .. import pricing
        try:
            pieces, amount, _ = pricing.terms(product)
        except ValueError:
            pieces, amount = None, None
        if amount is not None:
            if product.get('discount_iqd'):
                unit = f'للبكج من {pieces} قطع' if pieces > 1 else 'لوحدة البيع'
                return dict(field=field, value=f'{amount} دينار {unit}')
            # Guard against contradictory card text like "12000 قطعتين ب 25 الف" where bundle >= units * unit_price
            raw_price_txt = str(product.get('price') or '')
            if pieces == 1 and re.search(r'قطعتين|قطعتان|\d+\s*قطع', customer_copy.normalized(raw_price_txt)):
                valid_tiers = [t for t in pricing.offer_tiers(product) if t[0] > 1 and t[1] < t[0] * amount]
                if not valid_tiers:
                    return dict(field=field, value=f'{amount} دينار للقطعة')
    if product.get('variant_stock') and field in {'colors', 'sizes', 'stock'}:
        from .. import variant_inventory
        from ..product_albums import stock_state
        if field == 'stock':
            return dict(field=field, value=stock_state(product))
        rows = variant_inventory.choices(product) if stock_state(product) == 'available' else []
        if field == 'sizes' and any(row['size'] in {variant_inventory.WEIGHT_STOCK, variant_inventory.FREE_SIZE}
                                    for row in rows):
            return dict(field=field, value=product.get('sizes') or variant_inventory.WEIGHT_STOCK)
        key = 'color' if field == 'colors' else 'size'
        if key == 'size':
            if str(product.get('sizes') or '').startswith('من ') and rows:
                return dict(field=field, value=product['sizes'])
            options = list(dict.fromkeys(variant_inventory.friendly_size_label(row[key]) for row in rows if row[key]))
        else:
            options = list(dict.fromkeys(row[key] for row in rows if row[key]))
        return dict(field=field, value='، '.join(options) if options else 'ماكو خيارات متوفرة حالياً')
    if field=='sizes' and product.get('size_system')=='none':return dict(field='size_system',value='none')
    if field == 'sizes' and re.fullmatch(r'\d{1,3}(?:\s*[،,]\s*\d{1,3})+', str(product.get('sizes') or '').strip()):
        # «1، 2، 3» on a child's card is the answer itself, not a missing fact.
        listed = list(dict.fromkeys(int(n) for n in re.findall(r'\d+', str(product['sizes']))))
        years = ' سنوات' if max(listed) <= 17 and product.get('audience') in {'girls', 'boys', 'children'} else ''
        return dict(field=field, value='، '.join(map(str, sorted(listed))) + years)
    if field=='fabric':value=customer_copy.fact(product.get('fabric'))
    elif field in {'length','width','thigh_width'}:value=sales_strategy.measurement_fact(product,field)
    elif field=='season':value=sales_answers.season_fact(product)
    elif field=='fabric_feel':value=sales_answers.fabric_feel_fact(product) or staff_fabric_feel(product)
    elif field=='care':value=sales_answers.care_fact(product)
    elif field=='wholesale':
        value = sales_answers.field_fact(product, 'wholesale_terms') or ' '.join(sales_answers.wholesale_lines(product))
    elif field=='composition':value=customer_copy.fact(product.get('bundle_contents'),'bundle_contents')
    elif field=='origin':
        value=product.get('country_of_origin') or product.get('origin')
        if not value:
            match=re.search(r'(?:صناع[ةه]|منش[اأ]|بلد\s*الصنع)\s*[:：]?\s*[^.،\n]{2,55}',str(product.get('notes') or '')+'\n'+str(product.get('description') or ''))
            value=match[0] if match else None
        if not value:
            fab = customer_copy.fact(product.get('fabric'))
            origin_m = re.search(r'(?:تركي[ةه]?|كوري[ةه]?|صيني[ةه]?|ايطالي[ةه]?|إيطالي[ةه]?|مصري[ةه]?|هندي[ةه]?)(?:\s+درج[ةه]\s+اول[ىي])?', fab)
            if origin_m:
                value = origin_m[0]
    elif field=='closure':
        value=sales_answers.field_fact(product,field)
        if not value:
            blob = customer_copy.normalized(' '.join(str(product.get(k) or '') for k in ('product_name', 'description', 'notes')))
            for kw, label in (('سحاب', 'سحاب'), ('طباقات', 'طباقات'), ('طباك', 'طباقات'), ('ازرار', 'أزرار'), ('دكم', 'أزرار'), ('لاستيك', 'لاستيك')):
                if kw in blob:
                    value = label
                    break
    else:value=sales_answers.field_fact(product,field)
    if not value and field in {'fabric_feel','season','lining'}:
        recorded='\n'.join(customer_copy.fact(product.get(k)) for k in ('fabric','fit_notes','notes','description','product_name'))
        if field == 'fabric_feel':
            pattern = r'ثخين|ثقيل|سميك|خفيف|بارد|ناعم|مبطن|بطان[هة]|فرو|شتو|شتائ|داف[يئ]|قطن|جنز|جينز|صوف|قديف|مخمل|مطري|و?وتر\s*بروف'
            value = '، '.join(line.strip() for line in re.split(r'[.\n،]', recorded) if line.strip() and len(line) <= 220 and re.search(pattern, line))
            if not value:
                value = customer_copy.fact(product.get('fabric'))
        elif field == 'lining':
            pattern = r'مبطن|بطان[هة]|فرو|بدون\s+بطان|غير\s+مبطن'
            value = '، '.join(line.strip() for line in re.split(r'[.\n،]', recorded) if line.strip() and len(line) <= 220 and re.search(pattern, line))
        else:
            pattern = r'شتوي|شتائي|صيفي|بهاري|خريفي'
            value = '، '.join(line.strip() for line in re.split(r'[.\n،]', recorded) if line.strip() and len(line) <= 220 and re.search(pattern, line))
    return dict(field=field,value=value) if value not in (None,'') else None


def resolve(catalog,product_id,field,policy):
    if product_id=='@store':
        value=policy.get(field) if field in POLICY_FIELDS else None
        return dict(field=field,value=value) if value not in (None,'') else None
    return product_fact(catalog.get(product_id),field)


def requested_fields(text):
    mapping={'price':'price','colors':'colors','sizes':'sizes','fabric':'fabric','length':'length','width':'width','stretch':'stretch','lining':'lining',
             'closure':'closure','cut':'cut','care':'care','season':'season','fabric_feel':'fabric_feel',
             'composition':'composition','wholesale':'wholesale','inspection':'inspection_policy','payment':'payment',
             'delivery_time':'delivery_time','delivery':'delivery_fee','location':'shop_address',
             'photo_source':'inspection_policy'}
    fields=[mapping[t] for t in sales_answers.topics(text) if t in mapping]
    clean=customer_copy.normalized(text)
    if re.search(r'عرض\s*(?:ال)?فخذ|فخذ.{0,12}(?:شكد|كم|عرض)', clean):
        fields = [field for field in fields if field != 'width'] + ['thigh_width']
    from .photo_orders import refers_to_sent_choices
    if refers_to_sent_choices(clean):
        fields = [field for field in fields if field not in {'colors', 'sizes'}]
    if quoted_offer_quantity(clean) or re.search(r'(?:القطعتين|\d+\s+قطع)\s+\d+\s+(?:وي|ويا|مع)\s+التوصيل|'
                                                r'اذا\s+على\s+(?:عشر[هة]|عشرين|\d+)', clean):
        fields.append('price')
    if 'wholesale' in fields and 'price' in fields:
        fields.remove('price')
    if 'colors' in fields and refers_to_photo_colors(clean):
        fields.remove('colors')
    if any(re.fullmatch(r'(?:(?:و\s*)?(?:هذا|هاذا|هاي|هذي|هذه)\s+)?(?:شكد|اشكد|جكد|بشكد|بيش|بكم)'
                        r'(?:\s+(?:هذا|هاذا|هاي|هذي|هذه|هالموديل|(?:ال)?سعر[هة]?))?[ .،؟?]*', line.strip())
           for line in clean.splitlines()):
        fields.append('price')
    if weight_limit_question(clean) or re.search(r'(?:يلبس|يناسب|يرهم).{0,12}(?:يا|أي|اي)\s*وزن', clean):
        fields.append('sizes')
    if re.search(r'\bhow\s+(?:much|many|men(?:y)?)\b|(?<!\w)(?:شكد|اشكد|جكد)\s+(?:راح\s+)?يسو[يى](?!\w)', clean):
        fields.append('price')
    if (re.search(r'(?<!\w)واصل(?:ات|ين|[هة])?(?!\w)', clean)
            and re.search(r'شكد|شگد|اشكد|كم|بيش|بكم|بشكد|سعر|حساب|قطعتين|\d+', clean)
            and not re.search(r'ما\s*وصل|مو\s*واصل|ما\s*واصل|مت[ىي]\s+يوصل|يمت[هةى]\s+يوصل', clean)):
        fields.extend(['price', 'delivery_fee'])
    if re.search(r'(?<!\w)(?:اكو|بي[ها]?|شنو|يا|عدكم|عندكم)\s*(?:لاوان|لاوات|الون)(?!\w)', clean):
        fields.append('colors')
    if re.search(r'(?:شوي\s+|تجي|يجي|يكون|لو|باللبس).{0,14}(?:راه[ييةه]+|ض[يي]?ك[هة]?|ضيق[هة]?)|'
                 r'(?:راه[ييةه]+|ضيق[هة]?)\s+(?:كلش|باللبس)', clean):
        fields.append('cut')
    from .contact import checkout_inspection_question
    if any(checkout_inspection_question(line) for line in clean.splitlines()):
        fields.append('inspection_policy')
    if re.search(r'(?:ال)?توصيل\s+(?:بلاش|مجاني)|(?:بلاش|مجاني)\s+(?:ال)?توصيل', clean):
        fields.append('delivery_fee')
    if re.search(r'(?:يمت[هةى]|شوكت|اشوكت|مت[ىي]|كم\s+يوم)\s+(?:توصل|يوصل|التوصيل|توصيل)|'
                 r'توصيل\s+(?:ا?شوكت|يمت[هةى]|مت[ىي])', clean):
        fields.append('delivery_time')
        if not re.search(r'سعر|اجور|اجر[هة]|كلف|شكد|بكم|مجاني|بلاش|فلوس|كم\s+(?:دينار|الف)', clean):
            fields = [field for field in fields if field != 'delivery_fee']
    if re.search(r'صناعته|صناعتها|منشا|صيني\s*لو\s*تركي|تركي\s*لو\s*صيني',clean):fields.append('origin')
    if re.search(r'بس\s*هو.{0,20}(?:جوار|جنط)|تجي.{0,20}(?:وياه|هديه)',clean):fields.append('composition')
    if any(comes_with_question(line) for line in clean.splitlines()):fields.append('composition')
    return list(dict.fromkeys(fields))


_EXTRA_PIECE = r'(?:ال)?(?:ترواك|تراوك|جاكيت|قمصل|ستر|بلوز|بوليرو|بولير|فرو|بنطرون|بنطلون|كولون|شال|حزام|جوار|جنط|طاقي|شفق)\w*'


def comes_with_question(clean):
    """«الفستان وياه جاكيت؟»: only the card can say what comes with a piece; a guess here loses the sale."""
    return bool(re.search(rf'(?<!\w)(?:(?:وياه|وياها|معاه|معاها)\s+(?:هم\s+)?{_EXTRA_PIECE}|{_EXTRA_PIECE}\s+(?:هم\s+)?(?:وياه|وياها|معاه|معاها))(?!\w)', clean)
                and not re.search(r'اريد|نريد|احتاج|ثبت|احجز|حجز|طلب|طالب|ضيف|اخذ|ناخذ|دز|شوف|سعر|شكد|بيش|بكم|توصيل|فحص|قياس|عمر|سن[هةت]|موديل|اكو|متوفر|عدكم|عندكم|\d', clean))


def quoted_offer_quantity(text):
    """Read «هي ٢ ب٢٥؟» or «أربعة ب40» as a quote question without using the stated price."""
    clean = customer_copy.normalized(text)
    match = re.search(
        r'^\s*(?:(?:هي|يعني|العرض)\s+)?([2-9]|1\d|20|قطعتين|اثنين|ثنين|ثلاث[هة]?|اربع[هة]?|خمس[هة]?|ست[هة]?)'
        r'\s+بـ?\s*\d{2,6}(?:\s+الف)?\s*[؟?]?\s*$',
        clean, re.M,
    )
    if not match:
        return None
    token = match[1].rstrip('هة')
    if token.isdigit():
        return int(token)
    return {'قطعتين': 2, 'اثنين': 2, 'ثنين': 2, 'ثلاث': 3, 'اربع': 4, 'خمس': 5, 'ست': 6}.get(token)


def refers_to_photo_colors(clean):
    return bool(re.search(r'(?<!\w)نفس\s+(?:(?:هاي|هذي|هذه|هذني)\s+)?(?:ال)?الوان'
                          r'|(?:صور[هة]|الوان).{0,20}(?:قصدي|اقصد)', clean)
                and not re.search(r'متوفر|موجود|شنو\s+(?:ال)?الوان|يا\s*لون', clean))


def weight_limit_question(text):
    return bool(re.search(r'(?:اعلى|اقصى|اكثر|اكبر)\s+وزن|(?:لحد|حدود)\s+(?:كم|شكد)\s+(?:وزن|كيلو)', text))


def only_same_day_question(text):
    from .intent import constraint, purchase_selected
    from ..sales_playbook import human_requested
    return (sales_answers.same_day_delivery(text) and not human_requested(text)
            and not purchase_selected(text) and not constraint(text)
            and set(requested_fields(text)) <= {'delivery_time'})


def alternatives(catalog,focus,text, *, requested=False, limit=5, history_text='', excluded_categories=(), rejected_colors=()):
    clean=customer_copy.normalized(text)
    if not requested and not re.search(r'بديل|موديل\s*ثاني|موديلات\s*اخر|غير\s*موديل',clean):return None
    from .. import catalog_profile, product_variants
    from ..product_albums import stock_state
    from ..product_links import _audience, _category
    source=catalog.get(focus) if focus else {}
    requested_cats = catalog_profile.query_types(text)
    excluded_cats = set(catalog_profile.excluded_types(text)) | set(excluded_categories or ())
    rej_colors = set(rejected_colors or ())
    category = _category(source) if source else catalog_profile.query_type(text)
    if category in excluded_cats:
        category = ''
    requested_aud = catalog_profile.query_audience(text) or catalog_profile.query_audience(history_text)
    age_years = product_variants.child_age(text)
    if age_years is None and history_text:
        age_years = product_variants.child_age(history_text)
    age_label = (f'{int(age_years) if float(age_years).is_integer() else age_years} سنوات'
                 if age_years is not None else '')
    wanted='صيف' if 'صيف' in clean else 'شتو' if 'شتو' in clean else None
    length=product_fact(source,'length') if 'الطول' in clean else None
    def _effective_source_aud(prod):
        aud = prod.get('audience')
        # Kids age-mode items (e.g. P038 فستان كروهات 2-6 سنوات) mistakenly tagged 'women'
        # must search 'girls' alternatives instead of returning zero kids alternatives!
        if aud == 'women' and prod.get('selection_mode') == 'age':
            return 'girls'
        return aud

    source_aud = _effective_source_aud(source)

    def _scan(strict_cat, use_requested_cats=True):
        found = []
        for product in catalog.products.values():
            if product['product_id']==focus or product.get('status','active')!='active' or stock_state(product)!='available':continue
            cand_fam = catalog_profile.effective_family(product)
            if excluded_cats and (cand_fam in excluded_cats or _category(product) in excluded_cats):
                continue
            if rej_colors:
                cand_colors = set(product_variants.colors(product.get('colors')))
                if cand_colors and cand_colors <= rej_colors:
                    continue
            if strict_cat:
                if use_requested_cats and requested_cats:
                    if cand_fam not in requested_cats and _category(product) not in requested_cats:
                        continue
                elif category and _category(product) != category:
                    continue
            if not strict_cat and source.get('selection_mode') and product.get('selection_mode') != source.get('selection_mode'):continue
            if requested_aud:
                cand_aud = _audience(product)
                if cand_aud and not catalog_profile.compatible_audience(cand_aud, requested_aud):
                    continue
            elif source_aud and product.get('audience') not in (None, '', source_aud, 'all', 'unisex', 'children'):
                continue
            if age_label and product.get('selection_mode') == 'age':
                if product_variants.order_choice_error(product, 'size', age_label):
                    continue
            season=product_fact(product,'season')
            if wanted and (not season or wanted not in season['value']):continue
            candidate_length=product_fact(product,'length')
            if length and (not candidate_length or candidate_length['value']!=length['value']):continue
            found.append({k:product.get(k) for k in ('product_id','reply_category','product_type_label','colors','sizes','price','offer')})
        return found
    matches = _scan(strict_cat=True, use_requested_cats=bool(requested_cats))
    if not matches and requested_cats:
        matches = _scan(strict_cat=True, use_requested_cats=False)
    if not matches and (source.get('selection_mode') == 'age' or age_label) and not requested_cats:
        matches = _scan(strict_cat=False, use_requested_cats=False)
    return dict(matches=matches if limit is None else matches[:limit],searched=True,requested_season=wanted,same_length=bool(length))


def choice_alternatives(catalog,feedback):
    """Offer only catalog alternatives that accept the rejected selection."""
    from ..product_albums import stock_state
    source=catalog.get(feedback['product_id']);matches=[]
    requested=feedback.get('requested')
    if requested is None:return dict(matches=[],searched=False)
    source_aud = 'girls' if (source.get('audience') == 'women' and source.get('selection_mode') == 'age') else source.get('audience')

    def _collect(strict_type):
        found = []
        for product in catalog.products.values():
            if product['product_id']==source['product_id'] or product.get('status','active')!='active':continue
            if stock_state(product)!='available' or product.get('selection_mode')!=source.get('selection_mode'):continue
            if strict_type and source.get('product_type') and product.get('product_type')!=source['product_type']:continue
            if source_aud and product.get('audience') not in (source_aud, 'all', 'unisex', 'children', '', None):continue
            line=dict(product_id=product['product_id'],size_system=product.get('size_system') or 'legacy',quantity=1,color='',size='')
            line[feedback['field']]=requested
            try:catalog.validate(line)
            except ValueError:continue
            found.append(dict(product_id=product['product_id'],label=customer_copy.reply_category(product) or 'موديل ثاني',
                              sizes=product.get('sizes'),colors=product.get('colors'),price=product.get('price')))
        return found
    matches = _collect(strict_type=True)
    if not matches and (feedback.get('field') == 'age_months' or (
            feedback.get('field') == 'size' and source.get('selection_mode') == 'age')):
        matches = _collect(strict_type=False)
    return dict(matches=matches[:5],searched=True,requested=requested,never_substitute_without_consent=True)
