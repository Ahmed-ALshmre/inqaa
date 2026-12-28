"""Verified inputs and output checks for generated sales wording."""
import re

from .. import checkout, customer_copy, product_variants
from .intent import rejected_colors


SLOT = re.compile(r'\{\{([a-z_]+)\}\}')
RAW_MONEY = re.compile(
    r'\d[\d,.٬٫]*\s*(?:الف|الاف|دينار)|(?<!\w)(?:الفين|الفان)(?!\w)|'
    r'(?<!\w)(?:عشر(?:ين|ون|[هة])|[ثت]لاثين|اربعين|خمسين|ستين|سبعين|ثمانين|تسعين|'
    r'واحد|ثلاث|اربع|خمس|ست|سبع|ثمان|تسع|مي[هة]|مائ[هة])\s+(?:الف|الاف|دينار)(?!\w)'
)
FREE_SIZE_WORDS = re.compile(r'فري\s*سايز|free\s*size|(?:ال)?(?:قياس|مقاس)\s+(?:ال)?موحد')
WEIGHT_UNIT = re.compile(r'(?<![^\W\d])(?:كيلو\s*[غج]رام|كغم|كجم|kg)(?!\w)', re.IGNORECASE)
WEIGHT_RANGE = re.compile(r'(\d+(?:[.٫]\d+)?)\s*كيلو\s*(إلى|الى|لحد|لغاية|[-–—])\s*(\d+(?:[.٫]\d+)?)\s*كيلو(?!\w)')


_PARENS_MONTHS_RE = re.compile(r'\s*\(\s*(?:1[2-9]|[2-9]\d|1\d{2})\s*(?:شهر|اشهر|أشهر)\s*\)')
_BARE_YEAR_MONTHS_RE = re.compile(r'(?<!\d)(12|24|36|48|60|72|84|96|108|120)\s*(?:شهر|اشهر|أشهر)(?!\w)')
_MONTH_RANGE_RE = re.compile(r'(?<!\d)(\d{1,3})(\s*(?:شهر|اشهر|أشهر))?(\s*(?:إلى|الى|لحد|[-–—])\s*)(\d{1,3})(\s*(?:شهر|اشهر|أشهر))(?!\w)')
_YEAR_MONTHS_MAP = {
    '12': 'سنة', '24': 'سنتين', '36': '3 سنوات', '48': '4 سنوات', '60': '5 سنوات',
    '72': '6 سنوات', '84': '7 سنوات', '96': '8 سنوات', '108': '9 سنوات', '120': '10 سنوات',
}


def format_delivery_time(window, *, suffix=''):
    """Format store delivery_time policy without duplicating 'التوصيل' (e.g. avoid 'التوصيل عادةً التوصيل خلال...')."""
    text = str(window or '').strip(' .،')
    if not text:
        return ''
    norm = checkout.normalized(text)
    prefix = '' if norm.startswith('التوصيل') else 'التوصيل عادةً '
    tail = f' {suffix}' if suffix else ''
    return f'{prefix}{text}{tail}.' if not suffix else f'{prefix}{text}{tail}'


def _years_wording(text):
    return _BARE_YEAR_MONTHS_RE.sub(lambda m: _YEAR_MONTHS_MAP.get(m[1], m[0]), text)


def natural_weight_wording(text):
    """Use the spoken unit once per range, and keep kids age labels in natural Iraqi years."""
    text = WEIGHT_UNIT.sub(lambda match: (' ' if match.start() and text[match.start() - 1].isdigit() else '') + 'كيلو', text)
    text = WEIGHT_RANGE.sub(r'\1 \2 \3 كيلو', text)
    text = re.sub(r'((?:قماش(?:ه|ها)?|القماش)(?:\s+(?:ال)?(?:تنور[ةه]|فستان|قميص|بنطرون|بنطلون))?)'
                  r'\s+(?:ال)?خام(?:ة)?\s+', r'\1 ', text)
    text = re.sub(r'(?<!\w)(النمر|نمر|نمرة|نمره)(?=\s*(?:\d|من|متوفر))',
                  lambda match: 'القياسات' if match[1] == 'النمر' else 'قياسات' if match[1] == 'نمر' else 'قياس', text)
    text = _PARENS_MONTHS_RE.sub('', text)
    # «72 إلى 84 أشهر» is one range: both ends change unit together or neither does.
    pieces, end = [], 0
    for hit in _MONTH_RANGE_RE.finditer(text):
        low, high = int(hit[1]), int(hit[4])
        whole = low % 12 == high % 12 == 0 and 0 < low < high
        years = f'{low // 12}{hit[3]}{high // 12} ' + ('سنوات' if high <= 120 else 'سنة') if whole else hit[0]
        pieces += [_years_wording(text[end:hit.start()]), years]
        end = hit.end()
    text = ''.join(pieces) + _years_wording(text[end:])
    return re.sub(r'(?<!\w)كيلو(?:[ \t]+كيلو)+(?!\w)', 'كيلو', text)


def mentions_free_size(text):
    return bool(FREE_SIZE_WORDS.search(checkout.normalized(text)))


def quote_amounts(quote, compact=False):
    discount = quote.get('discount', 0)
    total = quote.get('total')
    fee = quote.get('delivery_fee')
    if 'total' not in quote and fee is not None:
        total = quote['product_total'] + fee
    if compact and total is not None:
        return {'total': total, **({'discount': discount} if discount else {})}
    amounts = {'subtotal': quote.get('base_product_total', quote['product_total'])}
    if fee is not None:
        amounts['delivery_fee'] = fee
    if discount:
        amounts['discount'] = discount
    if total is not None:
        amounts['total'] = total
    elif discount:
        amounts['discounted_subtotal'] = quote['product_total']
    return amounts


def render_amounts(parts, amounts):
    """Substitute the server's figures into model-authored prose."""
    seen = []
    rendered = []
    for part in parts:
        if part.get('type') != 'text':
            rendered.append(part)
            continue
        text = part['text']
        if amounts and RAW_MONEY.search(checkout.normalized(text)):
            raise ValueError('reply.money: use the approved amount tokens instead of writing numbers')

        def replace(match):
            name = match[1]
            if name not in amounts or name in seen:
                raise ValueError('reply.money: unknown or repeated amount token')
            seen.append(name)
            amount = amounts[name]
            if name == 'delivery_fee' and amount == 0:
                return 'مجاناً'
            return 'ألفين' if amount == 2000 else customer_copy.chat_amount(amount)

        has_free_fee = amounts.get('delivery_fee') == 0 and '{{delivery_fee}}' in text
        text = SLOT.sub(replace, text)
        # Prevent LLM prose like "{{unit_price}} ألف" from rendering as "17 ألف ألف".
        text = re.sub(r'(?<!\w)(ألف|الف|آلاف|الاف)\s+(?:ألف|الف|آلاف|الاف)(?!\w)', r'\1', text)
        text = re.sub(r'(?<!\w)دينار\s+دينار(?!\w)', 'دينار', text)
        if has_free_fee:
            free = r'(?:مجان(?:اً|ًا|ا)|مجاني[هة]?)'
            text = re.sub(rf'(?<!\w)({free})\s+{free}(?!\w)', r'\1', text)
        if '{{' in text or '}}' in text:
            raise ValueError('reply.money: malformed amount token')
        rendered.append(dict(part, text=text))
    # «قطعتين بـ٣٠ مع التوصيل» is complete: the total already contains the subtotal.
    if set(amounts) - set(seen) - ({'subtotal'} if {'total', 'delivery_fee'} <= set(seen) else set()):
        raise ValueError('reply.money: include every required amount token exactly once')
    return rendered


def next_options(product, question):
    if not product or not question:
        return []
    if question.endswith('.color'):
        return product_variants.colors(product.get('colors'))[:2]
    if question.endswith('.size') and product.get('selection_mode') not in {'age', 'weight'}:
        sizes = product_variants.size_data(product.get('sizes'))
        options = list(dict.fromkeys(sizes['labels'] + [str(value) for value in sizes['numbers']]))
        # A forced choice is only accurate when it covers the catalog.
        if not sizes['ranges'] and not sizes['weights'] and not sizes['years'] and len(options) <= 2:
            return options
    return []


def validate_next_step(parts, step):
    """Check the planned request in a question or a natural Iraqi imperative."""
    question = step['field']
    if not question:
        return
    texts = [part['text'] for part in parts if part.get('type') == 'text']
    marks = sum(len(re.findall(r'[؟?]+', text)) for text in texts)
    if not texts or marks > 1 or marks and not re.search(r'[؟?]+[^\w؟?]*$', texts[-1]):
        raise ValueError('reply.next_step: end with one request about the planned field')
    last = checkout.normalized(re.split(r'[؟?]', texts[-1])[0]).strip().rstrip('.!')
    last_bubble = checkout.normalized(texts[-1])
    last = re.split(r'[.!\n]', last)[-1]
    if not marks and not re.search(
            r'دز|ارسل|نط|عط|قولي|[گك]ولي|خبر|باقي|اختار|تختار|حدد|تحدد|شنو|شكد|وين|'
            r'يا\s*لون|اي\s*(?:لون|قياس|محافظ)|تحب|تريد|يناسب|نمشي|نكمل|موافق|نعتمد|تعتمد', last):
        raise ValueError('reply.next_step: make the next request clear')
    required = {
        'contact.phone': (r'رقم|موبايل|تلفون|هاتف',),
        'contact.address': (r'عنوان|منطق|وين.*(?:اوصل|نوصل|توصيل)',),
        'contact.details': (r'رقم|موبايل|تلفون|هاتف', r'عنوان|منطق'),
        'contact.province': (r'محافظ|مدين',),
        'quote.province': (r'محافظ|مدين',),
        'price.accept': (r'سعر|حساب|مجموع|عرض|يناسب|موافق|نكم[لّ]|نمشي|اوك[ي]?',),
        'delivery_deadline.accept': (r'يناسب|نثبت|نكمل|موافق|وقت|يوم|وجب|توافق|تحب|تريد',),
        'offer.quantity': (r'عرض|بكج|باكج|قطعت|ثنين|اثنين|تنوع|قطع',),
        'purchase_intent': (r'ثبت|حجز|نسجل|اكمل|نكمل|طلب|رتب|نعتمد|تعتمد|ناخذ|تاخذ|تحب|تريد',),
        'alternatives.photos': (r'صور|اشوف|تشوف|ادز|ارسل', r'بديل|بدائل|موديل|خيارات|سوتات|اطقم|ثاني|غير|الباقي'),
        'catalog.show_option': (r'صور|اشوف|تشوف|ادز|ارسل',),
        'product': (r'صور|سكرين|لقط|موديل|قطع[هة]|شنو\s+تدور|لبس|غرض|تشكيل|فستان|تراك|قماصل|قمصل|تنور|كيلوت|سوت|طقم|بناتي|ولادي|ياهو|واحد|بديل|عجب',),
        'photo.reference': (r'صور|سكرين|لقط|قطع[هة]|موديل|لون|تقصد',),
        'inventory.alternative': (r'بديل|(?:لون|قياس|موديل)\s+(?:ثاني|اخر|غير)|تحب|تريد|يناسب',),
    }
    if question == 'photo.reference' and step.get('known_album'):
        required[question] = (r'قطع[هة]|موديل|لون|تقصد|صور|واحد|عجب|ياهو|ياهي|منهن|منهم|ثنين|سوي[هة]|سو[هة]|نكم[لّ]|نثبت',)
    field = question.rsplit('.', 1)[-1]
    if field == 'color' and question not in required:
        if not re.search(r'لون', last_bubble) and not set(step['options']).intersection(product_variants.colors(last_bubble)):
            raise ValueError('reply.next_step: ask about the color or its verified options')
    if field == 'size' and not re.search(r'قياس|مقاس|سايز|عمر|اعمار', last_bubble):
        if not any(re.search(r'(?<!\w)' + re.escape(checkout.normalized(option)) + r'(?!\w)', last_bubble)
                   for option in step['options']):
            raise ValueError('reply.next_step: ask about the size or its verified options')
    if field == 'weight_kg' and not re.search(r'وزن|كيلو|كغم', last_bubble):
        raise ValueError('reply.next_step: ask about the weight for this model')
    check_text = last_bubble if question == 'contact.details' else last
    if not all(re.search(pattern, check_text) for pattern in required.get(question, ())):
        raise ValueError('reply.next_step: ask for ' + question + ' in the final question')


def checkout_question(field, gender, *, final_detail):
    labels = {'contact.phone': 'رقم الموبايل', 'contact.address': 'العنوان الكامل',
              'contact.province': 'المحافظة', 'contact.details': 'العنوان الكامل ورقم الموبايل'}
    if gender == 'female':
        request = 'باقي بس' if final_detail else 'دزّيلي'
        return f'عيوني، {request} {labels[field]} حتى أثبتلج الحجز 🌷'
    if gender == 'male':
        request = 'باقي بس' if final_detail else 'دزلي'
        return f'تدلل أخي، {request} {labels[field]} حتى أثبتلك الحجز 🌷'
    request = 'باقي بس' if final_detail else 'دزّولنا'
    return f'عيوني، {request} {labels[field]} حتى أثبت الحجز 🌷'


def fact_recovery_parts(context):
    """Render independently verifiable answers when both writing attempts fail."""
    from .. import sales_answers, variant_inventory
    from . import hybrid_playbook

    if context['mode'] != 'continue' or context.get('provisional_photo'):
        return None
    question = context['question_field']
    photo = context.get('photo_clarification')
    if photo:
        matched_products = photo.get('matched_products') or []
        if len(matched_products) >= 1:
            items = matched_products[:8]
            avail_items = [item for item in items if item.get('stock') == 'available'
                           and not str(item.get('age_answer') or '').startswith('ما ')]
            out_lines = []
            for item in items:
                status = 'متوفر' if item.get('stock') == 'available' else 'للأسف مخلص حالياً'
                price_part = f" ({item['price_summary']})" if item.get('price_summary') and item.get('stock') == 'available' else ''
                if item.get('stock') == 'available' and 'sizes' in photo.get('requested_fields', []) and item.get('sizes'):
                    price_part = '، ' + item['sizes'] + (price_part if 'price' in photo['requested_fields'] else '')
                if item.get('age_answer'):
                    status = item['age_answer']
                    if status.startswith('ما '):
                        price_part = ''
                    elif item.get('price_summary'):
                        price_part = f" ({item['price_summary']})"
                prefix = (f"رقم {item['photo_number']}، "
                          if photo.get('missing_photo_numbers') and not photo.get('native_reply_per_photo') else '')
                out_lines.append(f"{prefix}{item['name']} {status}{price_part}." if prefix else f"{item['name']}: {status}{price_part}.")
            if not avail_items and any(item.get('age_answer') for item in items):
                closing = 'تحبين أقترحلج موديلات ثانية متوفرة لنفس العمر؟'
            elif not avail_items:
                closing = 'للأسف هالقطع مخلصة حالياً، تحبين أقترحلج موديلات ثانية متوفرة بنفس العمر أو القياس؟'
            elif len(avail_items) == 1:
                closing = f"تحبين نكمّل على {avail_items[0]['name']} المتوفر؟"
            else:
                closing = 'أي واحد منهم عجبج أكثر أو تحبين تاخذيهم سوية بنفس التوصيل؟'
            if photo.get('per_model_photos') and len(items) >= 2:
                parts = [dict(type='text', text=line) for line in out_lines]
                parts.append(dict(type='text', text=closing))
                return parts
            out_lines.append(closing)
            return [dict(type='text', text='\n\n'.join(out_lines))]
        if photo.get('possible_product'):
            text = f"تقصدين {photo['possible_product']}؟"
        elif photo.get('multiple'):
            text = 'وصلتني الصور عيوني، يا قطعة منهم تقصدين بالضبط؟'
        elif photo.get('unreadable'):
            text = 'ممكن اسم القطعة أو رابطها حتى ألكالج الموديل؟'
        else:
            text = 'وصلتني الصورة عيوني، بس گليلي اسم الموديل أو وصفه حتى أتأكدلج منه؟'
        parts = [dict(type='text', text=text)]
        if photo.get('quantity_quote') and 'delivery_fee' in context['amounts']:
            parts.insert(0, dict(type='text', text='التوصيل {{delivery_fee}}.'))
        return parts

    requested = set(context.get('requested_fields', ()))
    facts = {fact['field']: fact['value'] for fact in context.get('facts', ())}
    progress = context.get('progress', {})
    amounts = context['amounts']
    lines, covered = [], set()
    labels = {
        'fabric': 'قماشه', 'length': 'طوله', 'width': 'عرضه',
        'sizes': 'القياسات', 'colors': 'الألوان', 'delivery_time': 'التوصيل عادةً',
        'shop_address': 'عنوان المحل',
    }
    plain_facts = {'payment', 'inspection_policy', 'stretch', 'cut', 'lining', 'closure', 'care',
                   'season', 'fabric_feel', 'composition', 'origin'}
    fit = progress.get('fit')
    fit_stock = context.get('value_facts', {}).get('fit_availability', {}).get('stock')
    message = context['customer_message']
    if fit and ('sizes' in requested or sales_answers.fit_question(message) or not fit['within_catalog_range']):
        if not fit['within_catalog_range']:
            lines.append('حبيبتي هالقياس للأسف ما يرهمج بهالموديل، بس تدللين نكدر نشوفلج غيره يناسبج.')
        elif fit_stock == 'available' and not context.get('variant_stock_feedback'):
            lines.append('إي عيني، القياس اللي يرهمج متوفر ويطلع كلش مرتب عليج.')
        else:
            lines.append('وزنج ضمن القياس اللي يرهم بهالموديل عيوني.')
        covered.add('sizes')
    feedback = context.get('business_feedback') or {}
    inventory = context.get('variant_stock')
    selected = product_variants.requested(message)
    selected_color = selected['colors'][0] if len(selected['colors']) == 1 else ''
    selected_size = selected['sizes'][0] if len(selected['sizes']) == 1 else ''
    if progress.get('selection_recorded') and selected_color and not feedback and not context.get('stock_conflict'):
        if not requested and not rejected_colors(message):
            lines.append(f'عاش ذوقج عيوني، اختيار اللون {selected_color} كلش حلو ومرتب.')
    if feedback and feedback.get('field') in {'color', 'size'} and feedback.get('requested'):
        selected_value = customer_copy.fact(feedback['requested'])
        if selected_value:
            label = 'اللون' if feedback['field'] == 'color' else 'القياس'
            lines.append(f'حبيبتي {label} {selected_value} للأسف مخلص بهالموديل حالياً.')
            if feedback.get('kind') == 'palette':
                available = customer_copy.fact(feedback.get('available') or '')
                if available and not feedback.get('reply_to_contact'):
                    lines.append(f'المتوفر {available}.')
            # Only suppress printing available colors/sizes when customer did NOT explicitly ask for them!
            if not re.search(r'شنو|ايش|يا\s*(?:ال)?(?:الوان|اعمار|قياسات)|المتوفر', checkout.normalized(message)):
                covered.add('colors' if feedback['field'] == 'color' else 'sizes')
    if ('availability' in sales_answers.topics(message) and selected_color and selected_size
            and not context.get('stock_conflict') and {'colors', 'sizes'}.issubset(requested)):
        known = inventory is not None or context.get('catalog_stock') == 'out'
        matching = False
        if inventory:
            matching = any(variant_inventory.color_key(row['color']) == variant_inventory.color_key(selected_color)
                           and row['size'].casefold() == selected_size.casefold() for row in inventory['available'])
        elif context.get('catalog_stock') == 'available':
            colors = product_variants.colors(facts.get('colors'))
            sizes = product_variants.size_data(facts.get('sizes'))
            known = bool(colors and ((sizes['numbers'] or sizes['ranges']) if selected_size.isdigit() else sizes['labels']))
            matching = known and selected_color in colors and not product_variants.order_choice_error(
                {'sizes': facts['sizes']}, 'size', selected_size)
        if known:
            status = 'موجود' if matching and not feedback else 'ما متوفر'
            lines.append(f'{selected_color} بقياس {selected_size} {status}.')
            covered.update({'colors', 'sizes'})
    if context.get('catalog_stock') == 'out' and question == 'alternatives.photos':
        lines.append('حبيبتي هالموديل للأسف مخلص حالياً.')
        covered.update({'sizes', 'colors'})
    if hybrid_playbook.is_inspection_risk_question(message) or hybrid_playbook.is_photo_trust_question(message):
        zero_risk = hybrid_playbook.deterministic_inspection_risk_line(context.get('policies'))
        if zero_risk:
            lines.append(zero_risk)
            covered.update({'inspection_policy', 'payment'})
    elif hybrid_playbook.is_size_hesitation_question(message):
        lines.append(hybrid_playbook.deterministic_size_hesitation_line(context.get('policies')))
    if (context.get('price_request') or re.search(
            r'ما\s*بي\s*مجال|مابي\s*مجال|تخفيض|تحفيض|تحفييض|سوي\s+مجال|نزل\w*\s+السعر|مو\s*غالي|غالي\s*(?:هواي|كلش)?|توصيل\s*مجاني',
            checkout.normalized(message))) and not any('ثابت' in ln or 'عرض' in ln or 'تخفيض' in ln for ln in lines):
        lines.append('حياتي الأسعار ثابتة ونازلة أصلاً بالتخفيض والكمية كلش محدودة، استغلي العرض قبل لا يخلص 🌷')
    elif re.search(r'(?:انتظر|متاني[هة]?|متانين)\s+(?:ال)?راتب|بعد\s+(?:يومين|[23]\s*ايام)', checkout.normalized(message)) and not lines:
        lines.append('حياتي التوصيل أصلاً ياخذ 24 ساعة ليومين والدفع عند الاستلام، تكدرين تختارين هسه وتدفعين من توصلج 🌷')
    for field in context.get('requested_fields', ()):
        value = facts.get(field)
        if field in covered or not isinstance(value, str) or len(value) > 215 or field == 'sizes' and value == 'none':
            continue
        if field == 'fabric':
            lines.append(f'قماشه {value} مرتب كلش، وعندج حق الفحص كدام المندوب قبل الدفع 🌷')
        elif field == 'shop_address':
            lines.append(value.rstrip('.') + ' 🌷')
        elif field == 'delivery_time':
            lines.append(format_delivery_time(value))
        elif field == 'sizes':
            if str(question).startswith('contact.') and re.search(r'احجز|ثبتي', checkout.normalized(message)) and not re.search(r'[؟?]|شكد|شنو|متوفر', message):
                continue
            lines.append(f'القياسات المتوفرة {value} عيوني 🌷')
        elif field in labels:
            lines.append(f'{labels[field]} {value}.')
        elif field in plain_facts:
            lines.append(value.rstrip('.') + '.')
        else:
            continue
        covered.add(field)

    if amounts:
        price_unit = progress.get('price_unit_quantity') or 1
        piece_label = 'القطعة' if price_unit == 1 else f'البكج ({price_unit} قطع)'
        offer_qty = context.get('promotion_quantity')
        is_clearance = bool((context.get('current_product') or {}).get('clearance'))
        clearance_tag = ' بالتصفية' if is_clearance else ''
        price_lines = {
            'unit_price': (f'سعر {piece_label} {{{{unit_price}}}}{clearance_tag} عيوني.'
                           if 'total' in amounts else
                           f'سعر {piece_label} {{{{unit_price}}}}{clearance_tag} عيوني، والدفع عند الاستلام بعد الفحص كدام المندوب.'),
            'offer_total': (f'وعليه عرض {offer_qty} قطع بـ{{{{offer_total}}}} بنفس التوصيل.'
                            if offer_qty != 2 else 'وعليه عرض القطعتين بـ{{offer_total}} بنفس التوصيل، يطلع عليج أوفر 🌷'),
            'subtotal': f'سعر القطع {{{{subtotal}}}}{clearance_tag} عيوني.',
            'discount': 'والخصم {{discount}}.',
            'delivery_fee': ('التوصيل {{delivery_fee}}.' if 'total' in amounts else
                             'التوصيل {{delivery_fee}} لكل المحافظات مع حق الفحص كدام المندوب.'),
            'total': 'المجموع {{total}} مع التوصيل، والدفع عند الاستلام بعد الفحص 🌷',
            'discounted_subtotal': 'سعر القطع بعد الخصم {{discounted_subtotal}}.',
            'alternative_price': 'وسعر البديل {{alternative_price}}.',
        }
        if amounts.keys() - price_lines.keys():
            return None
        g_price = context.get('customer_gender') or 'female'
        base_key = 'subtotal' if 'subtotal' in amounts else ('unit_price' if 'unit_price' in amounts else None)
        if (base_key and {'delivery_fee', 'total'} <= amounts.keys() and not amounts.keys() - {base_key, 'delivery_fee', 'total', 'offer_total'}
                and amounts.get('delivery_fee') != 0 and 'offer_total' not in amounts):
            # Warm one-breath sales math instead of three dry itemized lines (staff style: short + closing hook).
            opener = 'حسابك بسيط أخي' if g_price == 'male' else 'حسابج بسيط عيوني'
            payer = 'تفحصها' if g_price == 'male' else 'تفحصينها'
            norm_msg_pr = checkout.normalized(message)
            is_multi_qty = bool(
                base_key == 'subtotal' and re.search(r'قطعتين|قطع|ثنين|اثنين|ثنتين|[2-9]\s*(?:قطع|تراك|قمصل|فستان|سوت|طقم|بدل)', norm_msg_pr)
            )
            item_lbl = 'القطع' if is_multi_qty else 'القطعة'
            lines.append(
                f'{opener}: {item_lbl} {{{{{base_key}}}}}{clearance_tag} + التوصيل {{{{delivery_fee}}}} = '
                f'{{{{total}}}} واصلة لباب البيت 🌷 والدفع عند الاستلام بعد ما {payer} كدام المندوب.'
            )
            covered.update({'price', 'delivery_fee'})
        else:
            lines.extend(price_lines[field] for field in price_lines if field in amounts)
            if amounts.keys() - {'delivery_fee'}:
                covered.add('price')
            if 'delivery_fee' in amounts:
                covered.add('delivery_fee')

    asks = {
        'product': 'حبيبتي دزّيلي صورة الموديل اللي عجبج حتى أشوفلج تفاصيله وتوفره فوراً؟',
        'quote.province': 'لأي محافظة التوصيل عيوني؟',
        'price.accept': 'ها عيوني، يناسبج هالحساب حتى نكمّل الحجز؟',
        'delivery_deadline.accept': 'إذا يناسبج هالوقت نثبتلج الحجز عيوني؟ 🌷',
        'offer.quantity': 'تحبين تاخذين قطعة وحدة لو تستفادين من عرض القطعتين بنفس التوصيل؟',
        'purchase_intent': 'تحبين نثبتلج الحجز هسه قبل ما يخلص القياس؟',
        'alternatives.photos': 'تحبين أدزلج صور موديلات بديلة متوفرة تعجبج؟',
        'catalog.show_option': 'تحبين أدزلج صورته تشوفين شكله وتفاصيله؟',
        'inventory.alternative': 'تحبين أشوفلج لون أو قياس ثاني متوفر يناسبج؟',
        'alternative.color': 'شنو اللون اللي ببالج حتى أشوفلج خيار قريب؟',
    }
    by_field = {'color': 'يا لون عجبج أكثر حتى نعتمدلج إياه؟', 'size': 'شنو القياس اللي يناسبج عيوني؟',
                'weight_kg': 'شكد الوزن تقريباً حتى أختارلج القياس المضبوط؟',
                'age_months': 'فدوة شكد عمر الطفل حتى أشوفلج القياس المضبوط إله؟'}
    clean_msg = checkout.normalized(message)
    is_male_correction = bool(re.search(
        r'(?:انا|اني|آني)\s+(?:رجال|رجل|ولد|شاب|ابو)|(?:يا\s*)?يمعود|مو\s+(?:بنت|بنية|مره)',
        clean_msg,
    ))
    gender = 'male' if is_male_correction else 'female'
    if is_male_correction and not any('العذر' in ln for ln in lines):
        lines.append('العذر منك أخي الغالي، حقك علينا وتدلل بأي وقت 🌷')
    action_res = context.get('action_results') or {}
    if question == 'product' and action_res.get('photos_attached'):
        ask = ('تحبين نثبتلج هالموديل حياتي؟ 🌷'
               if action_res.get('photos_attached_count') == 1
               else 'يا موديل عجبج أكثر من هذني حياتي؟ 🌷')
    elif question and question.startswith('contact.'):
        ask = checkout_question(question, gender, final_detail=question != 'contact.details')
    else:
        field_leaf = (question or '').rsplit('.', 1)[-1]
        cur_prod = context.get('current_product') or {}
        if field_leaf == 'color' and len(product_variants.colors(cur_prod.get('colors'))) <= 1:
            ask = by_field['age_months'] if cur_prod.get('size_system') == 'age' else by_field['size']
        elif field_leaf == 'size' and cur_prod.get('size_system') == 'age':
            ask = by_field['age_months']
        else:
            ask = asks.get(question) or by_field.get(field_leaf)
        if not ask and (question or '').startswith('alternative.') and feedback:
            ask = 'تحبين أراويج موديل ثاني متوفر يناسبج؟'
    if feedback.get('kind') == 'palette' and feedback.get('reply_to_contact') and question and question.endswith('.color'):
        ask = f"بدال {feedback['requested']} يا لون تختارين عيوني؟"
    unanswered = requested - covered
    if question == 'quote.province':
        unanswered.discard('delivery_fee')
    if question == 'product' or (question is None and progress.get('product_unresolved')):
        if re.search(r'(?:كيف|شلون)\s+(?:يمكنني|اكدر|اطلب).{0,25}(?:احجام|قياسات|مختلف|طلب)|طلب\s+(?:ال)?ملابس\s+باحجام', clean_msg) and not lines:
            lines.append('تدللين عيوني، تكدرين تطلبين أكثر من قياس أو موديل بنفس الطلب ونفس التوصيل 🌷')
            covered.update({'sizes', 'delivery_fee'})
            unanswered.discard('sizes')
        if re.search(r'هل\s+يمكنني\s+(?:اجراء|عمل)\s+عملي[ةه]\s+شراء|هل\s+يمكنك\s+التحقق\s+من\s+سعر', clean_msg) and not lines:
            lines.append('أهلاً وسهلاً عيوني نورتينا، تدللين بكل وقت 🌷')
            unanswered.discard('price')
        if progress.get('product_unresolved'):
            if 'shop_address' in requested and 'shop_address' not in covered:
                addr = (context.get('policies') or {}).get('shop_address') or (
                    'متجرنا إلكتروني (أونلاين فقط) والتوصيل متوفر لكل محافظات العراق مع حق الفحص قبل الدفع'
                )
                lines.append(addr.rstrip('.') + ' 🌷')
                covered.add('shop_address')
                unanswered.discard('shop_address')
            if re.search(r'(?:حجم|قياس(?:ات)?)\s+خاص|وزن\s*(?:كبير|خاص|فوق)', clean_msg) and not lines:
                if context.get('plus_size_available') is True:
                    lines.append('أكيد عيوني متوفرة عدنا موديلات بقياسات خاصة ومريحة باللبس 🌷')
                else:
                    lines.append('تدللين عيوني، خليني أتأكدلج من توفر القياس الخاص للموديل اللي ببالج 🌷')
                covered.add('sizes')
                unanswered.discard('sizes')
        unanswered.intersection_update({'inspection_policy', 'delivery_time', 'delivery_fee', 'payment', 'shop_address'})
        if question is None and progress.get('product_unresolved') and requested and not lines and not unanswered:
            lines.append('حبيبتي بس دزّيلي صورة الموديل اللي تقصدينه حتى أكلج تفاصيله وتوفره بالضبط 🌷')
    if re.search(r'عبالي\s+(?:ولادي|بناتي)|فكرت[هة]?\s+(?:ولادي|بناتي)', clean_msg) and not lines:
        want_aud = 'ولادي' if 'ولادي' in clean_msg else 'بناتي'
        lines.append(f'ولا يهمج عيوني، متوفرة عدنا موديلات {want_aud} كلش حلوة ومرتبة 🌷')
    quantity_reply = bool(re.search(
        r'(?<!\w)(?:قطع[ةه]\s*وا?حد[ةه]|قطعتين(?:\s+سو[ىيةه])?|وحد[ةه]\s*بس'
        r'|ا?ثنينه[نم]|ثنتينه[نم]|كله[نم]|اريده[نما]?|ثبت(?:ي|يلي)?|احجز(?:ي|يلي)?)(?!\w)',
        clean_msg,
    ))
    simple_confirm = bool(re.fullmatch(
        r'(?:اي|ايه|نعم|تمام|ماشي|اوكي?|اكيد|موافق[هة]?|صار)(?:\s+(?:حبيبي|حبيبتي|حبي|عيوني|عيني|عمري|حياتي|عفيه|فدو[هة]))*',
        clean_msg.strip(' .!؟?،🌷🌹❤🌸'),
    ))
    has_contact_snippet = bool(checkout.contact_fields(message, {}))
    if question == 'product' and not lines and not unanswered and not re.search(r'[A-Za-z0-9\u0600-\u06FF]', message):
        lines.append('أهلاً بيج عيوني، نورتينا 🌷')
    if (progress.get('contact_turn') or has_contact_snippet) and ask and not lines and not unanswered and not ask.startswith('من عيوني'):
        lines.append('وصلتني تفاصيلك أخي الغالي 🌷' if is_male_correction else 'من عيوني 🌷')
    if (quantity_reply or simple_confirm) and ask and not lines and not unanswered and not ask.startswith('من عيوني'):
        lines.append('من عيوني وتدللين 🌷')
    has_age_answer = product_variants.child_age(message) is not None
    if (has_age_answer or progress.get('selection_recorded')) and ask and not lines and not unanswered and not ask.startswith('من عيوني'):
        lines.append('من عيوني وتدللين 🌷')
    if unanswered or question and not ask or not (lines or ask and (
            requested or context.get('verified_photo_product_id') or progress.get('contact_turn')
            or has_contact_snippet or product_variants.weight_answer(message) or has_age_answer
            or progress.get('selection_recorded') or quantity_reply
            or simple_confirm or is_male_correction
            or (question and question.startswith('contact.')))):
        return None
    if ask:
        lines.append(ask)
    # Keep the same layout and amount checks as normal output.
    return [dict(type='text', text='\n\n'.join(lines))]
