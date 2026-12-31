"""The owner's reply style, applied to every answer wherever it was written.

Short stays short: a reply answers the customer's own number, tells the price once, ends with one easy
step, offers a fitting model when this one does not fit, and never invents scarcity or repeats a pet name.
Every fact comes from the product card, the stock and the cart; anything uncertain leaves the reply alone.
"""
import re

from .. import (catalog_profile, checkout, child_size_index, customer_copy, pricing, product_albums, product_variants,
                variant_inventory)
from . import hybrid_playbook, intent, objections
from .facts import weight_limit_question

# Quotes and receipts whose words are read back later: only pet names and scarcity may be touched.
_FIXED = ('album_total', 'two_children_quote', 'two_children_lines', 'two_children_check', 'service_reassurance', 'shown_piece_line',
          'checkout_net_line', 'offered_match_ids', 'proactive_offer', 'photo_offer_product')
_CONFIRMED = re.compile(r'^\s*تم\s+(?:تثبيت|تسجيل|حجز|تأكيد|تاكيد)')

_GARMENT = re.compile(r'(?<!\w)(?:ال)?(قمصل|كوت|قبوط|تراك|فستان|طقم|سوت|تنور|كيلوت|جاكيت|دشداش|قميص|بنطرون|بدل[هة]|حذاء|عبا)')
_PET = re.compile(r'(?<!\w)(?:(من\s+)عيوني(?:\s+وتدلل(?:ين)?)?|(?:حبيبتي|حياتي|عيوني|عمري|گلبي|غاليتي|أخي|اخي|عيني)'
                  r'(?:\s+(?:الغالي|الغالية|العزيز))?|و?تدلل(?:ين)?(?!(?:\s+\w+)?\s+ب[أا]ي\s+وقت))(?!\w)')
_NAME = re.compile(r'(?<!\w)(?:حبيبتي|حياتي|عيوني|عمري|گلبي|غاليتي|أخي|اخي|عيني)(?!\w)')
_SCARCE = tuple(re.compile(pattern) for pattern in (
    r'[\s،,]*و?علي(?:ه|ها)\s+طلب\s+(?:كلش\s+)?قوي(?:\s+كلش)?',
    r'[\s،,]*و?(?:ال)?كمي[هة]\s+(?:كلش\s+|جدا[ً]?\s+)?(?:محدود[هة]|قليل[هة])(?:\s+(?:كلش|جدا[ً]?))?(?:\s+بهذا\s+السعر)?(?:\s+وما\s+تتفوت)?',
    r'[\s،,]*استغلي?\s+العرض(?:\s+قبل\s+(?:لا|ما)\s+\w+)?',
    r'[\s،,]*(?:هسه\s+)?قبل\s+(?:لا|ما)\s+(?:يخلص|تخلص|يخلصن|ينفذ|تنفذ|ينفد)(?:\s+(?:ال|هال)?(?:قياس(?:ات)?|لون|كمي[هة]|موديل|عرض))?',
    r'[\s،,]*(?:و?قياسات\S*\s+)?بسرعة\s+(?:يخلص|تخلص|تمشي|يمشي)',
    r'[\s،,]*(?:و)?(?:بقت\s+)?(?:آخر|اخر)\s+(?:قطع[هة]?|حبات|حب[هة])(?:\s+من(?:ها|ه))?(?!\w)'))
_SIZES = re.compile(r'(?:و)?(?:القياسات\s+المتوفرة|المتوفر\s+من\s+القياسات)\s*[:：]?\s*(?P<sizes>[^.؟?!\n🌷🌸]{2,90})')
_LIMIT = re.compile(r'(?:اكبر|اصغر|اعلى|اقصى|اكثر|غير|شنو|شنهي)')
_YES_NO = re.compile(r'(?:هس[هة]\s+)?(?:تحبين|تحب|تريدين|تريد)\s+(?:نثبت|أثبت|اثبت|نحجز|أحجز|احجز)\S*'
                     r'(?:\s+(?:إياه|اياه|إياها|اياها|هالموديل|الحجز|الطلب|القطعة|حياتي|عيوني|حبيبتي|أخي|هس[هة]))*\s*[؟?]')
_AVAILABLE = re.compile(r'متوفر|موجود|(?<!\w)اكو(?!\w)|باقي')
_CONFIRMS = re.compile(r'(?<!ما\s)(?<!مو\s)(?<!غير\s)(?:متوفر|موجود)')
_DENIES = re.compile(r'(?:ما|مو|غير)\s*(?:متوفر|موجود|يلبس|تلبس|يرهم|يناسب)|(?<!\w)(?:مخلص|خلص|خلصت|نفذ)|(?<!\w)حده(?!\w)|اقصى\s+(?:عمر|وزن)')
_FAREWELL = re.compile(r'(?<!\w)باي\s+وقت(?!\w)')
_AGE_LIMIT = re.compile(r'(?<!\w)(?:لحد|لعمر|اكبر\s+قياس)(?!\w).{0,25}\d.{0,12}(?<!\w)(?:بس|فقط)(?!\w)')
_PAUSE = re.compile(r'(?<!\w)(?:افكر|بعدين|اراجع|اشوف\s+وارد|اسال|استشير|مشكور\w*|شكرا|اشكر\w*|اسف[هة]?|ازعاج|ممنون\w*|تسلم\w*|لا|ما\s*اريد|ما\s*عجبني|ما\s*مقبول|ما\s*(?:حبيت|يعجب)\w*|غالي\w*'
                    r'|(?:بس\s+)?(?:دا\s*)?(?:اتفرج|داشوف)|اشوف\s+بس|موظف\w*|شكوى|غلط|مرتجع|ارجاع|استبدال|تاخر\w*|ما\s*وصل\w*|وين\s+طلب\w*)(?!\w)')
_SERVICE = re.compile(r'(?<!\w)(?:و?[ان]عتذر|اسفين|اسفه|هالتاخير|هذا\s+التاخير|[ان]تابع|شركه\s+التوصيل|شركة\s+التوصيل|سجلت\s+ملاحظ)')
_ORDERED = re.compile(r'(?<!\w)(?:وصيت|طلبيت[يه]|طلبي(?:ه|تي)?\s+(?:ما|وين|شوكت|تاخر)|(?:صار|صارله|صارلي)\s+.{0,12}(?:يوم|ايام|اسبوع))')
_GREETING = re.compile(r'^(?:و?عليكم\s+السلام|السلام|اهلا|هلا|يا\s+هلا|مرحبا|مراحب|صباح|مساء)')
_GREETING_WORDS = re.compile(r'و?عليكم|السلام|ورحم[هة]|والرحم[هة]|الله|وبركاته|و?اهلا|و?سهلا|يا|هلا|بي[جكچ]|مرحبا|مراحب|صباح|مساء|النور|الخير'
                             r'|نورتينا|نورتنا|عيوني|حياتي|حبيبتي|اخي|عيني|والله')
_INSPECTION = re.compile(r'[،,\s]*(?:و)?(?:الدفع\s+عند\s+الاستلام\s+بعد\s+(?:الفحص|ما\s+تفحص\w*)[^.؟?!\n🌷]*'
                         r'|(?:مع|وبيها|وعندج|وعندك)\s+حق\s+الفحص[^.؟?!\n🌷]*)')
# The courier check exists because fit is never certain.
_GUARANTEE = re.compile(r'\s*و?مضبوط(?:ة|ه)?\s+(?:عليج|عليك|عليها|عليه|جدا[ً]?|جداً|لقياس(?:ج|ك|ها|ه)|لوزن(?:ج|ك|ها|ه))(?!\w)')
# A short yes or a named colour after we asked for the address: the sale is waiting for it.
_COMMITS = re.compile(r'(?:تم|تمام|اي|نعم|اوكي|اوك|صار|موافق[هة]?)(?:\s+(?:تم|تمام|عيني|عيوني|اخي))*')
_DELIVERY_ASK = re.compile(r'توصيل|يوصل|توصل|المد[هة]')
_AGE_ASK = re.compile(r'[^.!؟?\n🌷🌸]*شكد\s+عمر[^.!؟?\n]*[؟?]')
_ASKS_INSPECTION = re.compile(r'فحص|افحص|دفع|ادفع|استلام|ارجع|ترجع|مضمون|اخاف|خايف|نفس\s+الصور')


def _tidy(text):
    text = re.sub(r'[ \t]{2,}', ' ', text)
    text = re.sub(r'\s+([،,.!؟?])', r'\1', text)
    text = re.sub(r'[،,]\s*(?=[.!؟?])', '', re.sub(r'\s*[،,]\s*(?=[🌷🌸])', ' ', text))
    text = re.sub(r'([.!؟?])\s*\.', r'\1', text)
    return re.sub(r'^[\s،,.]+', '', text).rstrip(' ،,').strip()


def _has_words(text):
    return bool(re.search(r'\w', text or ''))


def one_pet_name(texts):
    """The first pet name stays, later ones go: «عيوني … عيوني» is how customers spot a machine."""
    seen, result = False, []
    # «تدلل أخي»: the name is the pet name, «تدلل» goes.
    named = any(_NAME.search(text) for text in texts)
    for text in texts:
        if _CONFIRMED.match(text):
            result.append(text)
            continue

        def keep(hit):
            nonlocal seen
            if seen or named and re.fullmatch(r'و?تدلل(?:ين)?', hit[0]):
                return ''
            seen = True
            # «من عيوني وتدللين» and «تدللين حبيبتي» are two pet names in one breath.
            return 'من عيوني' if hit[1] else hit[0]
        cleaned = _tidy(_PET.sub(keep, text))
        result.append(cleaned if _has_words(cleaned) else text)
    return result


def without_scarcity(text):
    cleaned = text
    for pattern in _SCARCE:
        cleaned = pattern.sub('', cleaned)
    if cleaned == text:
        return text
    cleaned = _tidy(cleaned)
    return cleaned if _has_words(cleaned) else ''


def nearly_gone(product, line):
    """True only when the warehouse itself counts one or two pieces of what the customer is choosing."""
    rows = [row for row in variant_inventory.choices(product or {})] if (product or {}).get('variant_stock') else []
    for key in ('color', 'size'):
        if (line or {}).get(key):
            rows = [row for row in rows if checkout.normalized(str(row.get(key) or '')) == checkout.normalized(str(line[key]))]
    try:
        return 0 < sum(int(row.get('quantity') or 0) for row in rows) <= 2
    except (TypeError, ValueError):
        return False


class Style:
    """Facts of one turn, then the rules in the order a sales person would think of them."""

    def __init__(self, *, message, state, catalog, policy, recent, gender, ages, size_told, photos=None):
        self.message, self.clean = message, checkout.normalized(message)
        self.state, self.catalog, self.policy = state, catalog, policy or {}
        self.recent, self.male = recent, gender == 'male'
        self.ages, self.size_told, self.photos = ages, size_told, photos
        self.pid = state.get('focus_product_id')
        self.product = catalog.products.get(self.pid) if self.pid else None
        self.line = next((row for row in state.get('cart') or [] if row.get('product_id') == self.pid), None)
        self.in_stock = bool(self.product) and product_albums.stock_state(self.product) == 'available'
        self.told = checkout.normalized(' '.join(p.get('text') or '' for p in recent[:6]))
        said = [round(float(age) * 12) for age in product_variants.child_ages(message)]
        self.asked_ages = said if len(said) == 1 else []
        self.weight = (product_variants.weight_answer(message) or {}).get('value')

    # facts -----------------------------------------------------------------
    def _word(self, female, male):
        return male if self.male else female

    def price(self):
        try:
            units, amount, _ = pricing.terms(self.product)
            tiers = dict(pricing.offer_tiers(self.product))
        except (ValueError, TypeError):
            return ''
        if units != 1 or not amount:
            return ''
        text = f'القطعة بـ{customer_copy.chat_amount(amount)}'
        if tiers.get(2):
            text += f' والقطعتين بـ{customer_copy.chat_amount(tiers[2])}، {self.saving(2 * amount - tiers[2])}'
        return text

    def saving(self, amount):
        return f"{self._word('توفّرين', 'توفّر')} {customer_copy.chat_amount(amount)}"

    def fits(self, product):
        """Whether the child or weight in question can wear it; None when the card cannot say."""
        ages = self.asked_ages or self.ages
        if ages and product.get('selection_mode') == 'age':
            return all(child_size_index.available_for_age(product, month) for month in ages)
        ranges = product_variants.weight_only_ranges(product) if product.get('selection_mode') == 'weight' else []
        if self.weight and ranges:
            return any(low <= float(self.weight) <= high for low, high in ranges)
        return None

    def colours(self):
        rows = variant_inventory.choices(self.product) if self.product.get('variant_stock') else []
        ages = self.asked_ages or self.ages
        if rows and ages and self.product.get('selection_mode') == 'age':
            rows = child_size_index.available_for_age(self.product, ages[0]) or rows
        named = [str(row.get('color') or '').strip() for row in rows]
        return list(dict.fromkeys(filter(None, named))) or product_variants.colors(self.product.get('colors'))

    def pictured_colour(self):
        return any(seen.get('observed_color') and self.pid in (seen.get('product_ids') or [])
                   for seen in (self.state.get('media_observations') or {}).values())

    def next_step(self):
        """The one easy question left before booking: (text, fields), or None."""
        mode, line = self.product.get('selection_mode'), self.line or {}
        root = f"cart.{line['line_id']}" if line.get('line_id') else f'product.{self.pid}'
        labels = product_variants.garment_labels(self.product)
        sized = bool(line.get('size') or line.get('age_months') or line.get('weight_kg') or self.size_told
                     or (self.ages or self.asked_ages) and mode == 'age' or self.weight
                     or product_variants.requested(self.message).get('sizes') or self.product.get('size_system') == 'none' or product_variants.is_free_size_product(self.product)
                     or len(labels) == 1)
        if not sized:
            if mode == 'age':
                return 'شكد عمر الطفل حتى أشوف قياسه؟', f'{root}.age_months'
            if mode == 'weight':
                return 'شكد الوزن تقريباً؟', f'{root}.weight_kg'
            return self._word('شنو قياسج؟', 'شنو قياسك؟'), f'{root}.size'
        colours = self.colours()
        if len(colours) > 1 and not line.get('color') and not self.pictured_colour() \
                and not product_variants.requested(self.message)['colors']:
            verb = self._word('نثبتلج', 'نثبتلك')
            named = [c if ' ' in c or c.startswith('ال') else 'ال' + c for c in colours[:3]]
            return f"يا لون {verb}، {' لو '.join(named)}؟", f'{root}.color'
        if self.line and intent.complete_choice(self.state):
            contact = self.state.get('contact') or {}
            missing = [f for f in ('address', 'phone') if not contact.get(f)]
            if missing:
                what = {'address': 'العنوان', 'phone': 'رقم الموبايل'}
                field = 'details' if len(missing) == 2 else missing[0]
                return (f"{self._word('دزيلي', 'دزلي')} {' و'.join(what[f] for f in missing)} حتى "
                        f"{self._word('أطلعه الج بأقرب وجبة وتفحصينه', 'أطلعه الك بأقرب وجبة وتفحصه')} كدام المندوب 🌷"), f'contact.{field}'
        return None

    @staticmethod
    def _fields(field):
        fields = dict(question_field=field, question_key=field)
        if field.startswith('cart.') or field.startswith('product.'):
            fields['question_stage'] = 'style'
        if field.startswith('contact.'):
            fields.update(purpose='checkout_contacts', question_stage='contact')
        return fields

    def just_asked(self, field):
        """The customer did not answer this in the last reply: asking again at once is pressure."""
        leaf = field.rsplit('.', 1)[-1]
        last = next((p for p in self.recent if p.get('question_field') and re.search(r'[؟?]|دزي|دزلي|باقي', p.get('text') or '')), None)
        return bool(last and last in self.recent[:2] and str(last['question_field']).rsplit('.', 1)[-1] == leaf)

    def commits(self, field):
        """«تم» or «اسود اريد» while only the address is missing: remind them of it, do not just thank them."""
        return field.startswith('contact.') and bool(
            _COMMITS.fullmatch(re.sub(r'[^\w\s]', '', self.clean).strip()) or product_variants.requested(self.message)['colors']
            or checkout.explicit_purchase(self.message))

    def without_repeated_age(self, text):
        """A delivery question right after we asked the age: answer it, the age question is still on the screen."""
        if not _DELIVERY_ASK.search(self.clean) or not any(_AGE_ASK.search(p.get('text') or '') for p in self.recent[:2]):
            return text
        return _tidy(_AGE_ASK.sub('', text))

    # rules -----------------------------------------------------------------
    def mirror_size(self, text):
        """«موجود ٩ سنة؟» is answered about nine, not with the whole range."""
        hit = _SIZES.search(text)
        if not hit or _LIMIT.search(self.clean) or weight_limit_question(self.clean):
            return text
        labels = [label for label in product_variants.requested(self.message).get('sizes') or []
                  if checkout.normalized(label) in {checkout.normalized(x) for x in product_variants.garment_labels(self.product)}]
        if self.asked_ages and self.product.get('selection_mode') == 'age':
            asked = f'قياس {product_variants.age_text(self.asked_ages[0] / 12)}'
            fits = self.fits(self.product)
        elif len(labels) == 1:
            rows = variant_inventory.choices(self.product) if self.product.get('variant_stock') else []
            if not rows:
                return text
            asked = f'قياس {labels[0]}'
            fits = any(checkout.normalized(str(row.get('size') or '')) == checkout.normalized(labels[0]) for row in rows)
        else:
            return text
        if fits:
            answer = f'إي، {asked} متوفر'
        else:
            answer = f"{asked} ما متوفر بهالموديل، المتوفر {hit['sizes'].strip()}"
        return _tidy(text[:hit.start()] + answer + ' ' + text[hit.end():])

    def offer_total(self, text):
        """Three pieces under a two-piece offer cost what the invoice will charge, not three times one."""
        counts = {int(n) for n in re.findall(r'(?<!\d)([2-9])\s*(?:قطع|حبات|تراك|اتراك)', self.clean)}
        if len(counts) != 1 or not self.product:
            return text
        count = counts.pop()
        try:
            units, amount, _ = pricing.terms(self.product)
            tiers = pricing.offer_tiers(self.product)
        except (ValueError, TypeError):
            return text
        if units != 1 or not tiers:
            return text
        best = pricing._best_price(count, amount, tiers)[0]
        fees = self.policy.get('delivery_fee')
        fees = set(fees.values()) if isinstance(fees, dict) else {fees}
        fee = next(iter(fees)) if len(fees) == 1 else None
        for extra in (0, fee if isinstance(fee, int) else 0):
            wrong, right = (customer_copy.chat_amount(total + extra) for total in (count * amount, best))
            text = re.sub(r'(?<!\d)' + re.escape(wrong) + r'(?!\w)', right, text)
        return text

    def spare(self):
        """Another in-stock model of the same garment that fits, never one already refused or shown."""
        family = catalog_profile.effective_family(self.product)
        alike = {'sets', 'tracksuits'} if family in {'sets', 'tracksuits'} else {family}
        shown = {p.get('product_id') for p in self.recent if p.get('type') == 'image'}
        facts = dict(self.state.get('known_facts') or {})
        others = [p for pid, p in self.catalog.products.items()
                  if pid != self.pid and pid not in shown and p.get('status', 'active') == 'active'
                  and catalog_profile.effective_family(p) in alike and self.fits(p)]
        ages = self.asked_ages or self.ages
        if ages:
            kids = facts.get('children') or []
            known = kids[-1] if len(kids) == 1 else {}
            facts['children'] = [dict(known, age_months=ages[0])]
        return child_size_index.rank_for_customer(others, facts, limit=2) if family else []

    def rescue(self, parts):
        """The model does not fit: show what does, instead of closing the door."""
        texts = ' '.join(p.get('text') or '' for p in parts)
        if (not self.product or any(p.get('type') != 'text' for p in parts) or self.fits(self.product) is not False
                or not _DENIES.search(checkout.normalized(texts)) or not self.photos):
            return None
        pictures = [picture for item in self.spare() for picture in (self.photos(item, []) or [])[:1]]
        if not pictures:
            return None
        ages = self.asked_ages or self.ages
        need = (f"عمر {product_variants.age_text(ages[0] / 12)}" if ages and self.product.get('selection_mode') == 'age'
                else f'وزن {float(self.weight):g} كيلو')
        one = len(pictures) == 1
        ask = (f"{'بس هذا الموديل متوفر' if one else 'بس هذني الموديلات متوفرة'} ل{need} 🌷 "
               + (self._word('يعجبج؟', 'يعجبك؟') if one else self._word('يا واحد يعجبج أكثر؟', 'يا واحد يعجبك أكثر؟')))
        ids = [p['product_id'] for p in pictures if p.get('product_id')]
        answer = [dict(p, text=_tidy(re.sub(r'[^.!؟?\n🌷]*[؟?]', '', p['text']))) for p in parts]
        answer = [{k: v for k, v in p.items() if not k.startswith('question_')} for p in answer if _has_words(p['text'])][:1]
        return pictures + answer + [dict(type='text', text=ask, question_field='product', question_key='product',
                                         question_stage='alternatives', offered_match_ids=ids, shown_alternatives=ids)]

    def apply(self, parts):
        scarce_ok = nearly_gone(self.product, self.line)
        original, parts = parts, [dict(p) for p in parts]
        for part in parts:
            if part.get('type') == 'text' and not scarce_ok and not _CONFIRMED.match(part.get('text') or ''):
                part['text'] = without_scarcity(part['text'])
        spoken = [p for p in parts if p.get('type') != 'text' or p['text']]
        if not any(p.get('type') == 'text' for p in spoken):
            return original  # Nothing but scarcity: an empty bubble would be worse.
        parts = spoken
        fixed = any(p.get(key) for p in parts for key in _FIXED)
        if not fixed and not self.state.get('order_id') and self.product:
            parts = self.rescue(parts) or self.sell(parts)
        texts = [i for i, p in enumerate(parts) if p.get('type') == 'text']
        for i, text in zip(texts, one_pet_name([parts[i]['text'] for i in texts])):
            parts[i]['text'] = text
        return parts

    def sell(self, parts):
        texts = [p for p in parts if p.get('type') == 'text']
        if not texts:
            return parts
        for part in texts:
            part['text'] = self.offer_total(self.mirror_size(part['text']))
            sure = _tidy(_GUARANTEE.sub('', part['text']))
            part['text'] = sure if _has_words(sure) else part['text']
        spared = [self.without_repeated_age(p['text']) for p in texts]
        repeated = any(_has_words(t) for t in spared) and spared != [p['text'] for p in texts]
        if repeated:
            for part, text in zip(texts, spared):
                part['text'] = text
                if not re.search(r'[؟?]', text):
                    for key in ('question_field', 'question_key', 'question_stage', 'cart_key'):
                        part.pop(key, None)
            parts = [p for p in parts if p.get('type') != 'text' or _has_words(p['text'])]
            texts = [p for p in parts if p.get('type') == 'text']
        blob = checkout.normalized(' '.join(p['text'] for p in texts))
        words = re.sub(r'[^\w\s]', ' ', blob).split()
        only_greeting = bool(_GREETING.match(blob)) and all(_GREETING_WORDS.fullmatch(word) for word in words)
        paused = bool(_PAUSE.search(self.clean) or intent.purchase_declined(self.message)
                      or objections.is_correction(self.message))
        # An apology or an order already on its way is no moment to sell.
        paused = paused or bool(_SERVICE.search(blob) or _ORDERED.search(self.clean))
        contacts = bool(checkout.contact_fields(self.message, {}))

        # The price a customer asked for already carries the offer; say what two pieces save.
        price = self.price()
        saved = re.search(r'توف\S+\s.*$', price)
        if saved:
            for part in texts:
                part['text'] = re.sub(r'(?:يعني\s+)?يطلع\s+(?:عليج|عليك)\s+أوفر', saved[0], part['text'])

        denied = bool(_DENIES.search(blob))
        # «القمصلة متوفرة بالبنفسجي» while the coat is in focus: the coat's price is not hers.
        garments = set(_GARMENT.findall(blob))
        elsewhere = bool(garments) and not garments & set(_GARMENT.findall(checkout.normalized(
            f"{(self.product or {}).get('product_name') or ''} {(self.product or {}).get('reply_category') or ''}")))
        # «متوفر بس البنفسجي» while the model in focus only comes in pink: that is another model's price too.
        said, palette = (set(product_variants.colors(value)) for value in (blob, (self.product or {}).get('colors')))
        elsewhere = elsewhere or bool(said and palette and not said & palette)
        if self.in_stock and price and not elsewhere and not denied and not paused and len(blob) < 110 and 'الف' not in blob and 'الاف' not in blob:
            enquiry = _AVAILABLE.search(self.clean) and _CONFIRMS.search(blob)
            if enquiry and checkout.normalized(price.split(' وال')[0].split('بـ')[1]) not in self.told or only_greeting:
                hook = next((p for p in texts if not re.search(r'[؟?]', p['text'])), None)
                if hook:
                    hook['text'] = _tidy(hook['text'].rstrip(' .') + ('، ' if hook['text'][-1:].isalpha() else ' ') + price + '.')
                else:
                    parts.insert(parts.index(texts[0]), dict(type='text', text=price + '.'))

        # Calm safety once, when the customer doubts; never as filler in every reply.
        doubt = objections.detect(self.message) in {'quality', 'size_worry'}
        reassured = 'المندوب' in self.told
        allowed = re.search(r'فحص|قبل\s*الدفع', checkout.normalized(self.policy.get('inspection_policy') or ''))
        if doubt and allowed and 'المندوب' not in blob and not reassured:
            texts[0]['text'] = _tidy(texts[0]['text'].rstrip(' .') + self._word(
                '. وتفحصينه براحتج كدام المندوب قبل ما تدفعين، وإذا ما عجبج يرجع بدون أي كلفة.',
                '. وتفحصه براحتك كدام المندوب قبل ما تدفع، وإذا ما عجبك يرجع بدون أي كلفة.'))
        elif reassured and not doubt and not _ASKS_INSPECTION.search(self.clean):
            for part in texts:
                shorter = _tidy(_INSPECTION.sub('', part['text']))
                if _has_words(shorter):
                    part['text'] = shorter

        if paused or contacts or denied or repeated or not self.in_stock:
            return parts
        last = texts[-1]
        step = self.next_step()
        if step and not self.line and (_FAREWELL.search(blob) or step[1].endswith('.age_months') and _AGE_LIMIT.search(blob)
                                       and re.search(r'(?<!\d)1?\d(?!\d)', self.clean.translate(checkout.DIGITS))):
            return parts  # Goodbye, or «يلبس لحد ٤ بس» to an age they just wrote: «شكد العمر؟» was already answered.
        if last.get('question_field') in (None, 'purchase_intent') and step and _YES_NO.search(last['text']):
            # «تحبين نثبتلج؟» invites «أفكر»; ask for the choice that is really left.
            last['text'] = _tidy(_YES_NO.sub(step[0], last['text'], count=1))
            for key in ('question_field', 'question_key', 'question_stage', 'cart_key'):
                last.pop(key, None)
            last.update(self._fields(step[1]))
        # A field with no question in the words is a question the customer never saw.
        elif (step and not any(str(p.get('question_field') or '').startswith('contact.') for p in parts) and not re.search(r'[؟?]', ' '.join(p['text'] for p in texts))
              and not re.search(r'(?<!\w)(?:تحب|تريدين|يعجب|دزي|دزلي|ارسل|اكتب|ما\s*عدنا|ماكو|موظف|راح\s+نبلغ|نرجعل|الاداره)', blob)
              and (self.commits(step[1]) or not self.just_asked(step[1])
                   and not (step[1].startswith('contact.') and self.state.get('checkout_prompt')))):
            for part in parts:
                for key in ('question_field', 'question_key', 'question_stage', 'cart_key'):
                    part.pop(key, None)
            parts.append(dict(type='text', text=step[0], **self._fields(step[1])))
        return parts


def polish(parts, **facts):
    if not any(p.get('type') == 'text' and _has_words(p.get('text')) for p in parts):
        return parts
    return Style(**facts).apply(parts)
