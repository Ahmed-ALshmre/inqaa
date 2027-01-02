"""A customer who gave a phone number never leaves without an order, a clear question, or a staff review."""
import json
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from .cart import CartService
from .intent import explicit_cancellation, purchase_declined
from .contracts import BusinessChoice, ServiceRequired
from .second_item import agreed_two_models
from .store import Conflict, digest
from .. import checkout, customer_copy, pricing, product_albums, product_variants
from ..outage_recovery import CHECKOUT_REASON as REASON

# Another review owns the turn, or the message is about an order placed before.
_SERVICE = ('reason', 'review_id', 'service_reassured', 'photo_pending')
_ASKS = re.compile(r'[؟?]|(?<!\w)(?:دز|گول|كول|گل|اكتب|باقي\s+بس|انتظر|بانتظار)\w*')
_DONE = re.compile(
    r'(?<!\w)و?جهزت(?:ه|ها|هم|هن)?(?:لج|لك|لكم)(?!\w)(?!\s+(?:كل\s+|هاي\s+|بعض\s+)?(?:ال)?(?:موديل|بدائل|خيار|صور|الوان|قياس|عرض|سعر|اسعار))'
    r'|(?<!\w)و?محجوز(?:[هة]|ين)?\s+(?:ا?لج|ا?لك|الكم|لحضرت\w*|باسم\w*|عدنا)(?!\w)'
    r'|(?<!\w)(?:ال)?(?:تفاصيل|بيانات|معلومات)(?:ج|ك|كم)?\s+(?:كلها\s+)?(?:صارت\s+)?(?:كامل|مكتمل|جاهز)\w*'
    r'|(?<!\w)(?:ال)?(?:رقم|عنوان)(?:ج|ك)?\s.{0,20}صار(?:وا|ت)?\s+(?:واضح|كامل|جاهز)\w*'
    r'|(?<!\w)(?:ال)?طلب(?:ج|ك)?\s+راح\s+(?:ي|ا)تثبت')


def honest_booking(parts, state, gender=''):
    """«جهزتلك القطعة»، «كل التفاصيل صارت كاملة» with no saved order: the customer would wait for nothing."""
    if state.get('order_id'):
        return parts
    result, dropped = [], False
    for part in parts:
        if part.get('type') != 'text' or not isinstance(part.get('text'), str):
            result.append(part)
            continue
        sentences = re.findall(r'[^.!؟?\n]+[.!؟?\n]*', part['text'])
        kept = [s for s in sentences if '؟' in s or '?' in s or not _DONE.search(
            re.sub(r'[چ]', 'ج', checkout.normalized(s)))]
        if len(kept) == len(sentences):
            result.append(part)
            continue
        dropped = True
        text = ''.join(kept).strip()
        if re.search(r'\w', text):
            result.append(dict(part, text=text))
    if dropped and not any(p.get('type') == 'text' for p in result):
        got = bool((state.get('contact') or {}).get('phone'))
        result.append(dict(type='text', text=(f'وصلتني بيانات{"ك" if gender == "male" else "ج"} 🌷' if got else
                                              'تدلل أخي 🌷' if gender == 'male' else 'تدللين عيوني 🌷')))
    return result


_FIXED_CLAIM = re.compile(r'(?<!\w)و?(?:ثبتت|ثبتنا|سجلت|سجلنا|حجزت|حجزنا|اعتمدنا|مثبت|مسجل|محجوز)\w*')


def honest_change(parts, items, gender='', message=''):
    """«ثبتنالكم السودة» while the saved order is green: say what is saved and hand the change to staff."""
    saved = {color for item in items for color in product_variants.colors(str(item.get('color') or ''))}
    if not saved:
        return parts
    for part in parts:
        for sentence in re.findall(r'[^.!؟?\n]+[.!؟?\n]*', part.get('text') or ''):
            if (re.search(r'[؟?]', sentence) or not _FIXED_CLAIM.search(checkout.normalized(sentence))
                    or not set(product_variants.requested(sentence)['colors']) - saved):
                continue
            you, for_you = ('ك', 'لك') if gender == 'male' else ('ج', 'لج')
            pieces = ' و'.join(f"{item.get('product_name') or 'القطعة'} {item.get('color') or ''}".strip() for item in items)
            asks = checkout.normalized(message)
            if (re.search(r'(?<!\w)(?:شوكت|يمت[ىه]|متى|شصار|وين|ي?وصل\w*|توصل\w*)(?!\w)', asks)
                    and not product_variants.requested(message)['colors'] and not re.search(r'(?<!\w)(?:ا?بدل\w*|تبديل|غير\w*)', asks)):
                # They only asked when it comes: correct our own colour, do not speak of a swap nobody wanted.
                return [dict(p, text=p['text'].replace(sentence, f'طلب{you} المسجل: {pieces}. ').strip())
                        if isinstance(p.get('text'), str) else p for p in parts]
            return [dict(type='text', text=f'طلب{you} المسجل هسه: {pieces}. التبديل بعده ما مسجل، '
                                           f'راح نبلغ القسم حتى يأكدو{for_you} قبل ما يطلع الطلب 🌷')]
    return parts


_TWO_SIZES = re.compile(r'(?<!\w)(?:ن|ا)?(?:نجهز|اجهز|ندز|ادز|دز|نرسل|ارسل|رسل)\w*\s+(?:ال)?(?:قياسين|ثنين\w*|اثنين\w*|قطعتين)(?!\w)')
_TO_CHOOSE = re.compile(r'(?<!\w)و?(?:ت?ختار\w*|تاخذ\w*\s+اللي|اللي\s+(?:يناسب|تناسب|يعجب|تعجب|يرهم|ترهم)\w*)')


def one_of_two_sizes(parts, items, gender=''):
    """«ندزلج القياسين وتاخذين اللي يناسبها» is a service nobody agreed to, and the order holds one piece."""
    said = checkout.normalized(' '.join(p['text'] for p in parts if isinstance(p.get('text'), str)))
    if not _TWO_SIZES.search(said) or not _TO_CHOOSE.search(said) or sum(int(i.get('quantity') or 1) for i in items or []) > 1:
        return None
    male = gender == 'male'
    for_you = 'لك' if male else 'لج'
    if items:
        item = items[0]
        saved = ' '.join(filter(None, (item.get('product_name') or 'القطعة', item.get('color'), f"قياس {item['size']}" if item.get('size') else '')))
        return dict(type='text', text=f"طلب{'ك' if male else 'ج'} المسجل هسه: {saved}. إرسال قياسين حتى {'تختار' if male else 'تختارين'} "
                                      f'بعده ما مسجل، راح نبلغ القسم حتى يأكدو{for_you} 🌷')
    return dict(type='text', text=f"إرسال قياسين حتى {'تختار' if male else 'تختارين'} لازم يأكده القسم أول. "
                                  f"هسه يا قياس {'تريد' if male else 'تريدين'} أثبت{for_you}؟")


_WANTS_PICTURED = re.compile(r'(?<!\w)(?:اريد|رايد|ردت|هاي|هاذي|هذي|هذا|نفس|بدل\w*)(?!\w)')
_NOT_A_SWAP = re.compile(r'(?<!\w)(?:بيش|سعر\w*|شكد|اشكد|كم|شوكت|وصل\w*|واصل\w*|يوصل|استلم\w*|غلط|مو\s+نفس\w*|رجع\w*|ارجاع|الغي|الغاء|لا\s+اريد|ما\s+اريد)(?!\w)')
_INSTEAD, _TOO = re.compile(r'(?<!\w)(?:بدال\w*|بدل\w*|مكان\w*)'), re.compile(r'(?<!\w)(?:ويا\w*|الاثنين|الثنين|ثنينهم|هم)(?!\w)')


def pictured_instead(state, items, message, products, fresh_images):
    """The model in the customer's latest picture when it is not in the saved order and they say they want it."""
    clean = checkout.normalized(message)
    if (not _WANTS_PICTURED.search(clean) or _NOT_A_SWAP.search(clean) or _TOO.search(clean)
            or re.search(r'(?<!\w)(?:و?ا?ضيف|و(?:ا?ريد|رايد))', clean) or len(clean) > 60
            # «ورايد هذا 6 سنوات» is a clear second piece with its size.
            or product_variants.child_ages(message) or product_variants.requested(message)['sizes']):
        return None
    seen = state.get('media_observations') or {}
    latest = max((int(key) for key in seen if int(key) in fresh_images), default=None)
    shot = seen.get(str(latest)) or {}
    ids = list(dict.fromkeys(shot.get('product_ids') or []))
    if shot.get('status') != 'matched' or len(ids) != 1 or ids[0] in {item.get('product_id') for item in items}:
        return None
    return products.get(ids[0])


def _saved_pieces(items):
    return ' و'.join(f"{item.get('product_name') or 'القطعة'} {item.get('color') or ''}".strip() for item in items)


def swap_question(product, items, order_id, gender=''):
    """Two pieces are on the table: say which one is saved and ask, never guess."""
    male = gender == 'male'
    saved = f"طلب{'ك' if male else 'ج'} المسجل هسه: {_saved_pieces(items)}."
    if product_albums.stock_state(product) != 'available':
        return dict(type='text', text=f"اللي بالصورة {product['product_name']}، وهو مخلص حالياً. {saved}")
    return dict(type='text', text=f"اللي بالصورة {product['product_name']}. {saved} "
                                  f"{'تريده' if male else 'تريديه'} بداله لو وياه؟",
                order_piece_question=dict(order_id=order_id, product_id=product['product_id']))


def swap_answer(message, name, gender=''):
    """«بدالها» or «وياها» goes to staff; the saved order is not touched and nobody is told it was."""
    clean = checkout.normalized(message)
    instead, too = bool(_INSTEAD.search(clean)), bool(_TOO.search(clean))
    if instead == too or re.search(r'[؟?]', message):
        return None
    for_you = 'لك' if gender == 'male' else 'لج'
    what = f'تبديل القطعة إلى {name}' if instead else f'إضافة {name}'
    return dict(type='text', text=f'وصلت، {what} بعده ما مسجل، راح نبلغ القسم حتى يأكدو{for_you} قبل ما يطلع الطلب 🌷')


# «ما بيه بطانة إضافية لأن قماشه ثقيل» about a coat whose card says it is lined.
_NO_LINING = re.compile(r'\s*(?<!\w)و?(?:ما\s*بي(?:ها|ه)|بدون|ماكو\s+بي(?:ها|ه))\s+(?:أي\s+|اي\s+)?(?:ال)?بطان[ةه](?:\s+[إا]ضافي[ةه])?(?!\w)(?:\s+ل[أا]ن\w*\s+[^.،؟\n]*)?')
_NO_FUR = re.compile(r'(?:\s+بس)?\s*(?:ما\s*بي(?:ها|ه)|بدون|(?:مو|ما|مش)\s*مبطن(?:ة|ه)?)\s+(?:أي\s+|اي\s+)?(?:ال)?فرو(?!\w)')


def fur_is_recorded(parts, product):
    """«ما بيها فرو» about a piece whose card says it is lined with fur loses the sale over a false fact."""
    card = ' '.join(str((product or {}).get(key) or '') for key in ('lining', 'fabric'))
    lining = re.search(r'مبطن[ةه]?\s+(?!مو|ما|بدون)[\u0621-\u064a]+', str((product or {}).get('lining') or ''))
    if lining:
        parts = [dict(part, text=_NO_LINING.sub(f' و{lining[0]}', part['text']).strip())
                 if part.get('type') == 'text' and _NO_LINING.search(part.get('text') or '') else part for part in parts]
    if 'فرو' not in card or _NO_FUR.search(card):
        return parts
    result = []
    for part in parts:
        if part.get('type') == 'text' and _NO_FUR.search(part.get('text') or ''):
            text = _NO_FUR.sub(' ومبطن فرو', part['text']).strip()
            part = dict(part, text=re.sub(r'^ومبطن', 'مبطن', text))
        result.append(part)
    return result


_ASKS_COST = re.compile(r'(?<!\w)(?:سعر\w*|شكد|اشكد|بيش|بكم|بشكد|كم|يصير)(?!\w)')
# «هذا هدية وياها لو ينحسب ويا المجموع؟»: the price of the add-on, never of the booked piece.
ASKS_IF_GIFT = re.compile(r'(?<!\w)(?:هدي[هة]|مجان\w*|بلاش)(?!\w).*(?<!\w)[يت]?نحسب\w*(?!\w)')


def add_on_cost(message, product, items, total, gender, naming):
    """Price of the piece offered after booking and the bill with it, from its card and the saved order."""
    clean = checkout.normalized(message)
    if not (_ASKS_COST.search(clean) or ASKS_IF_GIFT.search(clean)) or not naming or re.search(r'(?<!\w)(?:خصم|تخفيض|اقل|قياس|عمر)(?!\w)', clean):
        return None
    try:
        units, amount, _ = pricing.terms(product)
    except (ValueError, TypeError):
        return None
    if units != 1 or not amount or not isinstance(total, int):
        return None
    male = gender == 'male'
    amounts = customer_copy.chat_amount
    return (f"{product['product_name']} سعره {amounts(amount)}. ويا طلب{'ك' if male else 'ج'} المسجل "
            f"({_saved_pieces(items)}) يصير المجموع {amounts(total + amount)} مع التوصيل. "
            f"{'تحب' if male else 'تحبين'} نضيفه؟")


def stated_line(catalog, product, said):
    """The piece the customer described, when their own words leave no choice open; else None."""
    known, palette = product_variants.requested(said), product_variants.colors(product.get('colors'))
    if product_albums.stock_state(product) != 'available':
        return None
    wanted = palette if len(palette) == 1 else [c for c in known['colors'] if c in palette]
    if palette and len(wanted) != 1:
        return None
    line = dict(product_id=product['product_id'], quantity=1, **(dict(color=wanted[0]) if palette else {}))
    if product.get('selection_mode') == 'age':
        ages = product_variants.child_ages(said)
        if len(ages) != 1:
            return None
        if product.get('size_system') == 'age':
            line['age_months'] = round(ages[0] * 12)
        else:
            line['size'] = product_variants.age_text(ages[0])
    elif product.get('sizes') and product.get('size_system') != 'none':
        if product.get('selection_mode') == 'weight' or len(known['sizes']) != 1:
            return None
        line['size'] = known['sizes'][0]
    try:
        checked = catalog.validate(dict(line, size_system=product.get('size_system') or 'legacy'))
        return line if product_albums.stock_state(checked) == 'available' else None
    except (ValueError, Conflict, BusinessChoice, ServiceRequired):
        return None


def described(catalog, line):
    size = f'عمر {product_variants.age_text(line["age_months"] / 12)}' if line.get('age_months') else (
        f'قياس {line["size"]}' if line.get('size') else '')
    return ' '.join(filter(None, (catalog.products[line['product_id']]['product_name'], line.get('color'), size)))


def next_question(state, catalog, missing, said, gender='', shown=None, line_ready=None):
    """The one thing still missing, given what the customer has already written."""
    male = gender == 'male'
    you = 'ك' if male else 'ج'
    ask = 'تريد' if male else 'تريدين'
    cart = state.get('cart') or []
    line = next((l for l in cart if any(f.startswith(f"cart.{l['line_id']}.") for f in missing)), None)
    product = catalog.products.get((line or {}).get('product_id') or ('' if cart else state.get('focus_product_id') or ''))
    if product and not line and product_albums.stock_state(product) == 'out':
        product = None
    if not cart and not product:
        if line_ready and not {'contact.address', 'contact.province'} & set(missing):
            return f'وصلتني بيانات{you} 🌷 أثبتل{you} {described(catalog, line_ready)} هسه؟', 'purchase_intent'
        if shown:
            return f'تقصد{"" if male else "ين"} {shown["product_name"]}؟ {"گول" if male else "گولي"} اي وأثبت{"ه إلك" if male else "ه إلج"} 🌷', 'product'
        send = 'دزلي' if male else 'دزيلي'
        return f'باقي بس الموديل حتى أثبتل{you} الحجز، {send} اسمه أو صورته؟ 🌷', 'product'
    if product:
        key = f"cart.{line['line_id']}" if line else f"product.{product['product_id']}"
        need = {f.rsplit('.', 1)[1] for f in missing if line and f.startswith(key + '.')}
        known = product_variants.requested(said)
        colors = product_variants.colors(product.get('colors'))
        by_age = product.get('selection_mode', 'age') == 'age'
        measured = known['sizes'] or product_variants.child_ages(said) or re.search(r'وزن\D{0,6}\d{2}', said)
        if need & {'size', 'age_months', 'weight_kg'} or (
                not line and product.get('sizes') and product.get('size_system') != 'none' and not measured):
            return (f'باقي بس العمر حتى أثبتل{you} الحجز، لأي عمر {ask}؟' if by_age else
                    f'باقي بس القياس حتى أثبتل{you} الحجز، شنو القياس أو الوزن؟'), f'{key}.size'
        if 'color' in need or not line and len(colors) > 1 and not known['colors']:
            return f'باقي بس اللون حتى أثبتل{you} الحجز، {" لو ".join(colors[:4])}؟', f'{key}.color'
    if 'contact.address' in missing or 'contact.province' in missing:
        return f'باقي بس المحافظة والعنوان الكامل حتى أثبتل{you} الحجز، وين يوصل؟ 🌷', 'contact.address'
    if line_ready:
        return f'وصلتني بيانات{you} 🌷 أثبتل{you} {described(catalog, line_ready)} هسه؟', 'purchase_intent'
    name = (product or catalog.products.get(cart[0]['product_id'] if cart else '') or {}).get('product_name') or 'القطعة'
    return f'وصلتني بيانات{you} 🌷 أثبتل{you} {name} هسه؟', 'purchase_intent'


def accepted_line(db, scope, text):
    """«اي» right after our «أثبتلج … عمر 7 هسه؟»: the piece that question named."""
    if not checkout.is_confirmation(text) and not re.fullmatch(r'تم[.!\s]*', checkout.normalized(text).strip()):
        return []
    row = db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                     (scope.key,)).fetchone()
    part = json.loads(row[0]) if row else {}
    line = part.get('checkout_net_line')
    return part.get('checkout_net_lines') or ([line] if line else [])


def confirmed_stated_line(db, scope, catalog, state, text):
    """«تحب أثبتلك الطلب؟» «أثبت، ناحية كذا 07…»: the yes and the address together book the piece they described."""
    product = catalog.products.get(state.get('focus_product_id') or '')
    if not product or not checkout.phone_number(text) or not checkout.explicit_purchase(text):
        return []
    replies = [json.loads(row[0]).get('text') or '' for row in db.execute(
        """SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' AND reply_key=(
           SELECT reply_key FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1)""",
        (scope.key, scope.key))]
    if not re.search(r'(?<!\w)[ان]ثبت\w*', checkout.normalized(' '.join(replies))):
        return []
    line = stated_line(catalog, product, customer_words(db, scope))
    return [line] if line else []


def agreed_lines(db, scope, catalog, text=None):
    """Both models they took at a quoted total, each complete from their own words; with `text`, only once the phone is in it."""
    if text is not None and not checkout.phone_number(text):
        return []
    pair = agreed_two_models(db, scope, catalog)
    lines = [stated_line(catalog, product, customer_words(db, scope)) for product in pair]
    return [] if None in lines else lines


def customer_words(db, scope):
    """What the customer wrote in the last day."""
    said = '\n'.join(json.loads(r[0]).get('text') or '' for r in db.execute(
        """SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message'
           AND received_at>=? ORDER BY id DESC LIMIT 25""", (scope.key, time.time() - 86400)))
    # «عمر7سماوه» is one glued word: the age still counts.
    return re.sub(r'(عمر\w{0,2}?)\s*(\d{1,2})(?=[ء-ي])', r'\1 \2 ', checkout.normalized(said))


class CheckoutNet:
    """Runs after every customer turn, whichever path answered it."""

    def __init__(self, store, load_catalog, gender):
        self.store, self.load_catalog, self.gender = store, load_catalog, gender

    def _close(self, scope):
        with self.store.transaction():
            self.store.db.execute("UPDATE human_reviews SET status='reviewed' WHERE sender_id=? AND store_id=?"
                                  " AND reason=? AND status='pending'", (scope.sender, scope.store, REASON))

    def _stuck(self, scope, event_id, state, result):
        phone_event = (state.get('contact_events') or {}).get('phone')
        if (not (state.get('contact') or {}).get('phone') or not phone_event or state['control_mode'] != 'active'
                or result.get('action') not in {'continue', 'media_unresolved'} or any(result.get(k) for k in _SERVICE)):
            return False
        times = dict(self.store.db.execute('SELECT id,received_at FROM sales_v2_events WHERE scope=? AND id IN (?,?)',
                                           (scope.key, phone_event, event_id)).fetchall())
        if times.get(event_id, 0) - times.get(phone_event, 0) > 86400:
            return False
        # Staff may already have booked this customer: the number then belongs to that order.
        return not self.store.db.execute(
            "SELECT 1 FROM orders WHERE sender_id=? AND store_id=? AND status<>'cancelled' AND created_at>=? LIMIT 1",
            (scope.sender, scope.store, datetime.fromtimestamp(
                time.time() - 7 * 86400, ZoneInfo('Asia/Baghdad')).isoformat())).fetchone()

    def after_turn(self, scope, message_id, result):
        row = self.store.db.execute(
            "SELECT id,payload FROM sales_v2_events WHERE scope=? AND external_id=? AND actor='customer'",
            (scope.key, message_id)).fetchone()
        if not row:
            return
        event_id, text = row[0], json.loads(row[1]).get('text') or ''
        snap = self.store.snapshot(scope)
        state = snap['data']
        if state.get('order_id') or explicit_cancellation(text) or purchase_declined(text):
            return self._close(scope)
        if not self._stuck(scope, event_id, state, result):
            return
        with self.store.transaction():
            self.store.db.execute("""INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
                SELECT ?,?,?,?,'pending',? WHERE NOT EXISTS
                (SELECT 1 FROM human_reviews WHERE sender_id=? AND store_id=? AND status='pending')""",
                (scope.sender, scope.store, text, REASON, datetime.now(ZoneInfo('Asia/Baghdad')).isoformat(),
                 scope.sender, scope.store))
        queued = [json.loads(r[0]) for r in self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='queued' AND state_version=? ORDER BY id",
            (scope.key, snap['version']))]
        asked = [json.loads(r[0]) for r in self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND reply_key LIKE 'checkout-net:%' ORDER BY id", (scope.key,))]
        # A silent turn stays silent; a reply that already asks something is enough; each question twice at most, then staff.
        if (not any(p.get('type') == 'text' for p in queued) or len(asked) >= 4
                or any(_ASKS.search(p.get('text') or '') for p in queued)):
            return
        catalog = self.load_catalog(scope.store)
        try:
            missing = CartService(self.store, catalog).readiness(scope)['missing_fields']
        except Conflict:
            return  # The chosen piece left the catalogue; staff have the review.
        said = customer_words(self.store.db, scope)
        gender, shown = self.gender(scope, text), self._only_shown(scope, catalog)
        candidate = None if state.get('cart') else shown if not state.get('focus_product_id') else \
            catalog.products.get(state['focus_product_id'])
        line_ready = stated_line(catalog, candidate, said) if candidate else None
        question, field = next_question(state, catalog, missing, said, gender, shown, line_ready)
        both = [] if state.get('cart') or field != 'purchase_intent' else agreed_lines(self.store.db, scope, catalog)
        if both:
            # They took two models at a total we quoted: name both, never only the last one discussed.
            you = 'ك' if gender == 'male' else 'ج'
            question = f'وصلتني بيانات{you} 🌷 أثبتل{you} {" و".join(described(catalog, line) for line in both)} هسه؟'
        repeats = sum(p['question_field'] == field for p in asked)
        if repeats >= 2:
            return
        if repeats:
            question = re.sub(r'^باقي بس .*? الحجز، ', f'حتى ما يتأخر طلب{"ك" if gender == "male" else "ج"}، ', question)
        part = dict(type='text', text=question, question_field=field, question_key=field)
        if field == 'product' and shown:
            part['offered_single_product'] = shown['product_id']
        if both:
            part['checkout_net_lines'] = both
        elif field == 'purchase_intent' and line_ready:
            part['checkout_net_line'] = line_ready
        elif field == 'purchase_intent' and state.get('cart'):
            part['cart_key'] = digest(state['cart'])  # «تمام» accepts exactly this cart.
        self.store.enqueue_reply(scope, f'checkout-net:{event_id}', snap['version'], [part])

    def _only_shown(self, scope, catalog):
        """The one available model in our latest pictures, if they show just one."""
        latest, pictured = None, set()
        for key, raw in self.store.db.execute("""SELECT reply_key,payload FROM sales_v2_outbox WHERE scope=?
                AND status='accepted' AND json_extract(payload,'$.type')='image' ORDER BY id DESC LIMIT 12""", (scope.key,)):
            if latest not in (None, key):
                break
            latest = key
            pictured.add(json.loads(raw).get('product_id'))
        product = catalog.products.get(pictured.pop()) if len(pictured) == 1 else None
        return product if product and product_albums.stock_state(product) == 'available' else None
