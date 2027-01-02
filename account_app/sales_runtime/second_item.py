"""Second-item real-offer pitch (max once per conversation) and multi-child pricing via pricing.py."""
import json
import re
from copy import copy

from .. import catalog_profile, checkout, child_size_index, customer_copy, pricing, product_albums, product_variants, variant_inventory
from .intent import is_scope_closed
from .wording import quote_amounts

class SecondChildMissing(Exception):
    """Booking paused: one of the two requested pieces is not in the cart."""


_DECLINED_SECOND_RE = re.compile(
    r'(?<!\w)(?:لا|بس|فقط|يكفي|كافي)\s*(?:(?:اريد\s*)?قطع[هة]\s*(?:وحد|واحد)[هة]|وحد[هة]|واحد[هة]?|هاي\s*بس|ما\s*اريد\s*ثاني)(?!\w)'
    r'|(?:^|\s)(?:لا\s+شكراً?|لا\s+شكرا|ما\s*اريد\s*(?:ثاني[هة]?|قطعتين|عرض))(?!\w)'
    # «قطعة واحدة» answering «وحدة لو قطعتين؟».
    r'|^(?:\w+\s+)?(?:اريد\s+)?قطع[هة]\s+(?:وحد|واحد)[هة]$'
)


def real_two_piece_offer(product: dict) -> dict | None:
    """Return real 2-piece offer dict computed strictly via pricing.py, or None if product has no 2-piece offer."""
    if not isinstance(product, dict):
        return None
    try:
        units, unit_price, _ = pricing.terms(product)
    except (ValueError, TypeError):
        return None
    if units != 1 or not unit_price:
        return None
    try:
        tiers = pricing.offer_tiers(product)
    except (ValueError, TypeError):
        return None
    two_tier = next((t for t in tiers if t[0] == 2 and t[1] < 2 * unit_price), None)
    if not two_tier:
        return None
    # Verify via pricing.quote so all math comes strictly from pricing.py!
    q = pricing.quote([dict(product_id=product['product_id'], quantity=2)], [product], None)
    if q['product_total'] >= 2 * unit_price:
        return None
    return {
        'unit_price': unit_price,
        'two_piece_total': q['product_total'],
        'savings': 2 * unit_price - q['product_total'],
        'quote': q,
    }


def without_unfillable_bundles(catalog, state):
    """The reply's view of the catalog: no «قطعتين ب 25» for a model whose counted stock is one piece."""
    if state.get('order_id'):
        return catalog  # A saved order keeps the terms it was sold on.
    held = {line.get('product_id') for line in state.get('cart') or [] if int(line.get('quantity') or 1) > 1}
    changed = {}
    for pid, product in catalog.products.items():
        rows = product.get('variant_stock') or []
        if pid in held or not rows or sum(int(row.get('quantity') or 0) for row in rows) != 1:
            continue
        try:
            pieces, price, _ = pricing.base_terms(product)
            if pieces != 1 or not pricing.offer_tiers(product):
                continue
        except (TypeError, ValueError):
            continue
        view = dict(product, price=str(price), offer='', bundle_contents='', sale_unit='', notes='', pair_sold_out=True)
        try:
            if (pricing.delivery_terms(product)[0] or 1) > 1:
                view['delivery'] = ''
        except (TypeError, ValueError):
            pass
        changed[pid] = view
    if not changed:
        return catalog
    shown = copy(catalog)
    shown.products = {**catalog.products, **changed}
    return shown


_PAIR_ASKED = re.compile(r'(?<!\w)(?:ال)?(?:قطعتين|قطعتان|اثنين|ثنين|ثنتين|2\s*قطع[هة]?)(?!\w)')


def pair_sold_out_part(product, text, state, *, gender='female', delivery_fee=None):
    """«ذاكرين قطعتين 25» about a model with one counted piece: say so, never price an invented pair."""
    if (not product or not product.get('pair_sold_out') or state.get('order_id') or checkout.phone_number(text)
            or not _PAIR_ASKED.search(checkout.normalized(text)) or declined_second_item(text)):
        return None
    row = next((r for r in product['variant_stock'] if int(r.get('quantity') or 0) > 0), {})
    detail = '، '.join(bit for bit in (
        row.get('color') and f'لون {row["color"]}', row.get('size') and f'قياس {str(row["size"]).upper()}') if bit)
    price = customer_copy.chat_amount(pricing.terms(product)[1])
    fee = f' والتوصيل {customer_copy.chat_amount(delivery_fee)}' if delivery_fee else ''
    male = gender == 'male'
    return dict(type='text', question_field='purchase_intent', question_stage='pair-sold-out', text=(
        f'{"أخي" if male else "عيوني"}، عرض القطعتين خلص لأن باقية قطعة وحدة بس من هالموديل'
        f'{": " + detail if detail else ""}، بـ{price}{fee}. {"تحب أثبتلك" if male else "تحبين أثبتلج"} إياها؟'))


def second_item_already_offered(accepted_replies, state: dict | None = None) -> bool:
    if (state or {}).get('second_item_offered') or (state or {}).get('second_item_declined'):
        return True
    for part in (accepted_replies or ()):
        if isinstance(part, dict) and (part.get('second_item_offer') or part.get('question_field') == 'offer.quantity'):
            return True
    return False


# «هذا ولادي ماعندي ولد بس بنيه»: no child for the piece we offered after booking.
_NO_CHILD_FOR_IT = re.compile(r'(?<!\w)ما\s*عندي\s+(?:اطفال|جهال|اولاد|ولد|ولاد|بنات|بنت|بني[هة])(?!\w)')


def no_child_for_it(text):
    return bool(_NO_CHILD_FOR_IT.search(checkout.normalized(text)))


def declined_second_item(text: str) -> bool:
    clean = checkout.normalized(text)
    if not clean:
        return False
    return bool(is_scope_closed(text) or _DECLINED_SECOND_RE.search(clean))


def build_second_item_offer_parts(db, store_id: str, catalog, product: dict, state: dict,
                                  *, product_photos=None, delivery_fee: int | None = None,
                                  gender: str = 'female') -> list[dict] | None:
    """Build 1 sentence offering 2nd piece at real offer price + up to 2 available photos."""
    offer = real_two_piece_offer(product)
    if not offer:
        return None
    kf = state.get('known_facts') or {}
    children = kf.get('children') or []
    cart = state.get('cart') or []
    chosen_age_m = (cart[0].get('age_months') if cart else None) or (children[0].get('age_months') if children else None)
    other_age_m = next((c.get('age_months') for c in children if c.get('age_months') and c.get('age_months') != chosen_age_m), None)
    target_age_m = other_age_m or chosen_age_m

    # Counted stock: show and name only the colours this child can really get.
    size = (variant_inventory.size_key(product, age_months=int(target_age_m))
            if target_age_m and product.get('variant_stock') and product.get('selection_mode') == 'age' else '')
    for_age = list(dict.fromkeys(row['color'] for row in variant_inventory.choices(product, size=size)
                                 if row.get('color'))) if size else []
    if len({row.get('color') for row in product.get('variant_stock') or []}) == len(for_age):
        for_age = []
    photos = []
    if product_photos:
        # Prefer 2 available color photos of same product (or available alternatives for same/other stated child age)
        same_photos = product_photos(product, for_age)[:2]
        seen_urls = set()
        for ph in same_photos:
            if ph.get('url') and ph['url'] not in seen_urls:
                seen_urls.add(ph['url'])
                photos.append(dict(ph))
        if len(photos) < 2:
            alts = child_size_index.rank_alternatives(
                db, store_id, catalog.products, source_product=product,
                age_months=int(target_age_m) if target_age_m else None, limit=2,
            )
            for alt in alts:
                for ph in product_photos(alt, [])[:1]:
                    if ph.get('url') and ph['url'] not in seen_urls and len(photos) < 2:
                        seen_urls.add(ph['url'])
                        photos.append(dict(ph))

    two_q = pricing.quote([dict(product_id=product['product_id'], quantity=2)], [product], delivery_fee)
    two_amounts = quote_amounts(two_q)
    two_txt = customer_copy.chat_amount(two_q['product_total'])
    total_bit = ''
    if delivery_fee is not None and two_amounts.get('total') is not None:
        total_bit = f' (يعني ويا التوصيل {customer_copy.chat_amount(two_amounts["total"])})'
    male = gender == 'male'
    q_txt = (
        f'عليه عرض قطعتين بـ {two_txt}{total_bit}، تحب تضيف قطعة ثانية بالعرض لو نثبت وحدة بس؟'
        if male else
        f'عليه عرض قطعتين بـ {two_txt}{total_bit}، تحبين تضيفين قطعة ثانية بالعرض لو نثبت وحدة بس؟'
    )
    if for_age:
        q_txt = f'المتوفر لعمر {product_variants.age_text(target_age_m / 12)}: {"، ".join(for_age)}. {q_txt}'
    text_part = dict(
        type='text', text=q_txt,
        second_item_offer=True,
        question_field='offer.quantity',
        question_stage='second-item-offer',
    )
    return [*photos[:2], text_part]


_ONE_PIECE_RE = re.compile(r'(?<!\w)(?:بس(?!\s+(?:كون|خل[يى]|اريد(?:هم|هن)|نفس|يكون))|فقط|كلا|لا|الغي|بلا)(?!\w)')
_SINGLE_RE = re.compile(r'(?<!\w)و?(?:وحد[هة]|واحد[هة]?)(?!\w)')
_BOTH_RE = re.compile(r'(?<!\w)(?:نعم|اي|اثنين(?:هم|هن)?|ثنين(?:هم|هن)?|القطعتين|قطعتين|كلهم|كلهن)(?!\w)')

_TWO_NAMED_RE = re.compile(r'(?<!\w)(?:ال)?(?:قطعتين|ا?ثنين(?:هم|هن)?)(?!\w)')
_NOT_TWO_RE = re.compile(r'(?<!\w)(?:بس|فقط|الغي\w*|بلا|بدون|ما|مو|م[انا]?ريد)(?!\w)')


def insists_on_two(clean: str) -> bool:
    """«لا حبي قطعتين، وحدة بنفسجية وحدة وردية»: the «لا» rejects «لو قطعة وحدة بس؟», not the second piece."""
    return bool((_TWO_NAMED_RE.search(clean) or len(_SINGLE_RE.findall(clean)) > 1) and not _NOT_TWO_RE.search(clean))


def accepted_two_children(db, scope, text) -> list[dict]:
    """«اي» right after «تحبين أثبتلج القطعتين؟»: the two quoted pieces, ready for the cart."""
    if not checkout.is_confirmation(text):
        return []
    row = db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                     (scope.key,)).fetchone()
    return (json.loads(row[0]).get('two_children_lines') or []) if row else []


def accepted_shown_piece(db, scope, text) -> list[dict]:
    """«اي» after the total of the cart plus the piece on screen: that second piece."""
    clean = checkout.normalized(text)
    both = bool(_BOTH_RE.search(clean))
    if not (both or checkout.is_confirmation(text)) or _ONE_PIECE_RE.search(clean):
        return []
    rows = db.execute("""SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted'
        ORDER BY id DESC LIMIT 6""", (scope.key,)).fetchall()
    parts = [json.loads(row[0]) for row in rows]
    if not parts or not (parts[0].get('shown_piece_line') or (both and parts[0].get('two_children_check'))):
        return []
    line = next((part['shown_piece_line'] for part in parts if part.get('shown_piece_line')), None)
    return [line] if line else []


def cart_with_shown_piece(db, store_id, catalog, line, product, age_months, *, delivery_fee=None, gender='female'):
    """One piece is in the cart and another is being discussed: total both, and ask before adding it."""
    kept = catalog.products.get(line['product_id'])
    palette = product_variants.colors(product.get('colors'))
    size = line.get('size') or (product_variants.age_text(line['age_months'] / 12) if line.get('age_months') else '')
    if (not kept or not size or not line.get('color') or line.get('quantity') != 1 or len(palette) != 1
            or not age_months or product.get('variant_stock')
            or not child_size_index.available_for_age(product, age_months, cm_map=child_size_index.load_cm_age_map(db, store_id))):
        return None
    try:
        q = pricing.quote([dict(product_id=p['product_id'], quantity=1) for p in (kept, product)], [kept, product], delivery_fee)
    except (ValueError, TypeError):
        return None
    amounts, label = quote_amounts(q), product_variants.age_text(age_months / 12)
    total = amounts.get('total')
    name = lambda p: customer_copy.fact(p.get('product_name') or '') or p['product_id']
    items = [f'{name(kept)} {line["color"]} قياس {size}', f'{name(product)} {palette[0]} قياس {label}']
    text = (f'{" و".join(items)}: مجموع القطعتين {customer_copy.chat_amount(q["product_total"])}'
            + (f' ومع التوصيل يصير {customer_copy.chat_amount(total)}' if total is not None else '')
            + ('. تحب أثبتلك القطعتين؟' if gender == 'male' else '. تحبين أثبتلج القطعتين؟'))
    return dict(type='text', text=text, two_children_quote=True, two_children_items=items,
                quoted_total=total if total is not None else q['product_total'], quoted_product_total=q['product_total'],
                question_field='cart.quantity',
                shown_piece_line=dict(product_id=product['product_id'], color=palette[0], quantity=1,
                                      **(dict(age_months=age_months) if product.get('size_system') == 'age' else dict(size=label))))


_AGREED_RE = re.compile(r'(?<!\w)(?:راح\s+|هسه\s+)?[نا]ثبت(?:ل[جك]|هم|هن)?(?!\w)')


def agreed_pair_fields(db, store_id, catalog, state, text, *, delivery_fee=None) -> dict:
    """«نثبتلج الخضراء قياس 5 سنوات والجوزي قياس 6» while the cart holds one of them: remember the other."""
    cart = state.get('cart') or []
    sentence = next((s for s in re.split(r'[.\n؟?!،]', str(text or '')) if _AGREED_RE.search(checkout.normalized(s).replace('چ', 'ج'))
                     and coloured_ages(s)), '')
    if len(cart) != 1 or state.get('order_id') or not sentence:
        return {}
    mine = product_variants.colors(cart[0].get('color') or '')
    pairs = [(colour, age) for colour, age in coloured_ages(sentence) if [colour] != mine]
    kept = catalog.products.get(cart[0]['product_id'])
    if len(pairs) != 1 or not kept:
        return {}
    colour, age = pairs[0]
    cmap = child_size_index.load_cm_age_map(db, store_id)
    kinds = catalog_profile.query_types(kept.get('product_name') or '')
    fits = [p for p in catalog.products.values() if (not kinds or is_garment(p, kinds))
            and product_variants.colors(p.get('colors')) == [colour]
            and child_size_index.available_for_age(p, round(age * 12), cm_map=cmap)]
    fits = [p for p in fits if p['product_id'] == state.get('focus_product_id')] or fits
    if len(fits) != 1:
        return {}
    part = cart_with_shown_piece(db, store_id, catalog, cart[0], fits[0], round(age * 12), delivery_fee=delivery_fee)
    return {k: v for k, v in (part or {}).items() if k not in {'type', 'text', 'question_field'}}


_ADD_TO_ORDER_RE = re.compile(r'(?<!\w)تحب(?:ين)?\s+(?:ا|ن)?ضيف(?:ه|ها)\s+(?:لل?طلب\w*|لطلب\w*|ويا\w*)')


def offered_addition_fields(db, store_id, catalog, state, text) -> dict:
    """«سعر تراك الأبطال الكريمي 15 ألف. تحبين أضيفه للطلب لعمر سنتين ونص؟»: remember that piece for the «نعم»."""
    clean, cart = checkout.normalized(text), state.get('cart') or []
    ages = product_variants.child_ages(text)
    if len(cart) != 1 or state.get('order_id') or len(ages) != 1 or not _ADD_TO_ORDER_RE.search(clean):
        return {}
    named = [p for pid, p in catalog.products.items()
             if (name := checkout.normalized(p.get('product_name') or '').strip()) and len(name) >= 5
             and re.search(rf"(?<!\w)و?{re.escape(name)}(?!\w)", clean)]
    if len(named) != 1 or named[0]['product_id'] == cart[0]['product_id'] or named[0].get('variant_stock'):
        return {}
    product, months = named[0], round(ages[0] * 12)
    palette = product_variants.colors(product.get('colors'))
    colours = [c for c in product_variants.requested(text)['colors'] if c in palette] or (palette if len(palette) == 1 else [])
    if len(colours) != 1 or not child_size_index.available_for_age(
            product, months, cm_map=child_size_index.load_cm_age_map(db, store_id)):
        return {}
    size = dict(age_months=months) if product.get('size_system') == 'age' else dict(size=product_variants.age_text(ages[0]))
    return dict(shown_piece_line=dict(product_id=product['product_id'], color=colours[0], quantity=1, **size))


def advised_age_months(replies, state, product):
    """The one larger size our last replies chose for the child, until the customer answers with an age."""
    saved = state.get('stated_child_age_months') or {}
    if not saved.get('age_months') or saved.get('settled') or saved.get('product_id') != (product or {}).get('product_id'):
        return None
    said = [checkout.normalized(part.get('text') or '') for part in (replies or [])[-4:]]
    hits = {int(hit[1]) for line in said for sentence in re.split(r'[.؟?!\n]', line) if not re.search(r'(?<!\w)(?:لو|او)(?!\w)', sentence)
            # «نثبتلك قياس 6 سنوات للكوت» after «يبدي من 6»: they then sent the address for that one.
            for hit in re.finditer(r'(?<!\w)(?:ناخذ(?:له|لها|ه|ها)?|[نا]ثبت(?:لك|لج)(?:\s+اياه)?)\s+(?:ال)?قياس\s+(\d{1,2})\s*سن', sentence)
            if not re.search(r'(?<!\w)(?:تحب|تحبين|اذا)(?!\w)', sentence)}
    if len(hits) != 1:
        return None
    size = hits.pop()
    if not 0 < size * 12 - int(saved['age_months']) <= 24 or product_variants.order_choice_error(
            product, 'size', product_variants.age_text(size)):
        return None
    return size * 12


def names_piece_and_colour(text, product):
    """«الكوت الاسود» is «كوت اسود سحاب»: the garment word of its own name and one colour it comes in."""
    colours = set(product_variants.requested(text)['colors'])
    words = {re.sub(r'^ال', '', word) for word in re.findall(r'\w+', checkout.normalized(text))}
    name = checkout.normalized((product or {}).get('product_name') or '').split()
    return bool(len(colours) == 1 and name and re.sub(r'^ال', '', name[0]) in words
                and colours <= set(product_variants.colors(product.get('colors'))))


_LISTED_GARMENT = r'(?:ال)?(?:قمصل|كوت|قبوط|تراك|فستان|طقم|سوت|جاكيت|دشداش|قميص|بدل[هة])\w*'


def listed_pieces(text) -> list[str]:
    """«قمصلة صبياني قياس ٩ وقمصلة بناتي قياس ١٠»: each garment the customer listed with its own size."""
    clean = checkout.normalized(text)
    if re.search(r'[؟?]|(?<!\w)(?:لو|او|اذا|مو|بدل)(?!\w)', str(text or '') + ' ' + clean):
        return []
    parts = re.split(rf'\n+|(?<!\w)و\s*(?={_LISTED_GARMENT})', clean)
    found = [re.search(rf'(?<!\w){_LISTED_GARMENT}[^\n]*?(?:قياس|عمر)\s*\d{{1,2}}(?!\d)', part) for part in parts]
    items = [hit[0].strip() for hit in found if hit]
    return items if len(items) > 1 else []


_STATED_COUNT_RE = re.compile(r'(?<!\w)(?:طلب[كج]|المجموع)\s+(?:(\d)\s+قطع|(قطعتين))(?!\w)')
# «تحبين نعتمد هالموديلين ونثبت الحجز؟»: two shown models, both about to be booked. «القطعتين لو وحدة» is only an offer.
_BOTH_MODELS_RE = re.compile(r'(?<!\w)(?:نعتمد|[ان]ثبت\w*)\s+(?:(?:هذني\s+ال|هال)(?:موديلين|قطعتين)|الموديلين)(?!\w)(?!.*(?<!\w)لو(?!\w))', re.S)
_TAKEN_BACK_RE = re.compile(r'(?<!\w)(?:شيل\w*|الغ\w*|لغ\w*|بدون|بلا|ما\s*[ان]?ريد\w*)(?!\w)')


def _named_at_price(catalog, words, amount):
    """The one available model our sentence named by its own word or colour at this price."""
    tokens = {re.sub(r'^و?(?:ال)?', '', word) for word in re.findall(r'\w+', words)}
    colours, found = set(product_variants.requested(words)['colors']), []
    for product in catalog.products.values():
        if product.get('status', 'active') != 'active' or product_albums.stock_state(product) != 'available':
            continue
        try:
            units, price, _ = pricing.terms(product)
        except ValueError:
            continue
        name = {re.sub(r'^ال', '', word) for word in checkout.normalized(product.get('product_name') or '').split()[1:]}
        if units == 1 and price == amount and (
                {w for w in name if len(w) > 2} & tokens or colours & set(product_variants.colors(product.get('colors')))):
            found.append(product)
    return found[0] if len(found) == 1 else None


def agreed_two_models(db, scope, catalog) -> list[dict]:
    """«الخضراء بـ 18 ألف والكاروهات بـ 12 ألف، مجموعهن 30 ألف، نثبتلج القطعتين؟» and they went on with both."""
    replies = {}
    for key, text in db.execute("""SELECT reply_key,json_extract(payload,'$.text') FROM sales_v2_outbox
            WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 20""", (scope.key,)).fetchall():
        replies.setdefault(key, []).insert(0, checkout.normalized(text or ''))
    for key, texts in replies.items():
        said, turn = ' '.join(texts), re.search(r':(\d+)', key)
        amounts = list(re.finditer(r'(?<!\d)(\d{1,3})\s*الف(?!\w)', said))
        if (not turn or len(amounts) != 3 or not re.search(r'(?<!\w)(?:ال)?قطعتين(?!\w)', said)
                or int(amounts[0][1]) + int(amounts[1][1]) != int(amounts[2][1])):
            continue
        pair = [_named_at_price(catalog, said[start:hit.start()], int(hit[1]) * 1000)
                for start, hit in ((0, amounts[0]), (amounts[0].end(), amounts[1]))]
        if None in pair or pair[0]['product_id'] == pair[1]['product_id']:
            return []
        later = [checkout.normalized(json.loads(row[0]).get('text') or '') for row in db.execute(
            """SELECT payload FROM sales_v2_events WHERE scope=? AND kind='message' AND actor='customer'
               AND id>? ORDER BY id""", (scope.key, int(turn[1])))]
        words = ' '.join(later)
        both = (_TWO_NAMED_RE.search(words) or re.search(rf'(?<!\d){amounts[2][1]}\s*الف(?!\w)', words)
                or next((checkout.is_confirmation(text) for text in later if text.strip()), False))
        refused = _ONE_PIECE_RE.search(words) or _TAKEN_BACK_RE.search(words) or _SINGLE_RE.search(words)
        return pair if both and not refused else []
    return []


def fewer_than_we_said(db, scope, state: dict, catalog=None) -> bool:
    """We told the customer «صار طلبك 4 قطع» and the cart about to be booked holds fewer."""
    cart = state.get('cart') or []
    if catalog and len(cart) == 1 and int(cart[0].get('quantity') or 1) == 1 and cart[0].get('product_id') in {
            product['product_id'] for product in agreed_two_models(db, scope, catalog)}:
        return True
    names = {pid: p.get('product_name') for pid, p in (catalog.products if catalog else {}).items()}
    rows = db.execute("""SELECT reply_key,json_extract(payload,'$.text') FROM sales_v2_outbox
        WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 12""", (scope.key,)).fetchall()
    for key, text in rows:
        hit = _STATED_COUNT_RE.search(checkout.normalized(text or ''))
        both = not hit and _BOTH_MODELS_RE.search(checkout.normalized(text or ''))
        if not hit and not both:
            continue
        count = int(hit[1] or 2) if hit else 2
        # «تراك 3 قطع» is one piece whose own name carries a count.
        if (sum(int(line.get('quantity') or 1) for line in cart) >= count
                or any(f'{count} قطع' in checkout.normalized(names.get(line.get('product_id')) or '') for line in cart)):
            return False
        turn = re.search(r':(\d+)', key)
        later = ' '.join(checkout.normalized(json.loads(row[0]).get('text') or '') for row in db.execute(
            """SELECT payload FROM sales_v2_events WHERE scope=? AND kind='message' AND actor='customer'
               AND id>? ORDER BY id""", (scope.key, int(turn[1]) if turn else 0)))
        return not (_ONE_PIECE_RE.search(later) or _TAKEN_BACK_RE.search(later) or both and _SINGLE_RE.search(later))
    return False


_EACH_DIFFERENT_RE = re.compile(r'(?<!\w)كل\s+(?:واحد[هة]?|وحد[هة]|قطع[هة])\s*(?:ب?(?:شكل|لون)|غير\s+(?:شكل|لون))')
_ALL_THE_SAME_RE = re.compile(r'(?<!\w)(?:كلهن|كلهم|ثنينهن|ثنينهم|نفس\s+(?:ال)?لون)(?!\w)')


def wanted_each_different(db, scope, state: dict) -> bool:
    """«لا اريد كل واحد شكل او لون», and the cart about to be booked holds them all in one colour."""
    cart = state.get('cart') or []
    if (sum(int(line.get('quantity') or 1) for line in cart) < 2
            or len({(line.get('product_id'), line.get('color')) for line in cart}) != 1):
        return False
    for row in db.execute("""SELECT payload FROM sales_v2_events WHERE scope=? AND kind='message' AND actor='customer'
            ORDER BY id DESC LIMIT 8""", (scope.key,)):
        said = checkout.normalized(json.loads(row[0]).get('text') or '')
        if _EACH_DIFFERENT_RE.search(said):
            return True
        if _ALL_THE_SAME_RE.search(said) and not re.search(r'[؟?]|(?<!\w)(?:شكد|بيش|سعر\w*|يصير\w*)(?!\w)', said):
            return False
    return False


def missing_second_child(db, scope, state: dict, catalog=None) -> dict | None:
    """The customer asked for a piece per child, but the cart about to be booked holds one.

    First time: the quote to confirm. After the customer confirms both and the cart
    still holds one piece: dict(staff=True), so half an order is never booked.
    """
    if fewer_than_we_said(db, scope, state, catalog) or wanted_each_different(db, scope, state):
        return dict(staff=True)
    pieces = sum(int(line.get('quantity') or 1) for line in state.get('cart') or [])
    rows = [(key, json.loads(payload)) for key, payload in db.execute(
        """SELECT reply_key,payload FROM sales_v2_outbox WHERE scope=? AND (
           json_extract(payload,'$.two_children_quote') OR json_extract(payload,'$.two_children_check'))
           ORDER BY id DESC LIMIT 1""", (scope.key,))]
    if not rows:
        # Nothing was quoted, but the customer has just listed the pieces themselves.
        said = [json.loads(row[0]).get('text') or '' for row in db.execute(
            """SELECT payload FROM sales_v2_events WHERE scope=? AND kind='message' AND actor='customer'
               ORDER BY id DESC LIMIT 4""", (scope.key,))]
        at = next((i for i, text in enumerate(said) if listed_pieces(text)), None)
        if at is None or _ONE_PIECE_RE.search(checkout.normalized(' '.join(said[:at]))):
            return None
        items = listed_pieces(said[at])
        return dict(items=items, total=None) if pieces < len(items) else None
    key, part = rows[0]
    turn = re.match(r'answer:(\d+)', key)
    if not turn or not part.get('two_children_items') or pieces >= len(part['two_children_items']):
        return None
    later = ' '.join(checkout.normalized(json.loads(row[0]).get('text') or '') for row in db.execute(
        """SELECT payload FROM sales_v2_events WHERE scope=? AND kind='message' AND actor='customer'
           AND id>? ORDER BY id""", (scope.key, int(turn[1]))))
    # «وحدة وردي ووحدة أخضر» still describes two pieces.
    if not insists_on_two(later) and (_ONE_PIECE_RE.search(later) or len(_SINGLE_RE.findall(later)) == 1):
        return None
    if part.get('two_children_check'):
        if _BOTH_RE.search(later) or insists_on_two(later):
            return dict(staff=True)
        if len(set(product_variants.child_ages(later))) == 1:
            # «الثانيه عمر ١٤» corrects the second piece; it does not drop the first.
            return dict(staff=True) if re.search(r'(?<!\w)و?ل?(?:ال)?ثاني[هة](?!\w)', later) else None
        # «بس كون نفس الصورة» answers neither: ask once more, never book half the order.
        asked = db.execute("""SELECT COUNT(*) FROM sales_v2_outbox
            WHERE scope=? AND json_extract(payload,'$.two_children_check')""", (scope.key,)).fetchone()[0]
        if asked >= 2:
            return dict(staff=True)
    return dict(items=part['two_children_items'], total=part.get('quoted_total'))


def pieces_label(count: int) -> str:
    return 'القطعتين' if count == 2 else f'الـ{count} قطع'


def two_children_check_part(missing: dict, *, gender: str = 'female') -> dict:
    total = f' والمجموع {customer_copy.chat_amount(missing["total"])}' if missing.get('total') else ''
    want = 'تريد' if gender == 'male' else 'تريدين'
    return dict(type='text', text=f'{want} {pieces_label(len(missing["items"]))}: {" و".join(missing["items"])}{total}، لو قطعة وحدة بس؟',
                two_children_check=True, two_children_items=missing['items'], question_field='cart.quantity')


def is_garment(product, kinds):
    """Whether the model is one of the garment families; a tracksuit filed under sets counts by its name."""
    return bool(set(kinds) & {catalog_profile.effective_family(product),
                              *catalog_profile.query_types(product.get('product_name') or '')})


def coloured_ages(text) -> list:
    """«الجوزي ٦ والخضرة ٥ سنوات» → [('جوزي', 6.0), ('أخضر', 5.0)]; anything else → []."""
    clean = checkout.normalized(text)
    if re.search(r'(?<!\w)(?:الف|دينار|كيلو|بـ?\s*\d)', clean):
        return []
    found = []
    for word, number in re.findall(r'(?<!\w)([^\W\d]+)\s+(?:ل?عمر\s+|قياس\s+)?(\d{1,2})(?![\w.])', clean):
        colours = product_variants.requested(word)['colors'] or product_variants.requested(word.removeprefix('و'))['colors']
        if len(colours) == 1 and 1 <= int(number) <= 16:
            found.append((colours[0], float(number)))
    distinct = len({c for c, _ in found}) == len({a for _, a in found}) == 2
    return found if len(found) == 2 and distinct and len(re.findall(r'\d+', clean)) == 2 else []


def colours_per_age(text) -> dict:
    """The colour written beside each child's age, one child per line."""
    said = {}
    for line in str(text or '').split('\n'):
        ages, colors = product_variants.child_ages(line), product_variants.requested(line)['colors']
        if len(ages) == len(colors) == 1:
            said[ages[0]] = colors[0]
    return said


_CHILD_OR_AGE_RE = re.compile(
    r'(?<!\w)[وفبل]{0,2}(?:ال|لل)?(?:(?P<girls>بنت|بنتي|بنيتي|بنوت[هة]|بنوتي|بناتي|فتا[هة])|(?P<boys>ولد|ولدي|ابني|ولادي|صبي))(?!\w)'
    r'|(?<![\d.])(?P<age>\d{1,2}(?:\.\d+)?)(?![\d.])')


def audience_per_age(text) -> dict:
    """«بنت عمر ٧ وولد عمر ١٠» → {7.0: 'girls', 10.0: 'boys'}; anything less clear → {}."""
    ages = product_variants.child_ages(text)
    found = [(hit.lastgroup, hit['age']) for hit in _CHILD_OR_AGE_RE.finditer(checkout.normalized(text))]
    if len(ages) != 2 or len(found) != 4:
        return {}
    first, second = (found[0], found[1]), (found[2], found[3])
    said = {}
    for pair in (first, second):
        numbers = [float(number) for kind, number in pair if kind == 'age']
        kinds = [kind for kind, _ in pair if kind != 'age']
        if len(numbers) != 1 or len(kinds) != 1:
            return {}
        said[numbers[0]] = kinds[0]
    same_order = (first[0][0] == 'age') == (second[0][0] == 'age')
    return said if same_order and set(said) == set(map(float, ages)) and len(set(said.values())) == 2 else {}


def build_two_children_parts(db, store_id: str, catalog, product: dict | None, text: str,
                             *, product_photos=None, delivery_fee: int | None = None,
                             gender: str = 'female', wanted=(), shown=(), pointed='') -> list[dict] | None:
    """When customer states 2 to 4 child ages (e.g. 'عمر 4 وعمر 7'), propose 1 piece per age and compute exact total via pricing.py.

    wanted: garment families the customer last asked for; «تراك» is never answered with a jacket that fits.
    """
    cmap = child_size_index.load_cm_age_map(db, store_id)
    chosen_products, pairs = None, coloured_ages(text)
    if pairs:
        # «الجوزي ٦ والخضرة ٥»: each colour names a model already on the table, never one alternative for both.
        kinds = catalog_profile.query_types((product or {}).get('product_name') or '') or wanted
        chosen_products = []
        for colour, age in pairs:
            months = round(age * 12)
            fits = [prod for prod in catalog.products.values()
                    if (not kinds or is_garment(prod, kinds)) and colour in product_variants.colors(prod.get('colors'))
                    and child_size_index.available_for_age(prod, months, cm_map=cmap)]
            fits = [prod for prod in fits if prod['product_id'] in shown] or fits
            if len(fits) != 1:
                chosen_products, pairs = None, []  # Not one clear model per colour: read it as plain ages.
                break
            chosen_products.append((months, fits[0]))
    ages = [age for _, age in pairs] or product_variants.child_ages(text)
    asked = product_variants.colors(text)
    if not pairs and product and len(asked) == 1 and asked[0] not in product_variants.colors(product.get('colors')):
        # «اثنينهم لون اسود» beside the navy coat: the black coat, when it is the one such model in every age.
        first = checkout.normalized(product.get('product_name') or '').split()[:1]
        same = [prod for prod in catalog.products.values()
                if checkout.normalized(prod.get('product_name') or '').split()[:1] == first
                and asked[0] in product_variants.colors(prod.get('colors'))
                and all(child_size_index.available_for_age(prod, round(age * 12), cm_map=cmap) for age in ages)]
        product = same[0] if len(same) == 1 else product
    if len(ages) < 2 or re.search(r'(?<!\w)(?:[3-9]|ثلاث[هة]?|اربع[هة]?)\s*(?:قطع|قماصل|تراكات|وحد)', checkout.normalized(text)):
        return None  # «٣ قطع، وحدة عمر ٤ و٢ عمر سنتين» is not one piece per age.
    if not pairs and max(len(set(asked)), len(re.findall(r'(?<!\w)سن(?:وات|ين|[هة])(?!\w)', checkout.normalized(text)))) > max(len(ages), 2):
        return None  # «الكريمي ٤ والأحمر ٥ والقمصلة الوردي ٥»: more pieces than ages; two alternatives would drop some.
    if len(ages) > 4:
        return None  # A list of sizes, not a family; quoting only some of them would drop a child.
    age_months_list = [round(float(a) * 12) for a in ages]
    children = {round(age * 12): kind for age, kind in audience_per_age(text).items()}

    def pick_one(source, products, months):
        audience = children.get(months, '')
        if (source and child_size_index.available_for_age(source, months, cm_map=cmap)
                and child_size_index._effective_audience(source) in {'', 'children', audience or child_size_index._effective_audience(source)}):
            return source
        return next(iter(child_size_index.rank_alternatives(
            db, store_id, products, source_product=source, age_months=months, audience=audience,
            limit=1, cm_map=cmap) or []), None)

    def pick(source, products):
        chosen = []
        for am in age_months_list:
            found = pick_one(source, products, am)
            if not found:
                return None
            chosen.append((am, found))
        return chosen

    if not pairs and wanted and not (product and is_garment(product, wanted)):
        chosen_products = pick(None, {pid: prod for pid, prod in catalog.products.items() if is_garment(prod, wanted)})
    if not chosen_products and not wanted and product:
        # «قياس ٣ و٨ متوفر؟» under a jacket's picture asks about jackets, though no garment is named.
        wanted = tuple(filter(None, [catalog_profile.effective_family(product)]))
    if not chosen_products and wanted:
        # «سعر القمصلة عمر سنتين وعمر ٤»: a dress is no answer; say which age has the garment and which has none.
        family = {pid: prod for pid, prod in catalog.products.items() if is_garment(prod, wanted)}
        found = [(age, pick_one(product if product and is_garment(product, wanted) else None, family, am))
                 for age, am in zip(ages, age_months_list)]
        have, none = [(a, p) for a, p in found if p], [a for a, p in found if not p]
        if len(have) == len(none) == 1:
            age, prod = have[0]
            name = customer_copy.fact(prod.get('product_name') or '') or prod['product_id']
            try:
                price = f' بـ{customer_copy.chat_amount(pricing.terms(prod)[1])}'
            except (ValueError, TypeError):
                price = ''
            out, ok = product_variants.age_text(none[0]), product_variants.age_text(age)
            ask = ('تحب أثبتلك إياها لو أشوفلك موديل ثاني' if gender == 'male' else 'تحبين أثبتلج إياها لو أشوفلج موديل ثاني')
            return [dict(type='text', text=f'هذا النوع مخلص حالياً لعمر {out}، والمتوفر منه لعمر {ok}: {name}{price}. '
                                           f'{ask} لعمر {out}؟', question_field='product', question_key='product')]
    chosen_products = chosen_products or pick(product, catalog.products)
    if not chosen_products:
        return None

    # Compute total strictly via pricing.quote!
    lines = []
    products_map = {}
    for _, prod in chosen_products:
        pid = prod['product_id']
        products_map[pid] = prod
        existing = next((l for l in lines if l['product_id'] == pid), None)
        if existing:
            existing['quantity'] += 1
        else:
            lines.append(dict(product_id=pid, quantity=1))
    try:
        q = pricing.quote(lines, list(products_map.values()), delivery_fee)
    except (ValueError, TypeError):
        return None

    age_labels = [product_variants.age_text(a) for a in ages]
    item_desc = ' و'.join(
        f'قطعة لعمر {lbl} ({customer_copy.fact(prod.get("product_name") or "") or prod["product_id"]})'
        for lbl, (_, prod) in zip(age_labels, chosen_products)
    )
    label = pieces_label(len(ages))
    q_amounts = quote_amounts(q)
    subtotal_txt = customer_copy.chat_amount(q['product_total'])
    if q_amounts.get('total') is not None:
        total_phrase = f'مجموع {label} {subtotal_txt} ومع التوصيل يصير {customer_copy.chat_amount(q_amounts["total"])}'
    else:
        total_phrase = f'مجموع {label} {subtotal_txt}'
    male = gender == 'male'
    ask = 'يا ألوان تختار لكل طفل؟' if male else 'يا ألوان تختارين لكل طفل؟'
    def palette_for(months, prod):
        size = variant_inventory.size_key(prod, age_months=months) if prod.get('variant_stock') else ''
        left = [row['color'] for row in variant_inventory.choices(prod, size=size) if row.get('color')] if size else []
        return list(dict.fromkeys(left)) or product_variants.colors(prod.get('colors'))

    palettes = [palette_for(months, prod) for months, prod in chosen_products]
    # «اريد هذا عمر ٨ وواحد نفسه عمر ١٠» under a photo: its colour is the colour of both.
    said = {age: colour for colour, age in pairs} or colours_per_age(text) or ({age: pointed for age in ages} if pointed else {})
    if all(said.get(age) for age in ages):
        # «الرصاصي عمر ٧ / الأسود عمر ١٢»: already chosen, so never ask the colours again.
        missing = [f'{said[age]} لعمر {lbl}' for age, lbl, palette in zip(ages, age_labels, palettes)
                   if palette and said[age] not in palette]
        if not missing:
            palettes = [[said[age]] for age in ages]
    else:
        missing = []
    if all(len(palette) == 1 for palette in palettes):
        # One colour each: nothing to choose, so ask only whether to book both.
        shade = (' و'.join(f'{palette[0]} لعمر {lbl}' for palette, lbl in zip(palettes, age_labels)) + '، '
                 if all(said.get(age) for age in ages) and not missing
                 else f'اللون المتوفر {palettes[0][0]}، ' if all(palette == palettes[0] for palette in palettes) else '')
        ask = shade + (f'تحب أثبتلك {label}؟' if male else f'تحبين أثبتلج {label}؟')
        field = 'cart.quantity'
        # A model sold by age alone takes the months; a text size would be refused after «اي».
        accepted = [dict(product_id=prod['product_id'], color=palette[0], quantity=1,
                         **(dict(age_months=months) if prod.get('size_system') == 'age' else dict(size=lbl)))
                    for lbl, (months, prod), palette in zip(age_labels, chosen_products, palettes)]
    else:
        field, accepted = 'cart.new.color', []
        if missing:
            options = list(dict.fromkeys(color for palette in palettes for color in palette))
            ask = f'{" و".join(missing)} ما متوفر، والألوان الموجودة: {"، ".join(options)}. {ask}'
    reply = f'متوفر لكل طفل: {item_desc}، {total_phrase}. {ask}'
    photos = []
    if product_photos:
        seen = set()
        for _, prod in chosen_products:
            for ph in product_photos(prod, [])[:1]:
                if ph.get('url') and ph['url'] not in seen:
                    seen.add(ph['url'])
                    photos.append(dict(ph))
    return [*photos[:4], dict(
        type='text', text=reply,
        two_children_quote=True,
        two_children_items=[f'قطعة لعمر {lbl} ({customer_copy.fact(prod.get("product_name") or "") or prod["product_id"]})'
                            for lbl, (_, prod) in zip(age_labels, chosen_products)],
        quoted_total=q_amounts.get('total') if q_amounts.get('total') is not None else q['product_total'],
        quoted_product_total=q['product_total'],
        question_field=field,
        two_children_lines=accepted,
    )]


def asks_other_garment(text, product):
    """The customer names a garment that is not the add-on we offered."""
    clean = checkout.normalized(text)
    asked = set(catalog_profile.query_types(clean))
    offered = {catalog_profile.effective_family(product), catalog_profile.query_type(product.get('product_name') or '')}
    if offered & {'sets', 'tracksuits'}:
        offered |= {'sets', 'tracksuits'}
    return bool(asked and not asked & offered)


def wants_other_colour(text):
    """«بس اريد غير لون»: only a wish for another colour, no complaint about a received piece."""
    return bool(re.fullmatch(r'(?:لا |بس |اي )*(?:اريد[هة]? |اكو |عدكم |عندكم |بي(?:ه|ها)? |منه |منها )?(?:غير لون|لون (?:ثاني|غير))'
                             r'(?: اكو| عدكم| عندكم| موجود| متوفر| بي(?:ه|ها)?)?(?: عيني| عيوني| حبيبتي)?',
                             re.sub(r'[\s،,.؟?!]+', ' ', checkout.normalized(text)).strip()))


def only_the_booked_piece(text, cart, offered):
    """«نعم بس اسود» after our add-on, when black is the booked piece and not a colour of the add-on."""
    named = set(product_variants.requested(text)['colors'])
    booked = {color for line in cart for color in product_variants.colors(str(line.get('color') or ''))}
    return bool(named and named <= booked - set(product_variants.colors(offered.get('colors')))
                and re.search(r'(?<!\w)(?:بس|فقط)(?!\w)', checkout.normalized(text)))


def quotes_order_with(text, order, offer):
    """Our reply gave the total of the saved order together with the add-on."""
    total, extra = (order or {}).get('total'), (offer or {}).get('price_iqd')
    if not total or not extra:
        return False
    both = checkout.normalized(customer_copy.chat_amount(int(total) + int(extra)))
    return bool(re.search(rf'(?<!\d){re.escape(both)}(?!\w)', checkout.normalized(text)))


def points_without_naming(text):
    """«هذا ردت» under the add-on's picture: the booked piece or the new one, only the customer knows."""
    return bool(re.fullmatch(r'(?:هذا|هاي|هاذا|هاذ|هذي)\s+(?:ا?ردت\w*|اللي\s+ا?ردت\w*)', re.sub(
        r'[^\w\s]', '', checkout.normalized(text)).strip()))


def corrects_booked_age(text, last_reply):
    """«عفوا اخي بعمر 8 سنوات» right after the booking corrects the saved piece; it is no yes to our add-on."""
    clean = checkout.normalized(text)
    return bool(product_variants.child_age(text) is not None
                and re.search(r'(?<!\w)(?:عفوا|العفو|اسف[هة]?|اعتذر|غلطت|غلطان[هة]?|بالغلط|قصدي|اقصد|صحح\w*|بدلي?|غيري?)(?!\w)', clean)
                and not re.search(r'(?<!\w)(?:و?ضيف\w*|اضيف\w*|اي|نعم|هم|وياه[ا]?)(?!\w)', clean)
                and not product_variants.requested(text)['colors']
                and not re.search(r'شكد العمر|لعمر .{1,30}(?:؟|\?)|يا لون تختار|قياس ثاني', checkout.normalized(last_reply)))


def leaves_upsell(text, product, last_reply):
    """True when this message is not an answer to the add-on offered after booking."""
    clean = checkout.normalized(text)
    if asks_other_garment(text, product):
        # «القمصلة رايدتها هدية» and «لا اريد بس القمصلة» still refuse the add-on.
        wanted = re.search(r'(?<!\w)(?<!لا )(?<!ما )(?:اريد|ريد|اكو|عدكم|عندكم|ثبت\w*)(?!\w)', clean)
        # Anything else about that garment («دزيلي قمصله», «لا رايد قماصل») is a request for it, never a yes to ours.
        return bool(wanted or not re.search(
            r'(?<!\w)(?:بس|فقط|كافي|يكفي|شكر\w*|اشكر\w*|مشكور\w*|تسلم\w*|ممنون\w*)(?!\w)|هدي[هة]', clean))
    # We already asked for the add-on's colour; without a colour, age or size, do not ask it again.
    wants = product_variants.requested(text)
    return bool(re.search(r'يا لون تختار(?:ين)?\s+ل', checkout.normalized(last_reply))
                and not wants['colors'] and not wants['sizes'] and product_variants.child_age(text) is None
                and not wants_other_colour(text) and not re.match(r'(?:لا(?!\w)|ما\s*اريد|ماريد|كافي|يكفي)', clean))
