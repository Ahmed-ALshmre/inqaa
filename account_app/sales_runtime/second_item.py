"""Second-item real-offer pitch (max once per conversation) and multi-child pricing via pricing.py."""
import re

from .. import checkout, child_size_index, customer_copy, pricing, product_variants
from .intent import is_scope_closed
from .wording import quote_amounts

_DECLINED_SECOND_RE = re.compile(
    r'(?<!\w)(?:لا|بس|فقط|يكفي|كافي)\s*(?:قطع[هة]\s*وحد[هة]|وحد[هة]|واحد[هة]?|هاي\s*بس|ما\s*اريد\s*ثاني)(?!\w)'
    r'|(?:^|\s)(?:لا\s+شكراً?|لا\s+شكرا|ما\s*اريد\s*(?:ثاني[هة]?|قطعتين|عرض))(?!\w)'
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


def second_item_already_offered(accepted_replies, state: dict | None = None) -> bool:
    if (state or {}).get('second_item_offered') or (state or {}).get('second_item_declined'):
        return True
    for part in (accepted_replies or ()):
        if isinstance(part, dict) and (part.get('second_item_offer') or part.get('question_field') == 'offer.quantity'):
            return True
    return False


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

    photos = []
    if product_photos:
        # Prefer 2 available color photos of same product (or available alternatives for same/other stated child age)
        same_photos = product_photos(product, [])[:2]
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
    text_part = dict(
        type='text', text=q_txt,
        second_item_offer=True,
        question_field='offer.quantity',
        question_stage='second-item-offer',
    )
    return [*photos[:2], text_part]


def build_two_children_parts(db, store_id: str, catalog, product: dict | None, text: str,
                             *, product_photos=None, delivery_fee: int | None = None,
                             gender: str = 'female') -> list[dict] | None:
    """When customer states 2 child ages (e.g. 'عمر 4 وعمر 7'), propose 1 piece per age and compute exact total via pricing.py."""
    ages = product_variants.child_ages(text)
    if len(ages) < 2:
        return None
    ages = ages[:2]
    age_months_list = [round(float(a) * 12) for a in ages]
    cmap = child_size_index.load_cm_age_map(db, store_id)
    chosen_products = []
    for am in age_months_list:
        if product and child_size_index.available_for_age(product, am, cm_map=cmap):
            chosen_products.append((am, product))
        else:
            alts = child_size_index.rank_alternatives(
                db, store_id, catalog.products, source_product=product, age_months=am, limit=1, cm_map=cmap,
            )
            if alts:
                chosen_products.append((am, alts[0]))
    if len(chosen_products) < 2:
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
    q_amounts = quote_amounts(q)
    subtotal_txt = customer_copy.chat_amount(q['product_total'])
    if q_amounts.get('total') is not None:
        total_phrase = f'مجموع القطعتين {subtotal_txt} ومع التوصيل يصير {customer_copy.chat_amount(q_amounts["total"])}'
    else:
        total_phrase = f'مجموع القطعتين {subtotal_txt}'
    male = gender == 'male'
    ask = 'يا ألوان تختار لكل طفل؟' if male else 'يا ألوان تختارين لكل طفل؟'
    reply = f'متوفر لكل طفل: {item_desc}، {total_phrase}. {ask}'
    photos = []
    if product_photos:
        seen = set()
        for _, prod in chosen_products:
            for ph in product_photos(prod, [])[:1]:
                if ph.get('url') and ph['url'] not in seen:
                    seen.add(ph['url'])
                    photos.append(dict(ph))
    return [*photos[:2], dict(
        type='text', text=reply,
        two_children_quote=True,
        quoted_total=q_amounts.get('total') if q_amounts.get('total') is not None else q['product_total'],
        quoted_product_total=q['product_total'],
        question_field='cart.new.color',
    )]
