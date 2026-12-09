"""Catalog pricing shared by checkout, receipts and exported orders."""
import re
from decimal import Decimal

DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")


def clean(value):
    return str(value or "").translate(DIGITS).replace("أ", "ا").replace("إ", "ا")


def money(value):
    text = clean(value).replace(",", "").replace("٬", "")
    # An explicitly labelled former price is not a second current amount.
    # Unlabelled multiple numbers remain ambiguous and must fail closed.
    former = re.fullmatch(r'\s*(\d+(?:\.\d+)?\s*(?:الف|الاف|آلاف)?)\s+بدل\s+\d+(?:\.\d+)?\s*(?:الف|الاف|آلاف)?\s*', text)
    if former:
        text = former[1]
    matches = list(re.finditer(r"\d+(?:\.\d+)?", text))
    if len(matches) != 1:
        raise ValueError("سعر المنتج غير واضح؛ حدّث السعر قبل تثبيت الطلب")
    amount = Decimal(matches[0].group())
    if re.match(r"\s*(?:الف|الاف|آلاف)", text[matches[0].end():]):
        amount *= 1000
    if amount < 0 or amount != int(amount) or text.strip().startswith("-"):
        raise ValueError("سعر المنتج غير صحيح")
    return int(amount)


_PRICE_AMOUNT = r"\d+(?:[,.٬]\d{3})*(?:\.\d+)?\s*(?:الف|الاف|آلاف)?"
_SINGLE_PRICE = re.compile(
    r"(?<!\w)و?(?:سعر\s+)?(?:ال)?قطع[ةه]\s*"
    r"(?:(?:ال)?(?:واحد[ةه]|مفرد[ةه])\s*)?(?:بسعر\s*|بـ?\s*)?"
    r"(" + _PRICE_AMOUNT + r")(?![\w.,٬])"
)
_OFFER_QUANTITY = re.compile(
    r"(?<!\w)و?(?:(?:بكج|باكج)\s+)?(?:(\d+)\s*قطع(?:ة)?|(?:ال)?قطعتين|(?:ال)?قطعتان)\s*"
    r"(?:بسعر\s*|بـ?\s*|سعر(?:ه|ها|هن|هم)?\s*(?:بـ?\s*)?)"
    r"(\d+(?:[,.٬]\d{3})*(?:\.\d+)?)\s*(الف|الاف|آلاف)?"
)


def _retail_price(raw):
    """Read a labelled single price beside quantity offers, never the first number."""
    offers = list(_OFFER_QUANTITY.finditer(raw))
    singles = [match for match in _SINGLE_PRICE.finditer(raw)
               if not any(offer.start() <= match.start() < offer.end() for offer in offers)]
    if offers and not singles:
        # A plain monetary amount at the start is the single-item price when
        # every later amount belongs to an explicitly labelled quantity offer.
        # "12000 أو قطعتين ب20000" is not an offer-only price to divide by two.
        prefix = re.sub(r'(?:او|و|[,،])\s*$', '', raw[:offers[0].start()].strip()).strip()
        remainder = _OFFER_QUANTITY.sub('', raw[offers[0].start():])
        if re.fullmatch(_PRICE_AMOUNT, prefix) and not re.search(r'\d', remainder):
            return money(prefix)
        raise ValueError("سعر القطعة غير واضح؛ حدّث السعر قبل تثبيت الطلب")
    if not singles or not offers:
        return None
    prices = {money(match[1]) for match in singles}
    if len(prices) != 1:
        raise ValueError("أسعار القطعة متعارضة؛ راجع بيانات المنتج قبل تثبيت الطلب")
    # Every number must belong to an explicit price/quantity clause. An extra
    # unlabelled amount could be a conflicting price, not an approved discount.
    remainder = _SINGLE_PRICE.sub('', _OFFER_QUANTITY.sub('', raw))
    if re.search(r'\d', remainder):
        raise ValueError("سعر المنتج غير واضح؛ حدّث السعر قبل تثبيت الطلب")
    return prices.pop()


def delivery_terms(product):
    """Return the minimum free quantity and any documented nationwide fee."""
    shipping = clean(product.get('delivery')).strip()
    fixed = re.fullmatch(r'(?:ال)?توصيل\s+(?:بـ?\s*)?(' + _PRICE_AMOUNT +
                         r')\s*(?:د\.?ع\.?|دينار)?\s*(?:ل(?:كل|جميع)\s+(?:ال)?محافظات)?[.!]?', shipping)
    if fixed:
        fee = money(fixed[1])
        return (None, fee) if fee else (1, None)
    for source in (shipping, clean(product.get('offer'))):
        free = re.search(r'(?:ال)?توصيل\s+مجاني', source)
        if not free:
            continue
        if re.search(r'(?:مو|ماكو|ليس|غير)\s*$', source[:free.start()]):
            continue
        tail = source[free.end():]
        condition = re.match(r'\s*(?:ل(?:ي)?\s*|عند\s+(?:شراء\s+)?|للـ?\s*|مع\s+|على\s+)'
                             r'(?:(?:ال)?قطعت(?:ين|ان)|(\d+)\s*قطع[ةه]?)', tail)
        if condition:
            return (int(condition[1]) if condition[1] else 2), None
        # Offer text can put the quantity before the delivery clause.
        if source != shipping:
            offers = {int(m[1]) if m[1] else 2 for m in _OFFER_QUANTITY.finditer(source[:free.start()])}
            if len(offers) == 1:
                return offers.pop(), None
        if not re.match(r'\s*(?:فقط|اذا|بشرط|عند|مع|على|ل(?:ي\s|\w))', tail):
            return 1, None
        if re.fullmatch(r'\s*ل(?:كل|جميع)\s+(?:ال)?محافظات[.!]?', tail):
            return 1, None
    return None, None


def base_terms(product):
    raw = clean(product.get("price"))
    # The price field defines the sale unit. Notes and offers may describe the
    # contents of a package or a multi-item discount without changing that unit.
    counts = {int(n) for n in re.findall(r"(\d+)\s*قطع", raw)}
    if re.search(r"(?:بكج|باكج)\s+(?:ال)?قطعت(?:ين|ان)", raw):
        counts.add(2)
    # A leading unit price followed by "بكج قطعتين" is a retail offer.
    # A price starting with "بكج" still denotes a package-only sale.
    bundle = bool(re.search(r"بكج|باكج", raw)) and bool(counts) and not re.match(r'^\s*' + _PRICE_AMOUNT + r'\s*(?:او|و|[,،])\s*', raw)
    if bundle and len(counts) != 1:
        raise ValueError("عدد قطع البكج غير واضح؛ راجع بيانات المنتج")
    size = counts.pop() if bundle else 1
    # Remove the piece count, never concatenate it with the monetary amount.
    price = _retail_price(raw) if not bundle else None
    if price is None:
        price = money(re.sub(r"\d+\s*قطع", "", raw))
    if price <= 0 or size <= 0:
        raise ValueError("سعر المنتج أو عدد قطع البكج غير صحيح")
    free_quantity, _ = delivery_terms(product)
    return size, price, bool(free_quantity and size >= free_quantity)


def product_discount(value):
    if value in (None, ''):
        return 0
    amount = str(value).translate(DIGITS).strip()
    if isinstance(value, bool) or not re.fullmatch(r'[0-9]{1,9}', amount):
        raise ValueError('اكتب مبلغ الخصم بالدينار كعدد صحيح.')
    return int(amount)


def terms(product):
    size, price, free_delivery = base_terms(product)
    discount = product_discount(product.get('discount_iqd'))
    if discount >= price:
        raise ValueError('خصم المنتج لازم يكون أقل من سعر البيع.')
    return size, price - discount, free_delivery


def offer_tiers(product):
    """Return explicit quantity/total promotions; never infer a discount."""
    size, retail, _ = base_terms(product)
    _, effective, _ = terms(product)
    if size != 1:
        return []
    tiers = {}
    for key in ("price", "offer", "bundle_contents", "notes"):
        source = clean(product.get(key)).replace("،", " ")
        for match in _OFFER_QUANTITY.finditer(source):
            count = int(match[1]) if match[1] else 2
            if not 2 <= count <= 20:
                continue
            total = money(match[2] + (" الف" if match[3] else ""))
            if total <= 0 or total >= count * retail:
                continue
            if count in tiers and tiers[count] != total:
                raise ValueError("أسعار العرض متعارضة؛ راجع بيانات المنتج قبل تثبيت الطلب")
            tiers[count] = total
    return sorted((count, amount) for count, amount in tiers.items() if amount < count * effective)


def _best_price(count, regular, tiers):
    """Find the cheapest valid combination of published offers and single units."""
    choices = [(1, regular)] + tiers
    best = [(0, [])]
    for quantity in range(1, count + 1):
        candidates = [(best[quantity - n][0] + amount,
                       best[quantity - n][1] + [(n, amount)])
                      for n, amount in choices if n <= quantity]
        best.append(min(candidates, key=lambda candidate: candidate[0]))
    amount, units = best[count]
    promotions = []
    for size, total in tiers:
        bundles = units.count((size, total))
        if bundles:
            promotions.append(dict(quantity=size, unit_total=total,
                                   bundles=bundles, amount=bundles * total))
    return amount, promotions, units.count((1, regular))


def expand_bundles(items, catalog):
    """Convert an explicitly labelled package to pieces without guessing variants."""
    if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
        raise ValueError("تفاصيل القطع غير واضحة؛ حددي القطع المطلوبة")
    products = {str(p["product_id"]): p for p in catalog}
    expanded = []
    for item in items:
        product = products.get(str(item.get("product_id")), {})
        if not product:
            expanded.append(dict(item))
            continue
        size, _, _ = terms(product)
        count = int(item.get("quantity", 1))
        if not 1 <= count <= 20:
            raise ValueError("عدد القطع غير صحيح")
        marker = clean(item.get("notes"))
        same_product_rows = sum(str(row.get("product_id")) == str(item.get("product_id")) for row in items)
        package = item.get("quantity_unit") == "bundle" or (item.get("quantity_unit") != "piece" and same_product_rows == 1 and count == 1 and bool(re.search(r"بكج|باكج", marker)))
        color = str(item.get("color") or "").strip()
        colors = [v.strip() for v in re.split(r"[،,]" if re.search(r"[،,]", color) else r"\s+و(?=ال|ماروني|وردي|تركوازي|ازرق|أزرق|اسود|أسود)", color) if v.strip()]
        if size > 1 and (package or (count == 1 and len(colors) == size)):
            if re.search(r"[,،]|\d\s+و\s*\d", str(item.get('size') or '')):
                raise ValueError("سجلي كل قياس من البكج في سطر مستقل مع لونه")
            if len(colors) == size:
                for choice in colors:
                    expanded.append(dict(item, color=choice, quantity=count, quantity_unit="piece", notes=re.sub(r"بكج|باكج", "مجموعة", str(item.get("notes") or ""))))
            elif len(colors) == 1:
                expanded.append(dict(item, quantity=count * size, quantity_unit="piece", notes=re.sub(r"بكج|باكج", "مجموعة", str(item.get("notes") or ""))))
            else:
                raise ValueError("حددي ألوان وقياسات قطع البكج حتى أثبتها بصورة صحيحة")
        else:
            expanded.append(dict(item))
    return expanded


def is_warehouse_clearance(product):
    """True when a product is in clearance or actively synced with Menger warehouse liquidation."""
    if not isinstance(product, dict):
        return False
    return bool(product.get('clearance') is True or (product.get('_warehouse_live') or {}).get('enabled'))


def clearance_addon_discount(product):
    """Approved 1,000–2,000 IQD add-on discount when a warehouse/clearance model is added to an order.

    Returns 0 if the product already carries its own discount_iqd or is a multi-piece bundle,
    preserving exact existing pricing while rewarding multi-item warehouse liquidation.
    """
    if not is_warehouse_clearance(product):
        return 0
    if product_discount(product.get('discount_iqd')) > 0:
        return 0
    try:
        size, price, _ = terms(product)
    except (TypeError, ValueError):
        return 0
    if size != 1 or price <= 2000:
        return 0
    return 2000 if price >= 15000 else 1000


def quote(items, catalog, default_delivery):
    products = {str(p["product_id"]): p for p in catalog}
    groups = {}
    for item in items:
        groups.setdefault(str(item["product_id"]), []).append(item)
    group_pids = list(groups.keys())
    addon_eligible = set()
    if len(group_pids) >= 2:
        qualifying = [pid for pid in group_pids if clearance_addon_discount(products[pid]) > 0]
        if qualifying:
            # If every model in the basket is warehouse/clearance, discount the added model(s)
            # beyond the first anchor model; otherwise discount each qualifying liquidation model.
            addon_eligible = set(qualifying[1:] if len(qualifying) == len(group_pids) else qualifying)
    priced, summaries, total, total_addon_discount, fees = [], [], 0, 0, []
    for pid, rows in groups.items():
        size, price, _ = terms(products[pid])
        count = sum(int(i.get("quantity") or 1) for i in rows)
        free_quantity, fixed_fee = delivery_terms(products[pid])
        fees.append(0 if free_quantity and count >= free_quantity
                    else fixed_fee if fixed_fee is not None else default_delivery)
        if count % size:
            raise ValueError(f"{products[pid].get('product_name', '')} يباع بكج من {size} قطع؛ اختاري عدد قطع من مضاعفات {size} قبل التثبيت")
        addon_discount = 0
        if size == 1:
            amount, promotions, regular_count = _best_price(count, price, offer_tiers(products[pid]))
            if pid in addon_eligible and regular_count > 0:
                per_unit = clearance_addon_discount(products[pid])
                addon_discount = per_unit * regular_count
                amount = max(0, amount - addon_discount)
                total_addon_discount += addon_discount
        else:
            amount, promotions, regular_count = count // size * price, [], 0
        total += amount
        summaries.append(dict(product_id=pid, bundle_size=size, bundles=count // size,
                              amount=amount, items=rows, promotions=promotions,
                              regular_count=regular_count, regular_price=price,
                              addon_discount_iqd=addon_discount))
        base, remainder = divmod(amount, count)
        # Integer dinars must add up exactly, even when 25000 / 3 is recurring.
        for row in rows:
            quantity = int(row.get("quantity") or 1)
            high = min(quantity, remainder)
            for n, unit in ((high, base + 1), (quantity - high, base)):
                if n:
                    basis = ("clearance_addon_discount" if addon_discount
                             else "offer_allocation" if promotions
                             else "package_allocation" if size > 1 else "unit")
                    priced.append(dict(row, quantity=n, unit_price=unit, price_basis=basis))
            remainder -= high
    delivery = None if None in fees else max((int(fee) for fee in fees), default=int(default_delivery or 0))
    return dict(items=priced, groups=summaries, product_total=total, delivery_fee=delivery,
                total_addon_discount_iqd=total_addon_discount)
