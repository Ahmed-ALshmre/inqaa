"""Store-scoped stock for individual color and size combinations."""
from collections import Counter, defaultdict
from contextlib import contextmanager
import hashlib
import json
import re

try:
    from . import child_fit, product_variants as variants
except ImportError:
    import child_fit
    import product_variants as variants


CANCELLED = {'cancelled', 'canceled', 'ملغي'}
GENERAL = 'general'
DETAILED = 'detailed'
FREE_SIZE = 'فري سايز'
WEIGHT_STOCK = 'حسب الوزن'
STOPPED = re.compile(r'نفذ|نافذ|نافد|خلص|غير متوفر|مو متوفر|not available|\bout\b', re.I)

# Standard Chinese kids height codes (cm) used in Menger warehouse -> canonical age months.
CHINESE_KIDS_SIZE_MONTHS = {
    66: 6,
    70: 6,
    73: 9,
    80: 12,
    90: 24,
    100: 36,
    110: 48,
    120: 60,
    130: 72,
    140: 84,
    150: 96,
    160: 108,
    170: 120,
}
_SIZE_PREFIX_RE = re.compile(r'^(?:(?:ال)?(?:قياس|مقاس|سايز)|size|eu)\s*[:\-]?\s*', re.I)
_KIDS_CM_RE = re.compile(r'^(\d{2,3})\s*(?:سم|سانتي|سنتيمتر|cm)?$', re.I)
_EXPLICIT_EU_SIZE_RE = re.compile(r'^(3[2-9]|[45]\d|6[0-4])$')


class StockError(ValueError):
    def __init__(self, product_id, rows, key=None, quantity=0):
        self.product_id = product_id
        self.available = [row for row in rows if row['quantity'] > 0]
        self.requested = dict(color=key[0], size=key[1], quantity=quantity) if key else {}
        label = ' / '.join(value for value in (key or ()) if value)
        message = f'الكمية المطلوبة غير متوفرة ({label}).' if label else 'الكمية المطلوبة غير متوفرة.'
        super().__init__(message)

    def feedback(self):
        return dict(product_id=self.product_id, requested=self.requested, available=self.available)


def init(db):
    db.execute("""CREATE TABLE IF NOT EXISTS general_product_stock (
        store_id TEXT NOT NULL, product_id TEXT NOT NULL,
        PRIMARY KEY(store_id, product_id))""")
    db.execute("""CREATE TABLE IF NOT EXISTS product_variant_stock (
        store_id TEXT NOT NULL, product_id TEXT NOT NULL, color TEXT NOT NULL, size TEXT NOT NULL,
        quantity INTEGER NOT NULL CHECK(quantity >= 0),
        PRIMARY KEY(store_id, product_id, color, size))""")
    db.execute("""CREATE TABLE IF NOT EXISTS order_variant_stock (
        order_id INTEGER NOT NULL, store_id TEXT NOT NULL, product_id TEXT NOT NULL,
        color TEXT NOT NULL, size TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity > 0),
        PRIMARY KEY(order_id, store_id, product_id, color, size))""")


@contextmanager
def transaction(db):
    """Keep order, quantity and reservation changes in the same SQLite transaction."""
    nested = db.in_transaction
    db.execute('SAVEPOINT variant_stock_write' if nested else 'BEGIN IMMEDIATE')
    try:
        yield
    except BaseException:
        if nested:
            db.execute('ROLLBACK TO variant_stock_write')
            db.execute('RELEASE variant_stock_write')
        else:
            db.rollback()
        raise
    else:
        if nested:
            db.execute('RELEASE variant_stock_write')
        else:
            db.commit()


def rows_by_product(db, store, *, active_only=False):
    if not db or not db.execute("SELECT 1 FROM sqlite_master WHERE name='product_variant_stock'").fetchone():
        return {}
    grouped = defaultdict(list)
    filter_mode = ('AND NOT EXISTS (SELECT 1 FROM general_product_stock g WHERE g.store_id=s.store_id '
                   'AND g.product_id=s.product_id)' if active_only else '')
    for product, color, size, count in db.execute(f"""SELECT s.product_id,s.color,s.size,s.quantity
        FROM product_variant_stock s WHERE s.store_id=? {filter_mode} ORDER BY s.product_id,s.color,s.size""", (store,)):
        grouped[product].append(dict(color=color, size=size, quantity=count))
    return grouped


def _warehouse_sync_module():
    try:
        from . import warehouse_sync
        return warehouse_sync
    except ImportError:
        try:
            import warehouse_sync
            return warehouse_sync
        except ImportError:
            return None


def with_stock(db, store, products):
    stock = rows_by_product(db, store, active_only=True)
    result = [dict(p, variant_stock=stock[p['product_id']])
              if p.get('store_id', store) == store and p['product_id'] in stock else p for p in products]
    ws = _warehouse_sync_module()
    if ws is not None and db is not None:
        return ws.apply_live_stock(db, store, result)
    return result


def general_products(db, store):
    return {row[0] for row in db.execute('SELECT product_id FROM general_product_stock WHERE store_id=?', (store,))}


def mode_for(product_id, rows, general):
    return DETAILED if rows and product_id not in general else GENERAL


def set_mode(db, store, product_id, mode):
    if mode == GENERAL:
        db.execute('INSERT OR IGNORE INTO general_product_stock VALUES(?,?)', (store, product_id))
    else:
        db.execute('DELETE FROM general_product_stock WHERE store_id=? AND product_id=?', (store, product_id))


def revision(rows, mode):
    return hashlib.sha256(json.dumps([mode, rows], sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def color_key(value):
    return variants.single_color(value) or variants.normalized(value).strip()


def _clean_size_token(value):
    text = str(value or '').strip()
    text = _SIZE_PREFIX_RE.sub('', text)
    text = variants.normalize_size_words(text)
    text = re.sub(r'(?<!\w)(?:ال)?(?:سمول|small)(?!\w)', 'S', text, flags=re.I)
    text = re.sub(r'(?<!\w)(?:ال)?(?:ميديوم|ميديم|medium)(?!\w)', 'M', text, flags=re.I)
    return variants.normalized(text).strip()


def chinese_kids_months(value):
    clean = _clean_size_token(value)
    match = _KIDS_CM_RE.fullmatch(clean)
    if not match:
        return None
    return CHINESE_KIDS_SIZE_MONTHS.get(int(match[1]))


def explicit_clothing_size(value):
    clean = _clean_size_token(value)
    if not clean:
        return ''
    if variants.FREE_SIZE_RE.fullmatch(clean):
        return FREE_SIZE
    upper = clean.upper()
    if variants.SIZE_RE.fullmatch(upper) or _EXPLICIT_EU_SIZE_RE.fullmatch(upper):
        return upper
    return ''


def _has_explicit_clothing_stock(product):
    return any(
        row.get('size') and row['size'] not in (WEIGHT_STOCK, '') and not str(row['size']).endswith(' شهر')
        for row in (product.get('variant_stock') or [])
    )


def size_key(product, value='', age_months=None, *, allow_explicit_clothing=False):
    mode = product.get('size_system')
    if mode == 'none':
        return ''
    data = variants.size_data(product.get('sizes'))
    is_kids_product = bool(
        product.get('audience') in {'boys', 'girls', 'children'}
        or product.get('store_id') in ('baraah-kids', 'nasmat-tifl')
    )
    is_age_product = bool(
        mode == 'age'
        or (data['years'] and not data['known'])
        or any(str(row.get('size') or '').endswith(' شهر') for row in (product.get('variant_stock') or []))
        or (is_kids_product and not data['known'] and not data['weights']
            and not str(product.get('sizes') or '').strip())
    )
    clean = _clean_size_token(value)
    if variants.FREE_SIZE_RE.fullmatch(clean):
        return FREE_SIZE
    if not is_age_product:
        explicit = explicit_clothing_size(clean)
        if explicit and (allow_explicit_clothing or _has_explicit_clothing_stock(product)):
            return explicit
    if variants.is_free_size_product(product) and not data['known']:
        return FREE_SIZE
    if mode == 'weight' or (mode in (None, '', 'legacy') and variants.weight_only_ranges(product)):
        return WEIGHT_STOCK
    if is_age_product:
        if age_months is None:
            months = re.fullmatch(r'(\d{1,3})\s*(?:اشهر|شهر|شهور)', clean)
            if months:
                return f'{int(months[1])} شهر'
            cm_months = chinese_kids_months(clean)
            if cm_months is not None:
                return f'{cm_months} شهر'
            age = variants.child_age(clean)
            if age is None:
                age = variants.year_size(clean)
            age_months = round(age * 12) if age is not None else None
        if type(age_months) is int and product.get('variant_stock') and data['years']:
            # An approved off-range age is sold as the nearest real garment size.
            low = round(min(lo for lo, _ in data['years']) * 12)
            high = round(max(hi for _, hi in data['years']) * 12)
            down, up = child_fit.flex(product)
            if down and low - down <= age_months < low:
                age_months = low
            elif up and high < age_months <= high + up:
                age_months = high
        return f'{age_months} شهر' if type(age_months) is int else ''
    return clean.upper()


def validated_rows(product, supplied):
    if not isinstance(supplied, list) or len(supplied) > 500:
        raise ValueError('أدخل حتى 500 تركيبة لون وقياس لهذا المنتج.')
    normalized = {}
    listed_colors = {color_key(label) for label in re.split(r'[،,؛;\n]+', str(product.get('colors') or ''))}
    listed_colors.update(variants.colors(product.get('colors')))
    listed_colors.discard('')
    for row in supplied:
        if not isinstance(row, dict) or any(not isinstance(row.get(field), str) or len(row[field]) > 80
                                            for field in ('color', 'size')):
            raise ValueError('بيانات اللون والقياس غير صحيحة.')
        count = row.get('quantity')
        if type(count) is not int or not 0 <= count <= 1000000:
            raise ValueError('العدد المتبقي يجب أن يكون عدداً صحيحاً من صفر إلى مليون.')
        color, size = color_key(row['color']), size_key(product, row['size'])
        if len(variants.colors(row['color'])) > 1 or (product.get('colors') and not color):
            raise ValueError('حدد لوناً واحداً لكل سطر مخزون.')
        if color and color not in listed_colors:
            raise ValueError('اختر لوناً من ألوان المنتج، أو أضف اللون إلى البطاقة أولاً.')
        if not size and (product.get('sizes') or product.get('size_system') in {'age', 'clothing', 'shoe'}):
            raise ValueError('حدد قياساً واحداً لكل سطر مخزون.')
        if size == FREE_SIZE and not variants.is_free_size_product(product):
            raise ValueError('الفري سايز لازم يكون مسجلاً ضمن قياسات المنتج.')
        if size and size not in {FREE_SIZE, WEIGHT_STOCK} and (
                not (variants.SIZE_RE.fullmatch(size) or re.fullmatch(r'\d{1,3}(?:\.5)?|\d+ شهر', size)) or
                ('شهر' not in size and variants.order_choice_error(product, 'size', row['size']))):
            raise ValueError('استخدم قياساً مفرداً من مقاسات المنتج، أو عمر القياس للأطفال بالأشهر.')
        if 'شهر' in size:
            months = int(size.split()[0])
            low, high = product.get('age_min_months'), product.get('age_max_months')
            if (not 0 <= months <= 216 or low is not None and months < low or high is not None and months > high
                    or product.get('size_system') != 'age' and
                    not any(a * 12 <= months <= b * 12 for a, b in variants.size_data(product.get('sizes'))['years'])):
                raise ValueError('العمر المدخل خارج قياسات هذا المنتج.')
        if (color, size) in normalized:
            raise ValueError('هذا اللون والقياس مكرران في المخزون.')
        normalized[color, size] = count
    return [dict(color=color, size=size, quantity=count) for (color, size), count in sorted(normalized.items())]


def replace(db, store, product_id, rows):
    keys = {(row['color'], row['size']) for row in rows}
    allocated = db.execute("""SELECT DISTINCT color,size FROM order_variant_stock
        WHERE store_id=? AND product_id=?""", (store, product_id))
    if any(tuple(row) not in keys for row in allocated):
        raise ValueError('توجد طلبات مرتبطة بهذي التركيبة. خلّ العدد صفراً حتى توقف بيعها.')
    db.execute('DELETE FROM product_variant_stock WHERE store_id=? AND product_id=?', (store, product_id))
    db.executemany('INSERT INTO product_variant_stock VALUES(?,?,?,?,?)', [
        (store, product_id, row['color'], row['size'], row['quantity']) for row in rows])


def line_key(product, item):
    color = color_key(item.get('color'))
    size = size_key(product, item.get('size'), item.get('age_months'))
    if size == WEIGHT_STOCK and not any(item.get(field) for field in ('size', 'weight', 'weight_kg')):
        size = ''
    return color, size


_MONTHS_SIZE_RE = re.compile(r'^(\d{1,3})\s*شهر$')


def _months_of_size(size_str):
    match = _MONTHS_SIZE_RE.fullmatch(str(size_str or '').strip())
    return int(match[1]) if match else None


def resolve_age_stock_size(rows, requested_size):
    """Map an intermediate/boundary child age (e.g. '9 شهر', '15 شهر', '18 شهر')
    to the matching discrete kids warehouse size step without bypassing exact OOS rows.

    Tolerance per Chinese kids step (e.g. 80 = 12 شهر, 90 = 24 شهر, 100 = 36 شهر):
      - Bottom step (e.g. 12 شهر / 80): [m - 3, m + 4] -> 9..16 months (9 months to 1y 4m).
      - Higher step when (m - 12) also exists: [m - 7, m + 4] -> e.g. 17..28 months for 24 شهر (90),
        29..40 months for 36 شهر (100), keeping continuous gap-free bands for half-year ages.
      - Higher step when it is the product's minimum size: [m - 3, m + 4].
    """
    req = str(requested_size or '').strip()
    req_m = _months_of_size(req)
    if req_m is None or not rows:
        return req
    row_months = sorted({m for r in rows if (m := _months_of_size(r.get('size'))) is not None})
    if not row_months:
        return req
    # Never override an exact row (even if its quantity is 0 for a requested color).
    if req_m in row_months:
        return req
    row_set = set(row_months)
    candidates = []
    for idx, m in enumerate(row_months):
        if m < 12:
            lo, hi = max(1, m - 2), m + 2
        else:
            prev_m = row_months[idx - 1] if idx > 0 else None
            prev_gap = (m - prev_m) if prev_m is not None else None
            if m >= 24 and prev_gap == 12:
                lo = m - 7
            elif m >= 84 and prev_gap is not None and 12 < prev_gap <= 24:
                # Older-kids multi-year bracket (e.g. P028 11y=132m & 13y=156m -> 12y=144m fits 156m)
                lo = prev_m + 5
            else:
                lo = m - 3
            hi = m + 4
        if lo <= req_m <= hi:
            # Prefer smallest absolute gap; slight upward preference for kids growing room on exact ties.
            candidates.append((abs(m - req_m), 0 if m >= req_m else 1, m))
    if not candidates:
        return req
    candidates.sort()
    return f'{candidates[0][2]} شهر'


def friendly_size_label(size_str):
    """Format internal kids age-month keys (e.g. '24 شهر', '36 شهر') into natural Iraqi Arabic."""
    text = str(size_str or '').strip()
    m = _months_of_size(text)
    if m is None or m < 12:
        return text
    years, rem = divmod(m, 12)
    y_txt = 'سنة' if years == 1 else ('سنتين' if years == 2 else f'{years} سنوات')
    if rem == 0:
        return y_txt
    if rem == 6:
        return f'{y_txt} ونص'
    return f'{y_txt} و{rem} أشهر' if rem >= 3 else (f'{y_txt} وشهرين' if rem == 2 else f'{y_txt} وشهر')


def age_fit_band_text(size_str):
    """Return a concise Arabic fit-range description for a kids age-step size (e.g. 12 شهر)."""
    m = _months_of_size(size_str)
    if m is None or m < 12:
        return ''
    lo = m - 3 if m == 12 else m - 6
    hi = m + 4
    def _fmt(months):
        y, rem = divmod(months, 12)
        if y == 0:
            return f'{rem} أشهر'
        y_txt = 'سنة' if y == 1 else ('سنتين' if y == 2 else f'{y} سنوات')
        if rem == 0:
            return y_txt
        if rem == 6:
            return f'{y_txt} ونص'
        return f'{y_txt} و{rem} أشهر' if rem >= 3 else (f'{y_txt} وشهرين' if rem == 2 else f'{y_txt} وشهر')
    return f'يلبّس تقريباً من {_fmt(lo)} إلى {_fmt(hi)}'


def choices(product, *, color='', size=''):
    color = color_key(color)
    size = size_key(product, size) if size else ''
    rows = product.get('variant_stock', [])
    if size:
        size = resolve_age_stock_size(rows, size)
    return [row for row in rows if row['quantity'] > 0
            and (not color or row['color'] == color) and (not size or row['size'] == size)]


def target(text):
    """Read explicit variant labels from the current question."""
    wanted = variants.requested(text)
    size = wanted['sizes'][0] if len(wanted['sizes']) == 1 else ''
    color = wanted['colors'][0] if len(wanted['colors']) == 1 else ''
    return color, size


def availability_error(text, context):
    if not context:
        return False
    available = context['available']
    uses_months = any(str(row.get('size') or '').endswith(' شهر') for row in available)
    for clause in re.split(r'[.،؛\n]+', variants.normalized(text)):
        if clause.rstrip().endswith(('؟', '?')):
            continue
        if not re.search(r'متوفر|موجود|اكدر احجز|اكو', clause) or re.search(
                r'(?<!\w)(?:مو|ما|غير|لا|ماكو|نفذ|خلص)(?!\w)', clause):
            continue
        # Clauses describing OTHER/alternative models (e.g. "أرفقتلج هالموديلات المتوفرة لعمر 4 سنوات")
        # must NOT be validated against the rejected/OOS focus product's warehouse stock!
        if re.search(r'بديل|بدائل|موديل(?:ات)?\s+(?:ثاني|اخر|غير|بديل)|الموديلات\s+المتوفرة|ارفق|المرفق|غير\s+موديل', clause):
            continue
        named = variants.requested(clause)
        clause_sizes = list(named['sizes'])
        if not clause_sizes and uses_months:
            age_y = variants.child_age(clause)
            if age_y is not None:
                clause_sizes = [f'{round(float(age_y) * 12)} شهر']
        colors = named['colors'] or ([context['color']] if context['color'] else [])
        norm_colors = {variants.normalized(c) for c in colors if c}
        raw_sizes = clause_sizes or ([context['size']] if context['size'] else [])
        sizes = []
        for s in raw_sizes:
            s_norm = s
            if uses_months and s_norm and not str(s_norm).strip().endswith(' شهر'):
                age_y = variants.child_age(str(s_norm))
                if age_y is None:
                    age_y = variants.year_size(str(s_norm))
                if age_y is not None:
                    s_norm = f'{round(float(age_y) * 12)} شهر'
                else:
                    cm_m = chinese_kids_months(s_norm)
                    if cm_m is not None:
                        s_norm = f'{cm_m} شهر'
            sizes.append(resolve_age_stock_size(available, s_norm))
        # A color by itself can be confirmed while a size is still open.
        explicit = bool(named['colors'] or clause_sizes)
        quantity = context.get('requested_quantity') or 1
        matching = [row for row in available if (not norm_colors or variants.normalized(row['color']) in norm_colors)
                    and (not sizes or row['size'] in sizes)]
        ctx_size = resolve_age_stock_size(available, context['size']) if context.get('size') else ''
        same_choice = (not explicit or (norm_colors == ({variants.normalized(context['color'])} if context.get('color') else set()) and sizes == [ctx_size]))
        if not matching or (same_choice and colors and sizes and sum(row['quantity'] for row in matching) < quantity):
            return True
    return False


def reservation_changes(db, order_id, store, items, products):
    old = {}
    if order_id is not None and db.execute("SELECT 1 FROM sqlite_master WHERE name='order_variant_stock'").fetchone():
        old = {(pid, color, size): units for pid, color, size, units in db.execute(
            'SELECT product_id,color,size,quantity FROM order_variant_stock WHERE order_id=? AND store_id=?',
            (order_id, store))}
    wanted = Counter()
    stock = rows_by_product(db, store, active_only=True)
    catalog = {p['product_id']: p for p in products}
    ws = _warehouse_sync_module()
    warehouse_managed = {
        pid for pid, p in catalog.items() if (p.get('_warehouse_live') or {}).get('enabled')
    }
    if ws is not None and db is not None:
        warehouse_managed |= ws.enabled_product_ids(db, store)
    # Read-only warehouse rule: never deduct local SQLite variant stock for warehouse-managed products,
    # while still validating requested variant quantities against live warehouse stock before booking.
    warehouse_wanted = Counter()
    for pid in warehouse_managed:
        stock.pop(pid, None)
    paused = {pid for pid, _, _ in old if pid not in stock}
    for item in items:
        pid = item.get('product_id')
        if pid in warehouse_managed and pid in catalog and catalog[pid].get('variant_stock'):
            key = line_key(catalog[pid], item)
            count = item.get('quantity', 1)
            if type(count) is not int or count <= 0:
                raise StockError(pid, catalog[pid].get('variant_stock', []), key)
            warehouse_wanted[(pid, *key)] += count
        if pid not in stock and pid not in paused:
            continue
        if pid not in catalog:
            if pid in paused:
                continue
            raise StockError(pid, stock[pid])
        key = line_key(catalog[pid], item)
        count = item.get('quantity', 1)
        if type(count) is not int or count <= 0:
            raise StockError(pid, stock.get(pid, []), key)
        wanted[(pid, *key)] += count
    for (pid, color, size), units in warehouse_wanted.items():
        live_rows = catalog[pid].get('variant_stock') or []
        effective_size = resolve_age_stock_size(live_rows, size) if size else size
        matching = [
            row['quantity'] for row in live_rows
            if (not row['color'] or row['color'] == color) and (not row['size'] or row['size'] == effective_size)
        ]
        exact = [row['quantity'] for row in live_rows if (row['color'], row['size']) == (color, effective_size)]
        count = sum(exact) if exact else sum(matching)
        stopped = (catalog[pid].get('status', 'active') != 'active'
                   or STOPPED.search(str(catalog[pid].get('stock') or '')))
        if stopped or count < units:
            raise StockError(pid, [] if stopped else live_rows, (color, effective_size), units)
    # During general mode, existing detailed bookings still own the pieces
    # they took. Cancelled/changed lines release them; new sales take none.
    for key in list(wanted):
        if key[0] in paused:
            if key in old:
                wanted[key] = min(wanted[key], old[key])
            else:
                del wanted[key]
    changes = {key: wanted[key] - old.get(key, 0) for key in wanted.keys() | old.keys()}
    # Validate every line before changing any counts.
    for (pid, color, size), units in changes.items():
        if units <= 0:
            continue
        count = next((row['quantity'] for row in stock[pid] if (row['color'], row['size']) == (color, size)), 0)
        stopped = (catalog[pid].get('status', 'active') != 'active'
                   or STOPPED.search(str(catalog[pid].get('stock') or '')))
        if stopped or count < units:
            raise StockError(pid, [] if stopped else stock[pid], (color, size), wanted[pid, color, size])
    return wanted, changes


def allocate(db, order_id, store, items, products):
    """Apply the difference between desired and existing reservations once."""
    wanted, changes = reservation_changes(db, order_id, store, items, products)
    if not changes:
        return
    for (pid, color, size), units in changes.items():
        if units:
            db.execute("""UPDATE product_variant_stock SET quantity=quantity-?
                WHERE store_id=? AND product_id=? AND color=? AND size=?""", (units, store, pid, color, size))
    db.execute('DELETE FROM order_variant_stock WHERE order_id=? AND store_id=?', (order_id, store))
    db.executemany('INSERT INTO order_variant_stock VALUES(?,?,?,?,?,?)', [
        (order_id, store, *key, units) for key, units in wanted.items()])


def sales_view(product):
    rows = product.get('variant_stock')
    if not rows:
        return product
    available = [row for row in rows if row['quantity'] > 0]
    colors = dict.fromkeys(row['color'] for row in available if row['color'])
    sizes = dict.fromkeys(row['size'] for row in available if row['size'])
    result = dict(product, stock_quantity=sum(row['quantity'] for row in available))
    if colors or any(row['color'] for row in rows):
        result['colors'] = '، '.join(colors)
    if not result.get('stock') and available:
        result['stock'] = 'متوفر'
    if not available:
        result['stock'] = 'نفذ'
    if (sizes and WEIGHT_STOCK not in sizes
            and not (FREE_SIZE in sizes and variants.is_free_size_product(product))
            and product.get('size_system') != 'age'
            and not all(str(s).endswith(' شهر') for s in sizes)):
        result['sizes'] = '، '.join(sizes)
    return result
