"""Read-time child age range parser, cm-to-age mapping, and in-stock alternative ranker."""
import json
import re
import sqlite3
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

try:
    from . import catalog_profile, checkout, child_fit, customer_copy, pricing, product_albums, product_links, product_variants, variant_inventory
    from .sales_runtime.settings import get_store_json
except ImportError:
    import catalog_profile, checkout, child_fit, customer_copy, pricing, product_albums, product_links, product_variants, variant_inventory
    from account_app.sales_runtime.settings import get_store_json

# Owner should review/override per-store via app_settings key `child_cm_age_map` (JSON).
DEFAULT_CHILD_CM_AGE_MAP = {
    '80': (9, 12),
    '90': (12, 24),
    '100': (24, 36),
    '110': (36, 48),
    '120': (60, 72),
    '130': (84, 96),
    '140': (108, 120),
    '150': (132, 144),
    '160': (156, 168),
}

_WORD_NUMBERS = {
    'شهر': 1, 'شهرين': 2, 'شهران': 2,
    'سنه': 12, 'سنة': 12, 'سنه واحده': 12, 'سنة واحدة': 12, 'عام': 12,
    'سنتين': 24, 'سنتان': 24, 'عامين': 24,
}


def load_cm_age_map(db=None, store_id: str = 'default') -> dict[str, tuple[int, int]]:
    """Load configurable cm -> (min_months, max_months) map from per-store settings."""
    result = dict(DEFAULT_CHILD_CM_AGE_MAP)
    override = get_store_json(db, store_id, 'child_cm_age_map', None) if db is not None else None
    if isinstance(override, dict):
        for k, v in override.items():
            key = str(k).strip().translate(checkout.DIGITS)
            if isinstance(v, (list, tuple)) and len(v) == 2:
                try:
                    lo, hi = int(v[0]), int(v[1])
                    if 0 <= lo <= hi <= 300:
                        result[key] = (lo, hi)
                except (TypeError, ValueError):
                    pass
            elif isinstance(v, dict) and 'min_months' in v and 'max_months' in v:
                try:
                    lo, hi = int(v['min_months']), int(v['max_months'])
                    if 0 <= lo <= hi <= 300:
                        result[key] = (lo, hi)
                except (TypeError, ValueError):
                    pass
    return result


def _parse_age_point_months(expr: str, default_unit: str = 'year') -> int | None:
    clean = checkout.normalized(expr).strip(' .،,:()')
    if not clean:
        return None
    # e.g. "سنة ونص" / "سنتين ونص" / "3 سنوات ونص" / "1.5 سنة"
    if re.fullmatch(r'(?:سنه|سنة|عام)\s*و\s*(?:نص|نصف)', clean):
        return 18
    if re.fullmatch(r'(?:سنتين|سنتان|عامين)\s*و\s*(?:نص|نصف)', clean):
        return 30
    m_half = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(?:سنه|سنة|سنوات|سنين|اعوام)?\s*و\s*(?:نص|نصف)(?:\s*(?:سنه|سنة|سنوات))?', clean)
    if m_half:
        return round((float(m_half[1]) + 0.5) * 12)
    m_yr_mo = re.fullmatch(r'(\d+)\s*(?:سنه|سنة|سنوات|سنين)\s*و\s*(\d+)\s*(?:شهر|اشهر|أشهر|شهور)', clean)
    if m_yr_mo:
        return int(m_yr_mo[1]) * 12 + int(m_yr_mo[2])
    if clean in _WORD_NUMBERS:
        return _WORD_NUMBERS[clean]
    m_mo = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(?:شهر|اشهر|أشهر|شهور|m|months?|mo)', clean)
    if m_mo:
        return round(float(m_mo[1]))
    m_yr = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(?:سنه|سنة|سنوات|سنين|عام|اعوام|y|yr|yrs|years?)', clean)
    if m_yr:
        return round(float(m_yr[1]) * 12)
    m_num = re.fullmatch(r'(\d+(?:\.\d+)?)', clean)
    if m_num:
        val = float(m_num[1])
        return round(val) if default_unit == 'month' else round(val * 12)
    return None


def parse_age_range(text: str, *, cm_map: dict | None = None) -> tuple[int, int] | None:
    """Parse Arabic/Iraqi/English age or kids-cm size text into (min_months, max_months)."""
    raw = str(text or '').strip()
    if not raw:
        return None
    clean = checkout.normalized(raw).replace('–', '-').replace('—', '-').replace('−', '-')
    clean = re.sub(r'\b(?:الى|إلى|لحد|لغاية|حتى|to)\b', ' - ', clean)
    # "وزن 90" / "وزني 80 الى 100": a body weight is never a child's height code.
    clean = re.sub(r'(?<!\w)(?:ال|ب|ل|و)?وزن(?:ي|ه|ها|ك|ج|كم)?\s+(?:تقريبا\s+|حوالي\s+|من\s+)?\d+(?:\.\d+)?(?:\s*-\s*\d+(?:\.\d+)?)?'
                   r'(?![\d.])(?!\s*(?:سن|شهر|اشهر|شهور|عام|اعوام|سم|cm))', ' ', clean)
    clean = re.sub(r'(?<!\w)(?:عمر|اعمار|أعمار|من|لعمر|يلبس|تلبس|مقاس|قياس|قياسات|مقاسات)\s+', ' ', clean)
    clean = re.sub(r'\s+', ' ', clean).strip()
    cmap = cm_map or DEFAULT_CHILD_CM_AGE_MAP

    # 1. Explicit range: "2 - 7 سنوات", "6 اشهر - سنتين", "13 - 17 سنة", "سنة - 4 سنوات"
    range_pat = re.compile(
        r'(?P<lo>(?:سنتين|سنتان|سنه|سنة|عامين|عام)(?:\s*و\s*(?:نص|نصف))?|\d+(?:\.\d+)?(?:\s*(?:سنه|سنة|سنوات|سنين|شهر|اشهر|أشهر|شهور|سم|cm))?(?:\s*و\s*(?:نص|نصف))?)'
        r'\s*[-/]\s*'
        r'(?P<hi>(?:سنتين|سنتان|سنه|سنة|عامين|عام)(?:\s*و\s*(?:نص|نصف))?|\d+(?:\.\d+)?(?:\s*(?:سنه|سنة|سنوات|سنين|شهر|اشهر|أشهر|شهور|سم|cm))?(?:\s*و\s*(?:نص|نصف))?)'
        r'(?:\s*(?P<tail>سنه|سنة|سنوات|سنين|شهر|اشهر|أشهر|شهور|سم|cm))?'
    )
    m_rng = range_pat.search(clean)
    if m_rng:
        lo_raw, hi_raw, tail = m_rng.group('lo').strip(), m_rng.group('hi').strip(), (m_rng.group('tail') or '').strip()
        # Check kids height cm codes (e.g., 80-120 or 80-110 سم)
        lo_digits = re.sub(r'\D', '', lo_raw)
        hi_digits = re.sub(r'\D', '', hi_raw)
        if (tail in {'سم', 'cm', ''} and lo_digits in cmap and hi_digits in cmap
                and not re.search(r'سنه|سنة|سنوات|شهر|اشهر|شهور', lo_raw + ' ' + hi_raw)):
            lo_m = min(cmap[lo_digits][0], cmap[hi_digits][0])
            hi_m = max(cmap[lo_digits][1], cmap[hi_digits][1])
            return (lo_m, hi_m)
        hi_has_mo = bool(re.search(r'شهر|اشهر|أشهر|شهور', hi_raw) or re.search(r'شهر|اشهر|أشهر|شهور', tail))
        hi_has_yr = bool(re.search(r'سنه|سنة|سنوات|سنين|سنتين|سنتان|عام', hi_raw) or re.search(r'سنه|سنة|سنوات|سنين', tail))
        lo_has_unit = bool(re.search(r'سنه|سنة|سنوات|سنين|سنتين|سنتان|شهر|اشهر|أشهر|شهور|عام', lo_raw))
        # Reject adult numeric clothing/weight ranges like "38-48" or "60-100 كيلو"
        if re.search(r'كيلو|كغم|kg', clean) and not hi_has_yr and not hi_has_mo:
            return None
        if not hi_has_yr and not hi_has_mo and not lo_has_unit:
            try:
                lo_v, hi_v = float(lo_raw), float(hi_raw)
                if lo_v > 20 or hi_v > 20:
                    return None
            except ValueError:
                return None
        hi_unit = 'month' if (hi_has_mo and not hi_has_yr) else 'year'
        lo_unit = 'month' if (re.search(r'شهر|اشهر|أشهر|شهور', lo_raw) or (hi_unit == 'month' and not lo_has_unit)) else 'year'
        lo_m = _parse_age_point_months(lo_raw, default_unit=lo_unit)
        hi_m = _parse_age_point_months(hi_raw, default_unit=hi_unit)
        if lo_m is not None and hi_m is not None and 0 <= lo_m <= hi_m <= 240:
            return (lo_m, hi_m)

    # 2. Single explicit age expression ("سنة ونص", "18 شهر", "5 سنوات", "سنتين", "عمر 6")
    single_pat = re.compile(
        r'(?:(?:سنتين|سنتان|سنه|سنة|عامين|عام)\s*و\s*(?:نص|نصف)|'
        r'\d+(?:\.\d+)?\s*(?:سنه|سنة|سنوات|سنين)\s*و\s*(?:نص|نصف)|'
        r'\d+\s*(?:سنه|سنة|سنوات|سنين)\s*و\s*\d+\s*(?:شهر|اشهر|أشهر|شهور)|'
        r'\d+(?:\.\d+)?\s*(?:شهر|اشهر|أشهر|شهور)|'
        r'\d+(?:\.\d+)?\s*(?:سنه|سنة|سنوات|سنين|عام|اعوام)|'
        r'(?<!\w)(?:سنتين|سنتان|سنه\s+واحده|سنة\s+واحدة|سنه|سنة)(?!\w))'
    )
    hits = [h.group(0) for h in single_pat.finditer(clean)]
    if hits:
        pts = [_parse_age_point_months(h) for h in hits]
        pts = [p for p in pts if p is not None and 0 <= p <= 240]
        if pts:
            return (min(pts), max(pts))

    # 3. Kids height cm codes list (e.g., "80, 90, 100, 110" or "قياس 120")
    cm_hits = [m.group(1) for m in re.finditer(r'(?<!\d)(80|90|100|110|120|130|140|150|160)(?!\d)', clean) if m.group(1) in cmap]
    if cm_hits and not re.search(r'كيلو|كغم|دينار|الف|ألف|طول\s+التنور', clean):
        lo_m = min(cmap[c][0] for c in cm_hits)
        hi_m = max(cmap[c][1] for c in cm_hits)
        return (lo_m, hi_m)

    return None


def product_age_range(product: dict, *, cm_map: dict | None = None) -> tuple[int, int] | None:
    """Extract (min_months, max_months) at read time without modifying product files."""
    if not isinstance(product, dict):
        return None
    sizes_text = customer_copy.fact(product.get('sizes'), 'sizes') or str(product.get('sizes') or '')
    parsed = parse_age_range(sizes_text, cm_map=cm_map)
    if parsed:
        return parsed
    lo, hi = product.get('age_min_months'), product.get('age_max_months')
    if lo is not None and hi is not None:
        try:
            lo_i, hi_i = int(lo), int(hi)
            if 0 <= lo_i <= hi_i <= 240:
                return (lo_i, hi_i)
        except (TypeError, ValueError):
            pass
    # Fallback: derive from warehouse/variant_stock labels if any.
    variants = product.get('variant_stock') or []
    ranges = []
    for row in variants:
        if isinstance(row, dict) and row.get('size'):
            r = parse_age_range(str(row['size']), cm_map=cm_map)
            if r:
                ranges.append(r)
    if ranges:
        return (min(r[0] for r in ranges), max(r[1] for r in ranges))
    return None


def _variant_covers_age(size_label: str, age_months: int, cmap: dict) -> bool:
    clean = checkout.normalized(size_label).strip()
    if not clean:
        return False
    # Direct cm code lookup
    m_cm = re.fullmatch(r'(?:قياس\s*)?(\d{2,3})(?:\s*(?:سم|cm))?', clean)
    if m_cm and m_cm[1] in cmap:
        lo, hi = cmap[m_cm[1]]
        return (lo - 3) <= age_months <= (hi + 4)
    rng = parse_age_range(clean, cm_map=cmap)
    if rng:
        lo, hi = rng
        tol_lo = 3 if lo <= 36 else 0
        tol_hi = 4 if hi <= 36 else 0
        return (lo - tol_lo) <= age_months <= (hi + tol_hi)
    # Bare single year number (e.g., "5" or "6")
    m_num = re.fullmatch(r'(\d{1,2})', clean)
    if m_num:
        yr_m = int(m_num[1]) * 12
        return abs(yr_m - age_months) <= 6
    return False


def available_for_age(product: dict, age_months: int, warehouse_variants: list | None = None, *,
                      cm_map: dict | None = None) -> list[dict]:
    """Return available variants covering `age_months` from product + warehouse stock (never qty=0)."""
    if not isinstance(product, dict) or age_months is None or age_months < 0:
        return []
    if product.get('status', 'active') != 'active':
        return []
    cmap = cm_map or DEFAULT_CHILD_CM_AGE_MAP
    rows = warehouse_variants if warehouse_variants is not None else product.get('variant_stock')
    if rows:
        if product_albums.stock_state(product) == 'out':
            return []
        matched = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            try:
                qty = int(row.get('quantity') or 0)
            except (TypeError, ValueError):
                qty = 0
            if qty <= 0:
                continue
            sz = str(row.get('size') or '').strip()
            if _variant_covers_age(sz, int(age_months), cmap):
                matched.append(dict(row))
        if not matched:
            bounds = product_age_range(product, cm_map=cmap)
            if child_fit.status(product, int(age_months), bounds) == 'flex':
                edge = bounds[0] if age_months < bounds[0] else bounds[1]
                matched = [dict(row) for row in rows if isinstance(row, dict) and int(row.get('quantity') or 0) > 0
                           and _variant_covers_age(str(row.get('size') or '').strip(), edge, cmap)]
        return matched

    # General stock product (no detailed warehouse variants)
    if product_albums.stock_state(product) != 'available':
        return []
    rng = product_age_range(product, cm_map=cmap)
    if not rng:
        return []
    if child_fit.status(product, int(age_months), rng) not in {'in', 'flex'}:
        return []
    colors = product_variants.colors(product.get('colors') or '')
    size_desc = str(product.get('sizes') or f'{round(age_months / 12)} سنوات')
    if colors:
        return [dict(color=c, size=size_desc, quantity=None) for c in colors]
    return [dict(color='', size=size_desc, quantity=None)]


def _product_has_live_stock(product: dict) -> bool:
    if not isinstance(product, dict) or product.get('status', 'active') != 'active':
        return False
    if product_albums.stock_state(product) != 'available':
        return False
    rows = product.get('variant_stock')
    if rows:
        return any(int(r.get('quantity') or 0) > 0 for r in rows if isinstance(r, dict))
    return True


def _recent_sales_counts(db, store_id: str, days: int = 14) -> dict[str, int]:
    """Count recent local orders per product_id in the last `days` days."""
    counts: dict[str, int] = {}
    if db is None:
        return counts
    cutoff = (datetime.now(ZoneInfo('Asia/Baghdad')) - timedelta(days=days)).isoformat()
    try:
        rows = db.execute(
            """SELECT product_id, order_items FROM orders
               WHERE COALESCE(store_id,'default')=? AND created_at>=?
                 AND LOWER(COALESCE(status,'new')) NOT IN ('cancelled','canceled','ملغي')""",
            (store_id or 'default', cutoff),
        ).fetchall()
    except sqlite3.Error:
        return counts
    for row in rows:
        items_raw = row[1] if len(row) > 1 else None
        counted = False
        if items_raw:
            try:
                items = json.loads(items_raw)
                if isinstance(items, list):
                    for it in items:
                        if isinstance(it, dict) and it.get('product_id'):
                            pid = str(it['product_id'])
                            counts[pid] = counts.get(pid, 0) + int(it.get('quantity') or 1)
                            counted = True
            except (TypeError, ValueError):
                pass
        if not counted and row[0]:
            pid = str(row[0])
            counts[pid] = counts.get(pid, 0) + 1
    return counts


def _product_unit_price(product: dict) -> int:
    try:
        _, amount, _ = pricing.terms(product)
        return int(amount)
    except Exception:
        digits = re.sub(r'\D', '', str(product.get('price') or ''))
        return int(digits) if digits else 0


def _effective_audience(product: dict | None) -> str:
    if not isinstance(product, dict):
        return ''
    explicit = str(product.get('audience') or '').strip().lower()
    is_kids_age = bool(
        product.get('selection_mode') == 'age'
        or product.get('size_system') == 'age'
        or product_age_range(product)
    )
    if explicit in {'girls', 'boys', 'children'}:
        return explicit
    if is_kids_age:
        inferred = product_links._audience(product)
        if inferred in {'girls', 'boys', 'children'}:
            return inferred
        # A child's dress filed under women is still a girl's piece.
        return {'women': 'girls', 'men': 'boys'}.get(explicit, 'children')
    if explicit in {'women', 'men'}:
        return explicit
    return product_links._audience(product)


def rank_alternatives(db, store_id: str, catalog_products, *, source_product: dict | None = None,
                      age_months: int | None = None, audience: str = '', requested_color: str = '',
                      requested_category: str = '', excluded_categories=(), limit: int = 3,
                      cm_map: dict | None = None, strict_category: bool = False,
                      known_facts: dict | None = None) -> list[dict]:
    """Return 2-3 genuinely in-stock alternative products ordered by tier, 14d sales, then closest price."""
    cmap = cm_map or load_cm_age_map(db, store_id)
    sales = _recent_sales_counts(db, store_id, days=14)
    src_id = (source_product or {}).get('product_id')
    src_cat = requested_category or (catalog_profile.effective_family(source_product) if source_product else '')
    # What the customer said about the child outranks the advertised product.
    src_aud = child_audience(known_facts) or audience or _effective_audience(source_product)
    src_price = _product_unit_price(source_product) if source_product else 0
    related_ids = set(product_links.normalize_related_ids((source_product or {}).get('related_product_ids')))
    src_groups = set((source_product or {}).get('recommendation_groups') or [])
    excluded = set(excluded_categories or ())

    products = list(catalog_products.values()) if isinstance(catalog_products, dict) else list(catalog_products or [])
    scored = []
    for prod in products:
        pid = prod.get('product_id')
        if not pid or pid == src_id:
            continue
        if not _product_has_live_stock(prod) or not allowed_for_customer(prod, known_facts):
            continue
        pf = catalog_profile.effective_family(prod)
        if excluded and pf in excluded:
            continue
        if strict_category and src_cat and pf != src_cat:
            continue
        cand_aud = _effective_audience(prod)
        if src_aud and src_aud != 'children' and not catalog_profile.compatible_audience(cand_aud, src_aud):
            continue
        if src_aud == 'children' and cand_aud in {'women', 'men'}:
            continue
        # Check age compatibility if age_months specified
        if age_months is not None:
            avail = available_for_age(prod, age_months, cm_map=cmap)
            if not avail:
                continue
        # Check color preference bonus (do not exclude other colors if exact color not found)
        color_bonus = 0
        if requested_color:
            if prod.get('variant_stock'):
                avail_colors = {variant_inventory.color_key(r.get('color') or '') for r in prod['variant_stock']
                                if isinstance(r, dict) and int(r.get('quantity') or 0) > 0}
            else:
                avail_colors = {variant_inventory.color_key(c) for c in product_variants.colors(prod.get('colors') or '')}
            if variant_inventory.color_key(requested_color) in avail_colors:
                color_bonus = -1

        same_cat = bool(src_cat and pf == src_cat)
        is_related = bool(pid in related_ids or (src_groups and src_groups & set(prod.get('recommendation_groups') or [])))
        if same_cat:
            tier = 0
        elif is_related:
            tier = 1
        else:
            tier = 2

        price_diff = abs(_product_unit_price(prod) - src_price) if src_price else 0
        scored.append(((tier, color_bonus, -sales.get(pid, 0), price_diff, pid), prod))

    scored.sort(key=lambda item: item[0])
    return [prod for _, prod in scored[:limit]]


def closest_available_age_hint(catalog_products, age_months: int, *, audience: str = '', cm_map: dict | None = None) -> str:
    """When zero products cover `age_months`, find the closest available age in the catalog."""
    if age_months is None:
        return ''
    products = list(catalog_products.values()) if isinstance(catalog_products, dict) else list(catalog_products or [])
    best_dist = None
    best_age_m = None
    for prod in products:
        if not _product_has_live_stock(prod):
            continue
        if audience and not catalog_profile.compatible_audience(product_links._audience(prod), audience):
            continue
        rng = product_age_range(prod, cm_map=cm_map)
        if not rng:
            continue
        lo, hi = rng
        # Only ages really on the shelf; the asked age itself is what we just said we lack.
        stocked = {age for row in prod.get('variant_stock') or [] if isinstance(row, dict)
                   for age in (parse_age_range(str(row.get('size') or ''), cm_map=cm_map) or ())}
        for nearest in stocked | {lo, hi}:
            dist = abs(nearest - age_months)
            if dist and (best_dist is None or dist < best_dist) and available_for_age(prod, nearest, cm_map=cm_map):
                best_dist = dist
                best_age_m = nearest
    if best_age_m is None:
        return ''
    return product_variants.age_text(best_age_m / 12)


def child_audience(known_facts, child_index: int = -1) -> str:
    children = (known_facts or {}).get('children') or []
    try:
        gender = children[child_index].get('gender')
    except (IndexError, AttributeError):
        return ''
    return {'girl': 'girls', 'boy': 'boys'}.get(gender, '')


def _product_colors(product) -> set:
    rows = product.get('variant_stock')
    if rows:
        return {variant_inventory.color_key(r.get('color') or '') for r in rows
                if isinstance(r, dict) and int(r.get('quantity') or 0) > 0} - {''}
    return {variant_inventory.color_key(c) for c in product_variants.colors(product.get('colors') or '')} - {''}


def allowed_for_customer(product, known_facts) -> bool:
    """Never re-offer a rejected model or a model that only comes in rejected colors."""
    facts = known_facts or {}
    if product.get('product_id') in set(facts.get('rejected_product_ids') or []):
        return False
    refused = {variant_inventory.color_key(c) for c in facts.get('colors_rejected') or []}
    colors = _product_colors(product)
    return not (refused and colors and colors <= refused)


def rank_for_customer(products, known_facts, inventory=None, sales_stats=None, *, child_index: int = -1,
                      limit: int = 4, cm_map: dict | None = None) -> list[dict]:
    """Suggest like a sales person: gender, age (with approved flex), category, stock, then sales."""
    facts = known_facts or {}
    cmap = cm_map or DEFAULT_CHILD_CM_AGE_MAP
    children = facts.get('children') or []
    child = children[child_index] if children and -len(children) <= child_index < len(children) else {}
    age_months = child.get('age_months')
    gender = child_audience(facts, child_index)
    wanted = list(facts.get('category_interest') or [])
    if 'sets' in wanted or 'tracksuits' in wanted:
        wanted += ['sets', 'tracksuits']
    budget = facts.get('budget_hint') or 0
    sales = sales_stats or {}
    values = products.values() if isinstance(products, dict) else products
    scored = []
    for product in values:
        if inventory and product.get('product_id') in inventory:
            product = dict(product, variant_stock=inventory[product['product_id']])
        if not _product_has_live_stock(product) or not allowed_for_customer(product, facts):
            continue
        audience = _effective_audience(product)
        if gender and audience not in {gender, 'children', ''}:
            continue
        if age_months is not None and not available_for_age(product, age_months, cm_map=cmap):
            continue
        family = catalog_profile.effective_family(product)
        price = _product_unit_price(product)
        scored.append(((0 if not wanted or family in wanted else 1,
                        -sales.get(product.get('product_id'), 0),
                        abs(price - budget) if budget else 0, str(product.get('product_id'))), product))
    scored.sort(key=lambda item: item[0])
    return [product for _, product in scored[:limit]]


def top_seller_ids(db, store_id: str, days: int = 7, limit: int = 3) -> set:
    counts = _recent_sales_counts(db, store_id, days=days)
    return set(sorted(counts, key=lambda pid: -counts[pid])[:limit])


def denied_but_sold(reply, products):
    """Return (product, age_months) when a reply denies an age which the named model's card sells."""
    def words(value):
        return {re.sub(r'^(?:وال|ال)', '', w) for w in re.findall(r'\w+', checkout.normalized(value or ''))}

    names = [(p, words(p.get('product_name'))) for p in products or []]
    for clause in re.split(r'[.!؟?\n،]+', str(reply or '')):
        text = checkout.normalized(clause)
        if not re.search(r'(?<!\w)(?:ما|مو|غير)\s*(?:متوفر|موجود)|(?<!\w)(?:نفذ|خلص)', text):
            continue
        ages, said = product_variants.child_ages(clause), words(clause)
        if len(ages) != 1:
            continue
        # Only a word which belongs to one model's name identifies it («كاروهات»), never «قمصلة».
        named = [p for p, own in names if any(
            len(w) > 3 and w in said and sum(w in other for _, other in names) == 1 for w in own)]
        months = round(float(ages[0]) * 12)
        asked = {variant_inventory.color_key(c) for c in product_variants.requested(clause)['colors']}
        if (len(named) == 1 and product_albums.stock_state(named[0]) == 'available'
                and asked <= {variant_inventory.color_key(c) for c in product_variants.colors(named[0].get('colors'))}
                and available_for_age(named[0], months)):
            return named[0], months
    return None
