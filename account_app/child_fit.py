"""Flexible children's sizing: recorded cut data only, never invented claims."""
import json
import re

TENDENCIES = ('small', 'true', 'large')
FIELDS = ('fit_tendency', 'size_flex_down_months', 'size_flex_up_months', 'fit_guidance')
NEAR_MARGIN_MONTHS = 12
BODY_QUESTION = 'حتى أتأكدلج من قياس هالموديل، طفلج ناعم لو مليان؟'
BODY_QUESTION_MALE = 'حتى أتأكدلك من قياس هالموديل، طفلك ناعم لو مليان؟'


def _months(value):
    try:
        return max(0, min(36, int(float(str(value or '0').strip()))))
    except (TypeError, ValueError):
        return 0


def normalize(product):
    tendency = str(product.get('fit_tendency') or '').strip().lower()
    product['fit_tendency'] = tendency if tendency in TENDENCIES else ''
    for field in ('size_flex_down_months', 'size_flex_up_months'):
        product[field] = _months(product.get(field)) or ''
    product['fit_guidance'] = str(product.get('fit_guidance') or '').strip()[:300]
    return product


def flex(product):
    product = product or {}
    return _months(product.get('size_flex_down_months')), _months(product.get('size_flex_up_months'))


def expand_years(product, years):
    """Widen only the outer ends of the recorded age ranges by the approved months."""
    down, up = flex(product)
    if not years or not (down or up):
        return list(years)
    low = min(lo for lo, _ in years)
    high = max(hi for _, hi in years)
    return [(lo - down / 12 if lo == low else lo, hi + up / 12 if hi == high else hi) for lo, hi in years]


def status(product, months, bounds):
    """'in' | 'flex' | 'near' | 'far' | 'unknown' for a child age against recorded (low, high) months."""
    if months is None or not bounds:
        return 'unknown'
    low, high = bounds
    if low <= months <= high:
        return 'in'
    down, up = flex(product)
    if low - down <= months <= high + up:
        return 'flex'
    margin = max(down, up) + NEAR_MARGIN_MONTHS
    return 'near' if low - margin <= months <= high + margin else 'far'


def has_cut_data(product):
    product = product or {}
    return bool(product.get('fit_tendency') or product.get('fit_guidance') or any(flex(product)))


def suggest_age_months(product, months, build='', bounds=None):
    """Which recorded age to sell, given the cut and the child's body."""
    tendency = (product or {}).get('fit_tendency')
    wanted = months
    if tendency == 'small' and build in {'large', 'tall'}:
        wanted = months + 12
    elif tendency == 'large' and build in {'slim', 'short'}:
        wanted = months - 12
    if bounds:
        wanted = max(bounds[0], min(bounds[1], wanted))
    return wanted


def age_label(months):
    if months is None:
        return ''
    if months < 12:
        return f'{int(months)} شهر'
    whole, rest = divmod(int(months), 12)
    if rest == 6:
        return 'سنة ونص' if whole == 1 else 'سنتين ونص' if whole == 2 else f'{whole} سنوات ونص'
    if rest:
        return f'{months / 12:.1f} سنة'
    return 'سنة' if whole == 1 else 'سنتين' if whole == 2 else f'{whole} سنوات'


def flex_note(product, months, bounds):
    """Honest one-line explanation for an approved off-range age."""
    if status(product, months, bounds) != 'flex':
        return ''
    low, high = bounds
    edge = f'قياساته تبدي من {age_label(low)}' if months < low else f'قياساته لحد {age_label(high)}'
    guidance = str(product.get('fit_guidance') or '').strip()
    if not guidance:
        tendency = product.get('fit_tendency')
        if months < low and tendency == 'large':
            guidance = 'قصّته واسعة شوية'
        elif months > high and tendency == 'large':
            guidance = 'قصّته واسعة'
        else:
            guidance = 'يتحمل هالفرق'
    return f'{edge}، بس {guidance}، فينلبس لعمر {age_label(months)}.'


def advice(product, months, build, bounds):
    if months is None or not build or not (product or {}).get('fit_tendency'):
        return ''
    wanted = suggest_age_months(product, months, build, bounds)
    if wanted == months:
        return ''
    if wanted > months:
        return f'قصّته تجي صغيرة، وبما أن الطفل مليان أو طويل ناخذ قياس {age_label(wanted)}.'
    return f'قصّته تجي واسعة، وبما أن الطفل ناعم ناخذ قياس {age_label(wanted)}.'


def with_store_default(db, store_id, products):
    """Apply the per-store default flex to products that have none of their own."""
    if db is None:
        return list(products)
    key = 'child_default_size_flex_months'
    scoped = key if store_id in (None, '', 'default') else f'store:{store_id}:{key}'
    try:
        row = db.execute('SELECT value FROM app_settings WHERE key=?', (scoped,)).fetchone()
    except Exception:
        return list(products)
    default = _months(row[0]) if row else 0
    if not default:
        return list(products)
    return [dict(p, size_flex_down_months=default, size_flex_up_months=default)
            if not any(flex(p)) else p for p in products]


_CUT_CLAIM_RE = re.compile(
    r'(?:و|بس\s+)?(?:ال)?(?:قص[ّ]?ت(?:ه|ها)|قص[هة]|قياس(?:ه|ها))\s+(?:ت?يجي\s+|ت?جي\s+)?'
    r'(?:واسع[هة]?|صغير[هة]?|كبير[هة]?|ضيق[هة]?|راهي[هة]?)(?:\s+شوي[هة]?)?[،,.]?\s*'
)


def strip_unrecorded_cut_claims(text, product):
    """Remove cut claims when the product records nothing about its cut."""
    product = product or {}
    if has_cut_data(product) or product.get('fit_notes') or product.get('cut'):
        return text
    cleaned = _CUT_CLAIM_RE.sub('', str(text or '')).strip(' ،,')
    return cleaned or text
