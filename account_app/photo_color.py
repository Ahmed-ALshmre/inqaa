"""Name the colour of a recognised garment, choosing from the colours the store sells it in.

Matching a photo to a model often leaves the colour empty: «كاروهات» in two colours, off-white with
a red trim, or our own unlabelled photo sent back. «اريد هذا» then means nothing to the bot.
"""
import json
import re

from . import customer_copy, product_variants, vision_payload

URL = 'https://openrouter.ai/api/v1/chat/completions'


def palette(product):
    """Every colour of the model, sold out or not: a sold-out colour must be named, never swapped."""
    names = product_variants.colors(customer_copy.fact(product.get('colors') or ''))
    for row in product.get('variant_stock') or []:
        color = product_variants.single_color(row.get('color'))
        if color and color not in names:
            names.append(color)
    return names


def read(image, product, *, api_key, model, post):
    """Return one of the model's own colours, or '' when the photo does not settle it."""
    names = palette(product)
    if len(names) < 2 or not api_key or not image:
        return ''
    prompt = (
        'بالصورة قطعة ملابس، وقد تكون لقطة شاشة لمنشور. شنو لون القطعة؟ اختر اسماً واحداً من هذه الأسماء فقط: '
        + '، '.join(names) + '.\n'
        'القطعة المنقوشة أو الكاروهات: اختر اللون الملوّن أو الغامق اللي يميّزها، ولا تختر الأبيض إلا إذا هو أغلب القطعة. '
        'القطعة الفاتحة بحافات أو كتابة ملونة لونها هو الفاتح. تجاهل الخلفية والبطانة والكتابة. '
        'إذا الصورة تعرض القطعة بأكثر من لون، أو لونها مو من هذه الأسماء، اكتب "".\n'
        'أجب JSON فقط: {"color":"..."}')
    body = dict(model=model, temperature=0, max_tokens=300, messages=[dict(role='user', content=[
        dict(type='image_url', image_url=dict(url=vision_payload.image_url(image), detail='high')),
        dict(type='text', text=prompt)])])
    if 'gemini' in str(model or '').lower():
        body['reasoning'] = dict(effort='minimal', exclude=True)
    try:
        response = post(URL, headers={'Authorization': f'Bearer {api_key}', 'Content-Type': 'application/json'},
                        json=body, timeout=20)
        if response.status_code != 200:
            return ''
        content = response.json()['choices'][0]['message'].get('content') or ''
        found = json.loads(re.search(r'\{.*\}', content, re.S)[0]).get('color')
    except Exception:
        return ''  # The colour is a help; without it the bot asks, as before.
    color = product_variants.single_color(found)
    return color if color in names else ''
