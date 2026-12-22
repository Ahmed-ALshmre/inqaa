"""Measure the bot's ranking and size rules against what the staff actually sold. Sends nothing.

Input: JSON list of cases {"messages": [customer texts before the order],
"order": {"product_id", "age_months", "color"}}.  By default no model or network is used.
"""
import argparse
import datetime
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from account_app import child_fit, child_size_index  # noqa: E402
from account_app.sales_runtime.known_facts import update_known_facts  # noqa: E402


def redact(text):
    text = re.sub(r'[+]?[\d٠-٩][\d٠-٩ \-]{8,}[\d٠-٩]', '<phone>', str(text or ''))
    return re.sub(r'(?:قرب|مقابل|خلف|حي|شارع|منطقة|محلة|زقاق)\s+[^\n،,]+', '<address>', text)


def profile_of(messages):
    state = {}
    for text in messages:
        update_known_facts(state, text)
    return state.get('known_facts') or {}


def model_top3(messages, products):
    """Optional paid path; needs the owner's explicit EVAL_ALLOW_MODEL=1."""
    from account_app import ai_transport
    catalog = [dict(id=p['product_id'], name=p.get('product_name'), sizes=p.get('sizes')) for p in products]
    body = dict(model=os.environ.get('EVAL_MODEL', 'google/gemini-3.5-flash-lite'), messages=[dict(
        role='user', content='Return JSON array of up to 3 product ids for this customer.\n'
        + json.dumps(dict(messages=[redact(m) for m in messages], catalog=catalog), ensure_ascii=False))])
    response = ai_transport.post('https://openrouter.ai/api/v1/chat/completions', json=body, timeout=60,
                                 headers={'Authorization': 'Bearer ' + os.environ['OPENROUTER_API_KEY']})
    found = re.search(r'\[.*?\]', response.json()['choices'][0]['message']['content'], re.S)
    return json.loads(found[0])[:3] if found else []


def evaluate(cases, products, *, with_model=False):
    by_id = {p['product_id']: p for p in products}
    totals = dict(cases=0, top3=0, size=0, refusal=0, would_book=0)
    worst = []
    for case in cases:
        order = case.get('order') or {}
        product = by_id.get(order.get('product_id'))
        if not product:
            continue
        messages = case.get('messages') or []
        facts = profile_of(messages)
        ranked = (model_top3(messages, products) if with_model else
                  [p['product_id'] for p in child_size_index.rank_for_customer(products, facts, limit=3)])
        sold = order.get('age_months')
        bounds = child_size_index.product_age_range(product)
        refused = sold is not None and child_fit.status(product, sold, bounds) in {'near', 'far'}
        asked = [c.get('age_months') for c in facts.get('children') or [] if c.get('age_months')]
        size_ok = sold is not None and not refused and (not asked or any(abs(a - sold) <= 12 for a in asked))
        hit = product['product_id'] in ranked
        joined = '\n'.join(messages)
        complete = bool(facts.get('phone_present') or re.search(r'07[\d٠-٩]{9}', joined))
        totals['cases'] += 1
        totals['top3'] += hit
        totals['size'] += size_ok
        totals['refusal'] += refused
        totals['would_book'] += complete and not refused
        if not hit or refused:
            worst.append(dict(product_id=product['product_id'], sold_age_months=sold, suggested=ranked,
                              refused=refused, messages=[redact(m) for m in messages[-4:]]))
    count = totals['cases'] or 1
    worst.sort(key=lambda item: not item['refused'])
    return dict(cases=totals['cases'], top3_product_match=totals['top3'] / count,
                size_match=totals['size'] / count, refusal_rate=totals['refusal'] / count,
                would_book=totals['would_book'] / count, worst=worst[:20])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cases', required=True)
    parser.add_argument('--products', required=True)
    parser.add_argument('--out', default=os.path.join(ROOT, 'outputs'))
    parser.add_argument('--with-model', action='store_true')
    args = parser.parse_args(argv)
    if args.with_model and os.environ.get('EVAL_ALLOW_MODEL') != '1':
        parser.error('--with-model يحتاج EVAL_ALLOW_MODEL=1 (موافقة المالك الصريحة)')
    with open(args.cases, encoding='utf-8') as handle:
        cases = json.load(handle)
    with open(args.products, encoding='utf-8') as handle:
        products = json.load(handle)
    products = products.get('products', products) if isinstance(products, dict) else products
    result = evaluate(cases, products, with_model=args.with_model)
    os.makedirs(args.out, exist_ok=True)
    path = os.path.join(args.out, f'eval-staff-{datetime.date.today():%Y-%m-%d}.md')
    with open(path, 'w', encoding='utf-8') as handle:
        handle.write('# البوت مقابل قرارات الموظفة\n\n')
        for key in ('cases', 'top3_product_match', 'size_match', 'refusal_rate', 'would_book'):
            value = result[key]
            handle.write(f'- {key}: {value if key == "cases" else format(value, ".1%")}\n')
        handle.write('\n## أسوأ الحالات\n\n```json\n' + json.dumps(result['worst'], ensure_ascii=False, indent=1) + '\n```\n')
    print(path)
    return result


if __name__ == '__main__':
    main()
