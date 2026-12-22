"""Suggest fit flexibility from staff orders. Read-only; writes a report for the owner to approve."""
import argparse
import datetime
import json
import os
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from account_app import child_size_index, product_variants  # noqa: E402

RETURNED = ('return', 'returned', 'راجع', 'مرتجع', 'رفض', 'rejected', 'cancelled')
MIN_OUTSIDE_SALES = 3


def load_orders(path, store=None, employee=None):
    """A JSON list, or a menger backup opened read-only. Only product, size and status are read."""
    if path.lower().endswith('.json'):
        with open(path, encoding='utf-8') as handle:
            return json.load(handle)
    db = sqlite3.connect('file:' + os.path.abspath(path).replace('\\', '/') + '?mode=ro', uri=True)
    sql = 'SELECT product_name, size, status, employee_name, store_id FROM orders'
    rows = db.execute(sql).fetchall()
    db.close()
    return [dict(product_name=r[0], size=r[1], status=r[2]) for r in rows
            if (not employee or employee in str(r[3] or '')) and (not store or str(r[4]) == store)]


def is_returned(status):
    return any(word in str(status or '').lower() for word in RETURNED)


def analyse(orders, products):
    by_name = {}
    for product in products:
        for key in (product.get('order_name'), product.get('product_name'), product.get('product_id')):
            if key:
                by_name.setdefault(str(key).strip(), product)
    stats = {}
    for order in orders:
        product = by_name.get(str(order.get('product_id') or '').strip()) or by_name.get(
            str(order.get('product_name') or '').strip())
        if not product:
            continue
        months = order.get('age_months')
        if months is None:
            age = product_variants.child_age(str(order.get('size') or ''))
            if age is None:
                age = product_variants.year_size(str(order.get('size') or ''))
            months = round(age * 12) if age is not None else None
        bounds = child_size_index.product_age_range(product)
        if months is None or not bounds:
            continue
        row = stats.setdefault(product['product_id'], dict(
            product_id=product['product_id'], product_name=product.get('product_name', ''),
            recorded_months=list(bounds), sold_months=[], outside=0, outside_returned=0,
            inside=0, inside_returned=0, below=[], above=[]))
        row['sold_months'].append(months)
        returned = is_returned(order.get('status'))
        if bounds[0] <= months <= bounds[1]:
            row['inside'] += 1
            row['inside_returned'] += returned
        else:
            row['outside'] += 1
            row['outside_returned'] += returned
            if not returned:
                (row['below'] if months < bounds[0] else row['above']).append(
                    bounds[0] - months if months < bounds[0] else months - bounds[1])
    for row in stats.values():
        inside_rate = row['inside_returned'] / row['inside'] if row['inside'] else 0
        outside_rate = row['outside_returned'] / row['outside'] if row['outside'] else 0
        row.update(size_flex_down_months=0, size_flex_up_months=0, fit_tendency='', reason='')
        if row['outside'] < MIN_OUTSIDE_SALES:
            row['reason'] = 'الطلبات خارج النطاق قليلة'
        elif outside_rate > inside_rate + 0.15:
            row['reason'] = f'المرتجع خارج النطاق أعلى بوضوح ({outside_rate:.0%} مقابل {inside_rate:.0%})'
        else:
            row['size_flex_down_months'] = min(24, max(row['below'])) if row['below'] else 0
            row['size_flex_up_months'] = min(24, max(row['above'])) if row['above'] else 0
            if len(row['below']) > 2 * len(row['above']):
                row['fit_tendency'] = 'large'
            elif len(row['above']) > 2 * len(row['below']):
                row['fit_tendency'] = 'small'
        del row['below'], row['above']
    return list(stats.values())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--orders', required=True)
    parser.add_argument('--products', required=True)
    parser.add_argument('--store-id', default=None, help='store_id inside the orders file')
    parser.add_argument('--employee', default=None)
    parser.add_argument('--out', default=os.path.join(ROOT, 'outputs'))
    args = parser.parse_args(argv)
    with open(args.products, encoding='utf-8') as handle:
        products = json.load(handle)
    products = products.get('products', products) if isinstance(products, dict) else products
    rows = analyse(load_orders(args.orders, args.store_id, args.employee), products)
    os.makedirs(args.out, exist_ok=True)
    stem = os.path.join(args.out, f'fit-suggestions-{datetime.date.today():%Y-%m-%d}')
    with open(stem + '.json', 'w', encoding='utf-8') as handle:
        json.dump(rows, handle, ensure_ascii=False, indent=2)
    with open(stem + '.md', 'w', encoding='utf-8') as handle:
        handle.write('# اقتراحات القصّة والمرونة (تحتاج اعتماد يدوي)\n\n')
        handle.write('| المنتج | النطاق بالأشهر | داخل | خارج | مرتجع خارج | مرونة تحت | مرونة فوق | القصّة | ملاحظة |\n|---|---|---|---|---|---|---|---|---|\n')
        for r in rows:
            handle.write(f"| {r['product_id']} {r['product_name']} | {r['recorded_months'][0]}–{r['recorded_months'][1]} | "
                         f"{r['inside']} | {r['outside']} | {r['outside_returned']} | {r['size_flex_down_months']} | "
                         f"{r['size_flex_up_months']} | {r['fit_tendency']} | {r['reason']} |\n")
    print(stem + '.md')
    return rows


if __name__ == '__main__':
    main()
