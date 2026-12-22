"""Read-only catalog data gap report for store owners.

Inspects a local products JSON file or reads via `tools/live_system.py products`
(strictly read-only; never modifies products.json or live settings) and writes
a gap summary into ignored `outputs/`.

Usage:
    python -X utf8 tools/catalog_gaps_report.py --store-id baraah-kids
    python -X utf8 tools/catalog_gaps_report.py --store-id baraah-kids --file path/to/products.json
"""
import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from account_app import child_size_index, checkout, product_links

SCARCITY_OFFER_RE = re.compile(
    r'الكمي[هة]\s*محدود[هة]|قبل\s*(?:ال)?نفاذ|اخر\s*قطع|آخر\s*قطع|العرض\s*ينتهي|كمي[هة]\s*قليل[هة]'
)


def analyze_products(products: list[dict], *, cm_map: dict | None = None) -> list[dict]:
    report = []
    for prod in products:
        if not isinstance(prod, dict):
            continue
        pid = str(prod.get('product_id') or '').strip()
        name = str(prod.get('product_name') or '').strip()
        age_rng = child_size_index.product_age_range(prod, cm_map=cm_map)
        rel_ids = product_links.normalize_related_ids(prod.get('related_product_ids'))
        groups = [g for g in (prod.get('recommendation_groups') or []) if str(g or '').strip()]
        has_warehouse = bool(
            prod.get('variant_stock')
            or prod.get('warehouse_product_id')
            or prod.get('warehouse_sku')
            or prod.get('tracks_variants')
        )
        offer_text = checkout.normalized(f"{prod.get('offer') or ''} {prod.get('notes') or ''}")
        has_scarcity = bool(SCARCITY_OFFER_RE.search(offer_text))
        report.append({
            'product_id': pid,
            'product_name': name,
            'status': prod.get('status', 'active'),
            'sizes_raw': str(prod.get('sizes') or ''),
            'age_range_parseable': age_rng is not None,
            'age_range_months': list(age_rng) if age_rng else None,
            'has_related_alternatives': bool(rel_ids or groups),
            'related_count': len(rel_ids),
            'has_warehouse_link': has_warehouse,
            'offer_has_scarcity': has_scarcity,
            'offer_raw': str(prod.get('offer') or ''),
        })
    return report


def load_products_readonly(store_id: str, file_path: str = '') -> list[dict]:
    if file_path:
        data = json.loads(Path(file_path).read_text(encoding='utf-8'))
        items = data.get('products', data) if isinstance(data, dict) else data
        return [p for p in items if isinstance(p, dict) and (not store_id or p.get('store_id', store_id) == store_id)]
    # Fallback to local products file if present, otherwise read-only live_system.py
    local_candidates = [
        ROOT / 'data' / f'products_{store_id}.json',
        ROOT / 'data' / 'products.json',
    ]
    for cand in local_candidates:
        if cand.is_file():
            data = json.loads(cand.read_text(encoding='utf-8'))
            items = data.get('products', data) if isinstance(data, dict) else data
            filtered = [p for p in items if isinstance(p, dict) and p.get('store_id', 'default') == store_id]
            if filtered:
                return filtered
    cmd = [sys.executable, '-X', 'utf8', str(ROOT / 'tools' / 'live_system.py'), 'products', '--store-id', store_id]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0 or not proc.stdout.strip():
        raise RuntimeError(f'Could not load products for {store_id}: {proc.stderr.strip()}')
    data = json.loads(proc.stdout)
    return data.get('products', data) if isinstance(data, dict) else data


def write_report(store_id: str, rows: list[dict], out_dir: Path | None = None) -> tuple[Path, Path]:
    target_dir = out_dir or (ROOT / 'outputs')
    target_dir.mkdir(parents=True, exist_ok=True)
    json_path = target_dir / f'catalog_gaps_{store_id}.json'
    md_path = target_dir / f'catalog_gaps_{store_id}.md'
    json_path.write_text(json.dumps({'store_id': store_id, 'count': len(rows), 'products': rows},
                                    ensure_ascii=False, indent=2), encoding='utf-8')
    lines = [
        f'# تقرير نواقص الكتالوج — {store_id}',
        '',
        f'- إجمالي المنتجات المفحوصة: **{len(rows)}**',
        f'- منتجات بنطاق عمر مفهوم: **{sum(1 for r in rows if r["age_range_parseable"])}**',
        f'- منتجات ببدائل مربوطة: **{sum(1 for r in rows if r["has_related_alternatives"])}**',
        f'- منتجات مربوطة بالمخزن: **{sum(1 for r in rows if r["has_warehouse_link"])}**',
        f'- منتجات فيها عبارة ندرة في العرض: **{sum(1 for r in rows if r["offer_has_scarcity"])}**',
        '',
        '| الكود | الاسم | نطاق عمر؟ | بدائل مربوطة؟ | ربط مخزن؟ | ندرة بالعرض؟ |',
        '|---|---|---|---|---|---|',
    ]
    for r in rows:
        lines.append(
            f"| {r['product_id']} | {r['product_name']} | "
            f"{'نعم' if r['age_range_parseable'] else 'لا'} | "
            f"{'نعم' if r['has_related_alternatives'] else 'لا'} | "
            f"{'نعم' if r['has_warehouse_link'] else 'لا'} | "
            f"{'نعم' if r['offer_has_scarcity'] else 'لا'} |"
        )
    md_path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return json_path, md_path


def main():
    parser = argparse.ArgumentParser(description='Read-only catalog gap report for store owners.')
    parser.add_argument('--store-id', default='baraah-kids')
    parser.add_argument('--file', default='')
    args = parser.parse_args()
    products = load_products_readonly(args.store_id, args.file)
    rows = analyze_products(products)
    json_path, md_path = write_report(args.store_id, rows)
    print(f'Wrote {len(rows)} products to {json_path} and {md_path}')


if __name__ == '__main__':
    main()
