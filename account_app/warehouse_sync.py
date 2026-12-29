"""Read-only Menger Warehouse API client and per-product live stock overlay."""
from collections import defaultdict
from datetime import datetime, timezone
import json
import os
import re
import threading
import time
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import requests

try:
    from . import menger, variant_inventory
except ImportError:
    import menger, variant_inventory


DEFAULT_BASE_URL = 'https://web-production-b168b0.up.railway.app'
WAREHOUSE_PATH = '/api/v1/warehouse'
MIN_KEY_LENGTH = 32
DEFAULT_LIMIT = 100
MAX_LIMIT = 200
MAX_QUERY_LENGTH = 160
MAX_PAGES = 50
DEFAULT_TTL_SECONDS = 60
ERROR_COOLDOWN_SECONDS = 20
BAGHDAD_TZ = ZoneInfo('Asia/Baghdad')

_CACHE_LOCK = threading.Lock()
_CACHE = {}  # (base_url, scope_key) -> {'items': list, 'by_id': dict, 'fetched_at': float, 'error': str, 'failed_at': float}


class WarehouseSyncError(ValueError):
    def __init__(self, message, *, code='', status_code=None):
        super().__init__(message)
        self.code = code
        self.status_code = status_code


def init_db(db):
    db.execute("""CREATE TABLE IF NOT EXISTS warehouse_product_links (
        store_id TEXT NOT NULL,
        product_id TEXT NOT NULL,
        enabled INTEGER NOT NULL DEFAULT 0,
        warehouse_item_id TEXT NOT NULL DEFAULT '',
        warehouse_item_name TEXT NOT NULL DEFAULT '',
        warehouse_sku TEXT NOT NULL DEFAULT '',
        remote_product_id TEXT NOT NULL DEFAULT '',
        last_quantity INTEGER,
        last_variants_json TEXT NOT NULL DEFAULT '[]',
        last_is_low INTEGER NOT NULL DEFAULT 0,
        last_minimum_quantity INTEGER,
        last_unit TEXT NOT NULL DEFAULT '',
        last_location TEXT NOT NULL DEFAULT '',
        last_unallocated_quantity INTEGER,
        last_updated_at TEXT NOT NULL DEFAULT '',
        last_synced_at TEXT NOT NULL DEFAULT '',
        last_error TEXT NOT NULL DEFAULT '',
        color_map_json TEXT NOT NULL DEFAULT '{}',
        PRIMARY KEY(store_id, product_id)
    )""")
    cols = {row[1] for row in db.execute('PRAGMA table_info(warehouse_product_links)')}
    if 'color_map_json' not in cols:
        db.execute("ALTER TABLE warehouse_product_links ADD COLUMN color_map_json TEXT NOT NULL DEFAULT '{}'")


def clear_cache():
    with _CACHE_LOCK:
        _CACHE.clear()


def _ttl_seconds():
    raw = os.environ.get('WAREHOUSE_SYNC_TTL_SECONDS', '').strip()
    if raw.isdigit():
        return max(5, min(int(raw), 3600))
    return DEFAULT_TTL_SECONDS


def normalize_base_url(value):
    text = str(value or '').strip()
    if not text:
        return ''
    parsed = urlparse(text)
    if (parsed.scheme != 'https' or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        raise WarehouseSyncError('أدخل رابط مخزن Menger صحيحاً يبدأ بـ https:// بدون استعلامات.')
    path = parsed.path.rstrip('/')
    if path and path not in ('', WAREHOUSE_PATH):
        raise WarehouseSyncError('رابط المخزن يجب أن يكون النطاق الأساسي فقط أو ينتهي بـ /api/v1/warehouse.')
    return f'{parsed.scheme}://{parsed.netloc}'


def _origin_from_orders_url(url):
    text = str(url or '').strip()
    if not text:
        return ''
    parsed = urlparse(text)
    if (parsed.scheme != 'https' or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        return ''
    return f'{parsed.scheme}://{parsed.netloc}'


def config(db, public=False):
    conn = menger.connection(db) if db is not None else {}
    raw_base = (conn.get('warehouse_base_url') or '').strip()
    if not raw_base:
        raw_base = os.environ.get('MENGER_BASE_URL', '').strip()
    if not raw_base:
        raw_base = _origin_from_orders_url(conn.get('api_url'))
    if not raw_base:
        raw_base = DEFAULT_BASE_URL
    try:
        base_url = normalize_base_url(raw_base)
    except WarehouseSyncError:
        base_url = DEFAULT_BASE_URL

    db_key = (conn.get('warehouse_api_key') or '').strip()
    env_key = os.environ.get('MENGER_WAREHOUSE_READ_API_KEY', '').strip()
    api_key = db_key or env_key
    key_source = 'database' if db_key else ('env' if env_key else 'none')
    configured = bool(api_key and len(api_key) >= MIN_KEY_LENGTH)
    data = {
        'base_url': base_url,
        'endpoint': base_url.rstrip('/') + WAREHOUSE_PATH,
        'configured': configured,
        'key_configured': bool(api_key),
        'key_source': key_source,
    }
    if not public:
        data['api_key'] = api_key
    return data


def _clamp_int(value):
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def _optional_int(value):
    if value is None or value == '':
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _format_baghdad(iso_text):
    text = str(iso_text or '').strip()
    if not text:
        return ''
    try:
        dt = datetime.fromisoformat(text.replace('Z', '+00:00'))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(BAGHDAD_TZ).strftime('%Y-%m-%d %H:%M')
    except ValueError:
        return text


def _normalize_item(raw):
    if not isinstance(raw, dict):
        return None
    item_id = str(raw.get('id') or '').strip()
    if not item_id:
        return None
    variants = []
    for v in raw.get('variants') or []:
        if not isinstance(v, dict):
            continue
        variants.append({
            'id': str(v.get('id') or '').strip(),
            'color': str(v.get('color') or '').strip(),
            'size': str(v.get('size') or '').strip(),
            'quantity': _clamp_int(v.get('quantity')),
        })
    linked_products = []
    for lp in raw.get('linked_products') or []:
        if not isinstance(lp, dict):
            continue
        linked_products.append({
            'product_id': str(lp.get('product_id') or '').strip(),
            'product_name': str(lp.get('product_name') or '').strip(),
            'store_id': str(lp.get('store_id') or '').strip(),
            'store_name': str(lp.get('store_name') or '').strip(),
        })
    raw_qty = _optional_int(raw.get('quantity'))
    return {
        'id': item_id,
        'name': str(raw.get('name') or '').strip(),
        'sku': str(raw.get('sku') or '').strip(),
        'unit': str(raw.get('unit') or '').strip(),
        'quantity': max(0, raw_qty or 0),
        'minimum_quantity': _optional_int(raw.get('minimum_quantity')),
        'is_low': bool(raw.get('is_low')),
        'location': str(raw.get('location') or '').strip(),
        'unallocated_quantity': _optional_int(raw.get('unallocated_quantity')),
        'updated_at': str(raw.get('updated_at') or '').strip(),
        'updated_at_baghdad': _format_baghdad(raw.get('updated_at')),
        'variants': variants,
        'linked_products': linked_products,
    }


def fetch_items(db, *, store_id=None, query=None, limit=DEFAULT_LIMIT, timeout=12):
    cfg = config(db, public=False)
    api_key = cfg['api_key']
    if not api_key:
        raise WarehouseSyncError(
            'مفتاح قراءة المخزن غير مضبوط. أضف MENGER_WAREHOUSE_READ_API_KEY من إعدادات المتاجر أو متغيرات الخادم.',
            code='not_configured',
            status_code=503,
        )
    if len(api_key) < MIN_KEY_LENGTH:
        raise WarehouseSyncError(
            f'مفتاح قراءة المخزن يجب أن يكون {MIN_KEY_LENGTH} حرفاً على الأقل.',
            code='invalid_key_length',
            status_code=400,
        )

    url = cfg['endpoint']
    headers = {
        'Authorization': 'Bearer ' + api_key,
        'Accept': 'application/json',
        'Cache-Control': 'no-store',
    }
    page_limit = min(max(int(limit or DEFAULT_LIMIT), 1), MAX_LIMIT)
    clean_query = str(query or '').strip()[:MAX_QUERY_LENGTH]
    clean_store = str(store_id or '').strip()

    seen = {}
    ordered = []
    offset = 0
    for _ in range(MAX_PAGES):
        params = {'limit': page_limit, 'offset': offset}
        if clean_store:
            params['store_id'] = clean_store
        if clean_query:
            params['q'] = clean_query
        try:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=timeout,
                allow_redirects=False,
            )
        except requests.Timeout as exc:
            raise WarehouseSyncError('انتهت مهلة الاتصال بخادم المخزن؛ حاول مجدداً.', code='timeout') from exc
        except requests.RequestException as exc:
            raise WarehouseSyncError('تعذر الاتصال بخادم المخزن؛ تحقق من الرابط والاتصال.', code='network_error') from exc

        if 300 <= response.status_code < 400:
            raise WarehouseSyncError(
                'تم رفض إعادة التوجيه من خادم المخزن؛ استخدم رابط HTTPS الأساسي مباشرة.',
                code='redirect_blocked',
                status_code=response.status_code,
            )
        if response.status_code == 401:
            raise WarehouseSyncError(
                'مفتاح قراءة المخزن غير صحيح أو غير مصرح به (401).',
                code='unauthorized',
                status_code=401,
            )
        if response.status_code == 404:
            raise WarehouseSyncError(
                'المتجر المحدد غير موجود في مخزن Menger (404).',
                code='store_not_found',
                status_code=404,
            )
        if response.status_code == 503:
            err_code = ''
            try:
                err_code = str((response.json() or {}).get('error') or '')
            except ValueError:
                err_code = ''
            if err_code == 'integration_not_configured':
                raise WarehouseSyncError(
                    'مفتاح قراءة المخزن غير مفعّل بعد على خادم Menger (503).',
                    code='integration_not_configured',
                    status_code=503,
                )
            raise WarehouseSyncError(
                'خادم المخزن غير متاح حالياً (503).',
                code=err_code or 'service_unavailable',
                status_code=503,
            )
        if response.status_code != 200:
            raise WarehouseSyncError(
                f'فشل قراءة المخزن من Menger (HTTP {response.status_code}).',
                code='http_error',
                status_code=response.status_code,
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise WarehouseSyncError('استجابة المخزن ليست بصيغة JSON صحيحة.', code='invalid_json') from exc

        if not isinstance(payload, dict) or payload.get('ok') is not True or not isinstance(payload.get('items'), list):
            raise WarehouseSyncError('صيغة استجابة المخزن غير متوقعة.', code='invalid_payload')

        for raw_item in payload['items']:
            item = _normalize_item(raw_item)
            if item and item['id'] not in seen:
                seen[item['id']] = item
                ordered.append(item)

        pagination = payload.get('pagination') or {}
        next_offset = pagination.get('next_offset')
        if next_offset is None or not isinstance(next_offset, int) or next_offset <= offset:
            break
        offset = next_offset

    return ordered


def _remote_store_id(db, local_store):
    if db is None:
        return ''
    try:
        return str(menger.settings(db, local_store).get('store_id') or '').strip()
    except Exception:
        return ''


def _fetch_cached_scope(db, scope_store_id, *, force=False):
    cfg = config(db, public=False)
    cache_key = (cfg['base_url'], scope_store_id or '__all__')
    now = time.monotonic()
    ttl = _ttl_seconds()
    with _CACHE_LOCK:
        entry = _CACHE.get(cache_key)
        if entry and not force:
            if entry.get('fetched_at') and (now - entry['fetched_at']) < ttl:
                return entry['by_id'], entry['items']
            if entry.get('failed_at') and (now - entry['failed_at']) < ERROR_COOLDOWN_SECONDS:
                raise WarehouseSyncError(entry.get('error') or 'تعذر الاتصال بخادم المخزن مؤقتاً.', code='cooldown')
    try:
        items = fetch_items(db, store_id=scope_store_id or None)
    except WarehouseSyncError as exc:
        with _CACHE_LOCK:
            prev = _CACHE.get(cache_key) or {}
            prev.update(failed_at=now, error=str(exc))
            _CACHE[cache_key] = prev
        raise
    by_id = {item['id']: item for item in items}
    with _CACHE_LOCK:
        _CACHE[cache_key] = {
            'items': items,
            'by_id': by_id,
            'fetched_at': now,
            'error': '',
            'failed_at': 0.0,
        }
    return by_id, items


def _table_exists(db):
    if db is None:
        return False
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE name='warehouse_product_links'").fetchone())


def _link_dict(row):
    if not row:
        return {
            'enabled': False,
            'warehouse_item_id': '',
            'warehouse_item_name': '',
            'warehouse_sku': '',
            'remote_product_id': '',
            'last_quantity': None,
            'last_variants': [],
            'last_is_low': False,
            'last_minimum_quantity': None,
            'last_unit': '',
            'last_location': '',
            'last_unallocated_quantity': None,
            'last_updated_at': '',
            'last_updated_at_baghdad': '',
            'last_synced_at': '',
            'last_synced_at_baghdad': '',
            'last_error': '',
            'color_map': {},
        }
    raw_variants = []
    try:
        parsed = json.loads(row['last_variants_json'] or '[]')
        if isinstance(parsed, list):
            raw_variants = parsed
    except (TypeError, ValueError):
        raw_variants = []
    color_map = {}
    try:
        raw_cmap = row['color_map_json'] if 'color_map_json' in row.keys() else '{}'
        parsed_map = json.loads(raw_cmap or '{}')
        if isinstance(parsed_map, dict):
            color_map = {str(k).strip(): str(v).strip() for k, v in parsed_map.items() if str(k).strip() and str(v).strip()}
    except (TypeError, ValueError):
        color_map = {}
    return {
        'enabled': bool(row['enabled']),
        'warehouse_item_id': row['warehouse_item_id'] or '',
        'warehouse_item_name': row['warehouse_item_name'] or '',
        'warehouse_sku': row['warehouse_sku'] or '',
        'remote_product_id': row['remote_product_id'] or '',
        'last_quantity': row['last_quantity'],
        'last_variants': raw_variants,
        'last_is_low': bool(row['last_is_low']),
        'last_minimum_quantity': row['last_minimum_quantity'],
        'last_unit': row['last_unit'] or '',
        'last_location': row['last_location'] or '',
        'last_unallocated_quantity': row['last_unallocated_quantity'],
        'last_updated_at': row['last_updated_at'] or '',
        'last_updated_at_baghdad': _format_baghdad(row['last_updated_at']),
        'last_synced_at': row['last_synced_at'] or '',
        'last_synced_at_baghdad': _format_baghdad(row['last_synced_at']),
        'last_error': row['last_error'] or '',
        'color_map': color_map,
    }


def get_links(db, store):
    if not _table_exists(db):
        return {}
    rows = db.execute(
        'SELECT * FROM warehouse_product_links WHERE store_id=?',
        (store,),
    ).fetchall()
    return {row['product_id']: _link_dict(row) for row in rows}


def get_link(db, store, product_id):
    if not _table_exists(db):
        return _link_dict(None)
    row = db.execute(
        'SELECT * FROM warehouse_product_links WHERE store_id=? AND product_id=?',
        (store, product_id),
    ).fetchone()
    return _link_dict(row)


def enabled_product_ids(db, store):
    if not _table_exists(db):
        return set()
    rows = db.execute(
        "SELECT product_id FROM warehouse_product_links WHERE store_id=? AND enabled=1 AND warehouse_item_id!=''",
        (store,),
    ).fetchall()
    return {row[0] for row in rows}


def _maybe_commit(db, was_in_tx):
    if db is not None and not was_in_tx:
        db.commit()


def _write_snapshot(db, store, product_id, item, synced_iso):
    variants_json = json.dumps(item.get('variants') or [], ensure_ascii=False)
    remote_pid = ''
    linked = item.get('linked_products') or []
    if linked and isinstance(linked[0], dict):
        remote_pid = str(linked[0].get('product_id') or '').strip()
    db.execute(
        """UPDATE warehouse_product_links
           SET warehouse_item_name=CASE WHEN ?!='' THEN ? ELSE warehouse_item_name END,
               warehouse_sku=CASE WHEN ?!='' THEN ? ELSE warehouse_sku END,
               remote_product_id=CASE WHEN remote_product_id='' AND ?!='' THEN ? ELSE remote_product_id END,
               last_quantity=?,
               last_variants_json=?,
               last_is_low=?,
               last_minimum_quantity=?,
               last_unit=?,
               last_location=?,
               last_unallocated_quantity=?,
               last_updated_at=?,
               last_synced_at=?,
               last_error=''
           WHERE store_id=? AND product_id=?""",
        (
            item.get('name') or '', item.get('name') or '',
            item.get('sku') or '', item.get('sku') or '',
            remote_pid, remote_pid,
            _clamp_int(item.get('quantity')),
            variants_json,
            1 if item.get('is_low') else 0,
            item.get('minimum_quantity'),
            item.get('unit') or '',
            item.get('location') or '',
            item.get('unallocated_quantity'),
            item.get('updated_at') or '',
            synced_iso,
            store, product_id,
        ),
    )


def _write_error(db, store, product_id, message):
    db.execute(
        'UPDATE warehouse_product_links SET last_error=? WHERE store_id=? AND product_id=?',
        (str(message or '')[:300], store, product_id),
    )


def sync_store(db, store, *, product_ids=None, force=False):
    if not _table_exists(db):
        return {'synced': 0, 'missing': [], 'error': ''}
    links = get_links(db, store)
    target_ids = [
        pid for pid, link in links.items()
        if link['warehouse_item_id'] and (
            (product_ids is not None and pid in product_ids)
            or (product_ids is None and link['enabled'])
        )
    ]
    if not target_ids:
        return {'synced': 0, 'missing': [], 'error': ''}

    remote_store = _remote_store_id(db, store)
    by_id = {}
    try:
        if remote_store:
            try:
                by_id, _ = _fetch_cached_scope(db, remote_store, force=force)
            except WarehouseSyncError as exc:
                if exc.code == 'store_not_found':
                    by_id = {}
                else:
                    raise
        wanted_item_ids = {links[pid]['warehouse_item_id'] for pid in target_ids}
        if not wanted_item_ids.issubset(by_id.keys()):
            all_by_id, _ = _fetch_cached_scope(db, '', force=force)
            by_id = {**all_by_id, **by_id}
    except WarehouseSyncError as exc:
        was_in_tx = bool(db.in_transaction)
        for pid in target_ids:
            _write_error(db, store, pid, str(exc))
        _maybe_commit(db, was_in_tx)
        return {'synced': 0, 'missing': [], 'error': str(exc)}

    synced_iso = datetime.now(timezone.utc).isoformat()
    synced = 0
    missing = []
    was_in_tx = bool(db.in_transaction)
    for pid in target_ids:
        item_id = links[pid]['warehouse_item_id']
        item = by_id.get(item_id)
        if item:
            _write_snapshot(db, store, pid, item, synced_iso)
            synced += 1
        else:
            missing.append(pid)
            _write_error(db, store, pid, 'الصنف غير موجود حالياً في المخزن (تحقق من الربط).')
    _maybe_commit(db, was_in_tx)
    return {'synced': synced, 'missing': missing, 'error': ''}


def save_link(db, store, product_id, data, *, sync_now=True):
    was_in_tx = bool(db.in_transaction)
    init_db(db)
    existing = get_link(db, store, product_id)
    enabled = bool(data.get('enabled')) if 'enabled' in data else existing['enabled']
    item_id = str(data.get('warehouse_item_id', existing['warehouse_item_id']) or '').strip()[:120]
    item_name = str(data.get('warehouse_item_name', existing['warehouse_item_name']) or '').strip()[:200]
    sku = str(data.get('warehouse_sku', existing['warehouse_sku']) or '').strip()[:120]
    remote_product_id = str(data.get('remote_product_id', existing['remote_product_id']) or '').strip()[:120]

    if enabled and not item_id:
        raise WarehouseSyncError('اختر صنفاً من المخزن أولاً قبل تفعيل الربط.')

    item_changed = item_id != existing['warehouse_item_id']
    if 'color_map' in data:
        raw_cm = data.get('color_map')
        if not isinstance(raw_cm, dict):
            raise WarehouseSyncError('تنسيق مطابقة الألوان غير صحيح.')
        clean_cm = {
            str(k).strip()[:80]: str(v).strip()[:80]
            for k, v in raw_cm.items()
            if str(k).strip() and str(v).strip()
        }
    else:
        clean_cm = {} if item_changed else dict(existing.get('color_map') or {})
    color_map_json = json.dumps(clean_cm, ensure_ascii=False)
    db.execute(
        """INSERT INTO warehouse_product_links (
               store_id, product_id, enabled, warehouse_item_id,
               warehouse_item_name, warehouse_sku, remote_product_id, color_map_json
           ) VALUES(?,?,?,?,?,?,?,?)
           ON CONFLICT(store_id, product_id) DO UPDATE SET
               enabled=excluded.enabled,
               warehouse_item_id=excluded.warehouse_item_id,
               warehouse_item_name=excluded.warehouse_item_name,
               warehouse_sku=excluded.warehouse_sku,
               remote_product_id=excluded.remote_product_id,
               color_map_json=excluded.color_map_json,
               last_quantity=CASE WHEN ? THEN NULL ELSE last_quantity END,
               last_variants_json=CASE WHEN ? THEN '[]' ELSE last_variants_json END,
               last_is_low=CASE WHEN ? THEN 0 ELSE last_is_low END,
               last_updated_at=CASE WHEN ? THEN '' ELSE last_updated_at END,
               last_synced_at=CASE WHEN ? THEN '' ELSE last_synced_at END,
               last_error=CASE WHEN ? THEN '' ELSE last_error END""",
        (
            store, product_id, 1 if enabled else 0, item_id,
            item_name, sku, remote_product_id, color_map_json,
            1 if item_changed else 0,
            1 if item_changed else 0,
            1 if item_changed else 0,
            1 if item_changed else 0,
            1 if item_changed else 0,
            1 if (item_changed or not enabled) else 0,
        ),
    )
    _maybe_commit(db, was_in_tx)

    sync_result = {'synced': 0, 'missing': [], 'error': ''}
    if sync_now and item_id and (enabled or item_changed):
        if config(db, public=True)['configured']:
            sync_result = sync_store(db, store, product_ids={product_id}, force=True)
    return get_link(db, store, product_id), sync_result


_CLOSE_SHADE_PAIRS = {
    frozenset(('أبيض', 'كريمي')),
    frozenset(('أبيض', 'بيج')),
    frozenset(('كريمي', 'بيج')),
    frozenset(('خمري', 'ماروني')),
    frozenset(('أحمر', 'ماروني')),
    frozenset(('أحمر', 'خمري')),
    frozenset(('أزرق', 'سماوي')),
    frozenset(('أزرق', 'نيلي')),
    frozenset(('أخضر', 'زيتي')),
    frozenset(('أخضر', 'فستقي')),
}


def _product_card_colors(product):
    """Extract ordered unique canonical colors declared on the local product card."""
    if not product:
        return []
    try:
        from . import product_variants as pv
    except ImportError:
        import product_variants as pv
    found = []
    for c in pv.colors(product.get('colors') or ''):
        if c and c not in found:
            found.append(c)
    img_colors = product.get('image_colors') or {}
    if isinstance(img_colors, dict):
        for raw in img_colors.values():
            c = variant_inventory.color_key(raw)
            if c and c not in found:
                found.append(c)
    return found


def resolve_warehouse_color_map(product, raw_variants, explicit_map=None):
    """Map warehouse variant color names to local product card colors safely.

    Returns (mapping_dict, sources_dict) where sources_dict[raw_color] is
    'manual', 'exact', 'auto', or 'unmatched'.
    """
    try:
        from . import product_variants as pv
    except ImportError:
        import product_variants as pv

    explicit = {str(k).strip(): str(v).strip() for k, v in (explicit_map or {}).items() if str(k).strip() and str(v).strip()}
    card_colors = _product_card_colors(product)
    wh_colors = list(dict.fromkeys(
        str(v.get('color') or '').strip()
        for v in (raw_variants or [])
        if isinstance(v, dict) and str(v.get('color') or '').strip()
    ))

    resolved = {}
    sources = {}
    used_card_colors = set()

    # 1. Explicit owner overrides always win.
    for raw in wh_colors:
        if raw in explicit:
            target = variant_inventory.color_key(explicit[raw]) or explicit[raw]
            resolved[raw] = target
            sources[raw] = 'manual'
            if target in card_colors:
                used_card_colors.add(target)

    # 2. Exact canonical match against product card colors.
    for raw in wh_colors:
        if raw in resolved:
            continue
        ck = variant_inventory.color_key(raw)
        if ck in card_colors:
            resolved[raw] = ck
            sources[raw] = 'exact'
            used_card_colors.add(ck)

    # 3. Safe deterministic reconciliation for remaining compound/synonym warehouse colors.
    unmatched_wh = [raw for raw in wh_colors if raw not in resolved]
    unmatched_card = [c for c in card_colors if c not in used_card_colors]

    if unmatched_wh and unmatched_card:
        # 3a. Direct token overlap inside compound color (e.g., "كريمي + احمر" -> unmatched "كريمي").
        for raw in list(unmatched_wh):
            tokens = [c for c in pv.colors(raw) if c in unmatched_card]
            if len(tokens) == 1:
                resolved[raw] = tokens[0]
                sources[raw] = 'auto'
                used_card_colors.add(tokens[0])
                unmatched_wh.remove(raw)
                unmatched_card.remove(tokens[0])

    if unmatched_wh and unmatched_card:
        # 3b. Close shade match (e.g., "احمر + ابيض" contains "أبيض" ~ unmatched "كريمي").
        for raw in list(unmatched_wh):
            raw_tokens = set(pv.colors(raw))
            shade_hits = [
                c for c in unmatched_card
                if any(frozenset((tok, c)) in _CLOSE_SHADE_PAIRS for tok in raw_tokens)
            ]
            if len(shade_hits) == 1:
                resolved[raw] = shade_hits[0]
                sources[raw] = 'auto'
                used_card_colors.add(shade_hits[0])
                unmatched_wh.remove(raw)
                unmatched_card.remove(shade_hits[0])

    # 3c. Unambiguous 1-to-1 residual when at least one other color already matched verbatim.
    if len(unmatched_wh) == 1 and len(unmatched_card) == 1 and len(used_card_colors) >= 1:
        resolved[unmatched_wh[0]] = unmatched_card[0]
        sources[unmatched_wh[0]] = 'auto'
        used_card_colors.add(unmatched_card[0])
        unmatched_wh.clear()
        unmatched_card.clear()

    # Fallback for any still-unmatched color: canonical color_key or raw string.
    for raw in wh_colors:
        if raw not in resolved:
            resolved[raw] = variant_inventory.color_key(raw) or raw
            sources[raw] = 'unmatched' if card_colors else 'exact'

    return resolved, sources


_KIDS_LETTER_LADDER = ('XS', 'S', 'M', 'L', 'XL', 'XXL', 'XXXL')


def _kids_letter_rank(raw_size):
    s = str(raw_size or '').strip().upper().replace(' ', '')
    s = {'2XL': 'XXL', '3XL': 'XXXL', '2X': 'XXL', '3X': 'XXXL', '1XL': 'XL'}.get(s, s)
    return _KIDS_LETTER_LADDER.index(s) if s in _KIDS_LETTER_LADDER else None


def _is_kids_age_product(product):
    if not isinstance(product, dict):
        return False
    if product.get('size_system') == 'age' or product.get('selection_mode') == 'age':
        return True
    if product.get('audience') in {'boys', 'girls', 'children'}:
        return True
    if product.get('store_id') in ('baraah-kids', 'nasmat-tifl'):
        return product.get('size_system') not in {'shoe', 'none', 'weight'}
    return False


def _product_age_bounds_years(product):
    # Parse explicit card `sizes` text FIRST (e.g. "من 1 الى 4 سنوات") so stale/default
    # `age_max_months=144` metadata NEVER shifts a 1-4y baby jacket to 11-12 years!
    try:
        from . import product_variants as pv
    except ImportError:
        import product_variants as pv
    sz_text = pv.normalize_age_words(product.get('sizes') or '')
    m = re.search(r'(\d{1,2})\s*(?:سنوات|سن[هة]|سنين)?\s*(?:الى|الي|لحد|[-–—])\s*(\d{1,2})', sz_text)
    if m:
        lo, hi = int(m[1]), int(m[2])
        if 1 <= lo <= hi <= 18:
            return lo, hi
    a_min = product.get('age_min_months')
    a_max = product.get('age_max_months')
    if a_min is not None and a_max is not None:
        try:
            lo = max(1, round(float(a_min) / 12))
            hi = max(lo, round(float(a_max) / 12))
            return lo, hi
        except (TypeError, ValueError):
            pass
    return None, None


def _kids_warehouse_size_map(product, raw_variants):
    """Map kids warehouse size labels onto canonical '<N> شهر' keys:
    - Plain year integers 1..16 (e.g. P036: '6','8','9','10','12') -> '72 شهر'..'144 شهر'
    - Kids letter ladders (e.g. P035 1-4y L/XL/XXL -> 24/36/48 شهر; P026 2-7y S..XXXL -> 24..84 شهر)
      anchored from the top of the product's documented age range so raw XL/XXL/XXXL NEVER leak to kids shoppers.
    """
    if not _is_kids_age_product(product) or not raw_variants:
        return {}
    raw_sizes = list(dict.fromkeys(str(v.get('size') or '').strip() for v in raw_variants if isinstance(v, dict) and str(v.get('size') or '').strip()))
    if not raw_sizes:
        return {}
    mapping = {}
    # 1) Plain year integers 1..16 (never 80..170 Chinese cm codes!)
    for rs in raw_sizes:
        if rs.isdigit() and 1 <= int(rs) <= 16:
            mapping[rs] = f'{int(rs) * 12} شهر'
    # 2) Older-kids Chinese height ladders (80..170 cm) when card upper age exceeds default 10y cap
    # (e.g. P028 5-13y with 120..170 cm so 160/170 map to 11-13y instead of capping at 10y!)
    cm_items = []
    for rs in raw_sizes:
        m_cm = re.fullmatch(r'(\d{2,3})\s*(?:سم|سانتي|سنتيمتر|cm)?', rs, re.I)
        if m_cm:
            cm_val = int(m_cm[1])
            if cm_val in variant_inventory.CHINESE_KIDS_SIZE_MONTHS:
                cm_items.append((rs, cm_val))
    if len(cm_items) >= 2:
        lo_y, hi_y = _product_age_bounds_years(product)
        min_cm = min(c for _, c in cm_items)
        max_cm = max(c for _, c in cm_items)
        default_max_y = variant_inventory.CHINESE_KIDS_SIZE_MONTHS[max_cm] // 12
        if max_cm >= 150 and lo_y is not None and hi_y is not None and hi_y > default_max_y and max_cm > min_cm:
            for rs, cm_val in cm_items:
                yr = round(lo_y + ((cm_val - min_cm) / (max_cm - min_cm)) * (hi_y - lo_y))
                yr = max(lo_y, min(hi_y, yr))
                mapping[rs] = f'{yr * 12} شهر'
    # 3) Letter sizes S/M/L/XL/XXL/XXXL on kids age products
    letter_items = [(rs, rk) for rs in raw_sizes if (rk := _kids_letter_rank(rs)) is not None]
    if letter_items:
        lo_y, hi_y = _product_age_bounds_years(product)
        if lo_y is None or hi_y is None:
            lo_y, hi_y = 1, max(4, len(letter_items))
        # Missing zero-stock rows must not silently resize every remaining garment.
        # The documented 1–4 ladder ends at XXL, the 2–7 ladder at XXXL.
        top = {('P035', 1, 4): 'XXL', ('P026', 2, 7): 'XXXL'}.get(
            (product.get('product_id'), lo_y, hi_y)) if product.get('store_id') in ('baraah-kids', 'nasmat-tifl') else None
        max_rk = max(rk for _, rk in letter_items)
        if top:
            max_rk = max(max_rk, _kids_letter_rank(top))
        for rs, rk in letter_items:
            yr = max(lo_y, min(hi_y, hi_y - (max_rk - rk)))
            mapping[rs] = f'{yr * 12} شهر'
    return mapping


def _mapped_size_label(product, raw_size, *, kids_size_map=None):
    """Human-friendly Arabic label shown on the product card for Chinese/letter/year kids codes."""
    raw = str(raw_size or '').strip()
    if not raw or not product:
        return ''
    size = (kids_size_map or {}).get(raw) or variant_inventory.size_key(product, raw, allow_explicit_clothing=True)
    if size.endswith(' شهر'):
        try:
            months = int(size.split()[0])
        except ValueError:
            return ''
        try:
            from . import product_variants as pv
        except ImportError:
            import product_variants as pv
        label = pv.age_text(months / 12)
        return label if label and label != raw else ''
    if size and size != raw and size != raw.upper():
        return size
    return ''


def annotate_link_for_product(link, product):
    """Attach mapped_size, mapped_color, and resolved_color_map hints for the dashboard product card."""
    if not link or not product:
        return link
    enriched = dict(link)
    raw_variants = link.get('last_variants') or []
    resolved_colors, color_sources = resolve_warehouse_color_map(
        product, raw_variants, explicit_map=link.get('color_map'),
    )
    kids_size_map = _kids_warehouse_size_map(product, raw_variants)
    variants_out = []
    for v in raw_variants:
        if not isinstance(v, dict):
            continue
        item = dict(v)
        mapped_sz = _mapped_size_label(product, v.get('size'), kids_size_map=kids_size_map)
        if mapped_sz:
            item['mapped_size'] = mapped_sz
        raw_c = str(v.get('color') or '').strip()
        if raw_c and raw_c in resolved_colors:
            item['mapped_color'] = resolved_colors[raw_c]
            item['color_source'] = color_sources.get(raw_c, 'exact')
        variants_out.append(item)
    enriched['last_variants'] = variants_out
    enriched['resolved_color_map'] = [
        {
            'warehouse_color': raw_c,
            'mapped_color': resolved_colors[raw_c],
            'source': color_sources.get(raw_c, 'exact'),
        }
        for raw_c in resolved_colors
    ]
    enriched['card_colors'] = _product_card_colors(product)
    return enriched


def normalize_variants_for_product(product, raw_variants, *, explicit_color_map=None):
    """Map Menger warehouse variants onto variant_inventory (color, size, quantity) rows."""
    if not raw_variants:
        return []
    resolved_colors, _ = resolve_warehouse_color_map(product, raw_variants, explicit_map=explicit_color_map)
    kids_size_map = _kids_warehouse_size_map(product, raw_variants)
    aggregated = defaultdict(int)
    for v in raw_variants:
        if not isinstance(v, dict):
            continue
        raw_color = str(v.get('color') or '').strip()
        raw_size = str(v.get('size') or '').strip()
        color = resolved_colors.get(raw_color, '') if raw_color else ''
        if raw_color and not color:
            color = variant_inventory.color_key(raw_color) or raw_color
        size = kids_size_map.get(raw_size) or (variant_inventory.size_key(product, raw_size, allow_explicit_clothing=True) if raw_size else '')
        if raw_size and not size:
            size = raw_size
        qty = _clamp_int(v.get('quantity'))
        aggregated[(color, size)] += qty
    return [
        {'color': color, 'size': size, 'quantity': qty}
        for (color, size), qty in sorted(aggregated.items())
    ]


def overlay_product(product, link):
    """Apply a single product's warehouse link snapshot without mutating the input dict."""
    if not link or not link.get('enabled') or not link.get('warehouse_item_id'):
        return product
    has_snapshot = (link.get('last_quantity') is not None) or bool(link.get('last_variants'))
    if not has_snapshot:
        copy = dict(product)
        copy['_warehouse_live'] = {
            'enabled': True,
            'synced': False,
            'item_id': link['warehouse_item_id'],
            'item_name': link['warehouse_item_name'],
            'sku': link['warehouse_sku'],
            'error': link.get('last_error') or '',
        }
        return copy

    copy = dict(product)
    total_qty = _clamp_int(link.get('last_quantity'))
    norm_variants = normalize_variants_for_product(
        copy,
        link.get('last_variants') or [],
        explicit_color_map=link.get('color_map'),
    )

    if norm_variants:
        copy['variant_stock'] = norm_variants
        in_stock_rows = [row for row in norm_variants if row['quantity'] > 0]
        available_any = bool(in_stock_rows)
        copy['stock'] = 'متوفر' if available_any else 'نفذ'
        copy['stock_quantity'] = str(total_qty)
        if available_any:
            # Keep card-level colors & sizes strictly consistent with LIVE in-stock warehouse rows
            # so Turn 1 NEVER promises an OOS color or age that Turn 5 checkout rejects!
            live_colors = list(dict.fromkeys(r['color'] for r in in_stock_rows if r.get('color')))
            if live_colors:
                copy['colors'] = '، '.join(live_colors)
            live_sizes = list(dict.fromkeys(r['size'] for r in in_stock_rows if r.get('size')))
            if live_sizes:
                month_vals = []
                all_months = True
                for sz in live_sizes:
                    if str(sz).endswith(' شهر'):
                        try:
                            month_vals.append(int(str(sz).split()[0]))
                        except ValueError:
                            all_months = False
                    else:
                        all_months = False
                if all_months and month_vals:
                    try:
                        from . import product_variants as pv
                    except ImportError:
                        import product_variants as pv
                    sorted_m = sorted(set(month_vals))
                    has_multi_year_steps = (
                        len(sorted_m) >= 4
                        and max(b - a for a, b in zip(sorted_m, sorted_m[1:])) <= 24
                        and any(b - a > 12 for a, b in zip(sorted_m, sorted_m[1:]))
                    )
                    if has_multi_year_steps:
                        all_m = sorted({
                            int(str(r.get('size')).split()[0])
                            for r in norm_variants
                            if str(r.get('size') or '').endswith(' شهر')
                        })
                        low_span_m = sorted_m[0] - 12 if (sorted_m[0] >= 72 and (sorted_m[0] - 24) in all_m) else sorted_m[0]
                        lo_lbl = pv.age_text(low_span_m / 12)
                        hi_lbl = pv.age_text(sorted_m[-1] / 12)
                        copy['sizes'] = f'من {lo_lbl} إلى {hi_lbl}'
                        copy['age_min_months'] = max(1, low_span_m - 3)
                        copy['age_max_months'] = sorted_m[-1] + 4
                    else:
                        human_ages = list(dict.fromkeys(pv.age_text(m / 12) for m in sorted_m if pv.age_text(m / 12)))
                        if human_ages:
                            copy['sizes'] = '، '.join(human_ages)
                        # Preserve owner-approved flexible kids age tolerance (-3 to +4 months)
                        copy['age_min_months'] = max(1, sorted_m[0] - 3)
                        copy['age_max_months'] = sorted_m[-1] + 4
                else:
                    try:
                        from . import product_variants as pv
                    except ImportError:
                        import product_variants as pv
                    orig_sz = str(product.get('sizes') or '').strip()
                    orig_sd = pv.size_data(orig_sz) if orig_sz else {}
                    if orig_sd.get('weights') and not (orig_sd.get('numbers') or orig_sd.get('labels') or orig_sd.get('ranges')):
                        copy['sizes'] = f"{orig_sz} — القياس المتوفر: {'، '.join(live_sizes)}"
                    else:
                        copy['sizes'] = '، '.join(live_sizes)
    else:
        copy.pop('variant_stock', None)
        copy['stock_quantity'] = str(total_qty)
        copy['stock'] = 'متوفر' if total_qty > 0 else 'نفذ'

    if link.get('last_is_low') and copy['stock'] == 'متوفر':
        cues = list(copy.get('sales_cues') or [])
        if 'limited_stock' not in cues:
            cues.append('limited_stock')
        copy['sales_cues'] = cues

    copy['_warehouse_live'] = {
        'enabled': True,
        'synced': True,
        'item_id': link['warehouse_item_id'],
        'item_name': link['warehouse_item_name'],
        'sku': link['warehouse_sku'],
        'quantity': total_qty,
        'is_low': bool(link.get('last_is_low')),
        'synced_at': link.get('last_synced_at') or '',
        'updated_at': link.get('last_updated_at') or '',
        'error': link.get('last_error') or '',
    }
    return copy


def apply_live_stock(db, store, products, *, refresh=True):
    """Overlay live Menger warehouse stock onto enabled products in `store`."""
    if not products or not _table_exists(db):
        return products
    links = get_links(db, store)
    enabled = {
        pid: link for pid, link in links.items()
        if link.get('enabled') and link.get('warehouse_item_id')
    }
    if not enabled:
        return products

    if refresh and config(db, public=True)['configured']:
        try:
            sync_store(db, store, force=False)
            links = get_links(db, store)
            enabled = {
                pid: link for pid, link in links.items()
                if link.get('enabled') and link.get('warehouse_item_id')
            }
        except Exception:
            # Graceful fallback to cached SQLite snapshot: live chats must never crash.
            pass

    result = []
    for product in products:
        pid = product.get('product_id')
        if product.get('store_id', store) == store and pid in enabled:
            result.append(overlay_product(product, enabled[pid]))
        else:
            result.append(product)
    return result


def browse_items(db, local_store, *, query='', all_stores=False):
    """Server-side warehouse item browser for the dashboard product picker."""
    remote_store = '' if all_stores else _remote_store_id(db, local_store)
    scoped = bool(remote_store)
    items = []
    fallback_all = False
    if remote_store:
        try:
            items = fetch_items(db, store_id=remote_store, query=query)
        except WarehouseSyncError as exc:
            if exc.code == 'store_not_found':
                items = fetch_items(db, store_id=None, query=query)
                scoped = False
                fallback_all = True
            else:
                raise
        if not items and not query:
            # Store might not have linked_products set inside Menger yet; show all items so owner can link manually.
            items = fetch_items(db, store_id=None, query=query)
            scoped = False
            fallback_all = True
    else:
        items = fetch_items(db, store_id=None, query=query)
    return {
        'items': items,
        'scoped_to_store': scoped,
        'fallback_all_stores': fallback_all,
        'remote_store_id': remote_store,
    }
