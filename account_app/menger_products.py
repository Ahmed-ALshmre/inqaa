"""Catalogue changes sent by Menger: create a product, change it, stop it or delete it.

Server-to-server only. Menger names a product by its own id; the catalogue code (P001…) stays ours.
Only the fields that Menger sends change, so the details completed in the dashboard survive.
"""
import base64
import hmac
import os
import re
import sqlite3
from datetime import datetime, timezone
from urllib.parse import urlparse

from flask import jsonify, request

try:
    from . import catalog_profile
except ImportError:
    import catalog_profile

STORES = ('nasmat-tifl',)
TEXTS = {'name': 200, 'colors': 500, 'sizes': 500, 'fabric': 300, 'lining': 200, 'description': 3000,
         'audience': 30, 'product_type': 60,
         'reply_category': 60, 'product_type_label': 60, 'product_family': 60,
         'size_system': 30, 'measurements': 3000, 'fit_notes': 3000,
         'fit_tendency': 30, 'fit_guidance': 300, 'style': 500,
         'transparency': 300, 'stretch': 300, 'closure': 300,
         'sale_unit': 200, 'bundle_contents': 1000, 'offer': 1000,
         'faq': 3000, 'inspection_policy': 1000, 'delivery': 1000,
         'real_photo_notes': 1000}
INT_FIELDS = {'stock_quantity': 1000000, 'age_min_months': 216, 'age_max_months': 216,
              'size_flex_down_months': 36, 'size_flex_up_months': 36}
LIST_FIELDS = {'occasions'}
BOOL_FIELDS = {'clearance'}
STATUSES = {'active': 'active', 'stopped': 'inactive', 'paused': 'inactive', 'inactive': 'inactive'}
MAX_IMAGES, MAX_IMAGE = 10, 5_000_000
MAX_BODY = 30_000_000
ALLOWED = {*TEXTS, *INT_FIELDS, *LIST_FIELDS, *BOOL_FIELDS, 'store_id', 'menger_product_id', 'price', 'available', 'status', 'image_urls', 'images_base64'}


class Rejected(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def init_db(db):
    db.execute('''CREATE TABLE IF NOT EXISTS menger_catalog_products (
        store_id TEXT NOT NULL, menger_product_id TEXT NOT NULL, product_id TEXT NOT NULL,
        deleted INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL,
        PRIMARY KEY(store_id, menger_product_id), UNIQUE(store_id, product_id))''')


def expected_key():
    # Menger already holds the packing-screen key; a separate one takes over as soon as it is set.
    return (os.environ.get('INQAA_PRODUCTS_KEY', '') or os.environ.get('INQAA_MESSAGE_KEY', '')).strip()


def price_text(value):
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise Rejected('السعر غير صحيح')
    text = str(value).strip()
    if not re.fullmatch(r'\d{1,9}(?:\.0+)?', text):
        raise Rejected('السعر يكون رقماً بالدينار مثل 16000')
    amount = int(text.split('.')[0])
    if not 1000 <= amount <= 10_000_000:
        raise Rejected('السعر بالدينار الكامل، مثل 16000 مو 16')
    return str(amount)


def image_kind(raw):
    if raw.startswith(b'\xff\xd8\xff'):
        return '.jpg'
    if raw.startswith(b'\x89PNG\r\n\x1a\n'):
        return '.png'
    if raw[:4] == b'RIFF' and raw[8:12] == b'WEBP':
        return '.webp'
    raise Rejected('صيغة الصورة لازم JPG أو PNG أو WEBP')


def pictures(data):
    """Validated https links and decoded files; None when Menger did not send pictures."""
    if 'image_urls' not in data and 'images_base64' not in data:
        return None
    links, files = data.get('image_urls') or [], data.get('images_base64') or []
    if not isinstance(links, list) or not isinstance(files, list) or len(links) + len(files) > MAX_IMAGES:
        raise Rejected(f'الصور قائمة بحد أقصى {MAX_IMAGES}')
    for link in links:
        parsed = urlparse(link) if isinstance(link, str) and len(link) <= 2000 and not re.search(r'\s', link) else None
        if not parsed or parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password:
            raise Rejected('رابط الصورة لازم يبدأ بـ https://')
    decoded = []
    for encoded in files:
        if not isinstance(encoded, str) or len(encoded) > MAX_IMAGE * 4 // 3 + 4:
            raise Rejected('حجم الصورة أكبر من 5 ميغابايت')
        try:
            raw = base64.b64decode(encoded, validate=True)
        except ValueError:
            raise Rejected('الصورة غير صالحة') from None
        decoded.append((raw, image_kind(raw)))
    return list(links), decoded


def changes(data):
    """Translate Menger's fields to catalogue fields."""
    result = {}
    for field, limit in TEXTS.items():
        if field in data:
            value = data[field]
            if isinstance(value, list) and all(isinstance(item, str) for item in value):
                value = '، '.join(item.strip() for item in value if item.strip())
            if not isinstance(value, str) or len(value) > limit:
                raise Rejected(f'الحقل {field} غير صحيح')
            result['product_name' if field == 'name' else field] = value.strip()
    if 'product_name' in result:
        if not result['product_name']:
            raise Rejected('اسم المنتج مطلوب')
        result['order_name'] = result['product_name']  # Bookings return to Menger under its own name.
    for field, labels in (('audience', catalog_profile.AUDIENCES), ('product_type', catalog_profile.TYPES)):
        if field in result:  # Menger may send the Arabic label shown in the dashboard.
            result[field] = {label: key for key, label in labels.items()}.get(result[field], result[field])
    for field, maximum in INT_FIELDS.items():
        if field in data:
            value = data[field]
            if type(value) is not int or not 0 <= value <= maximum:
                raise Rejected(f'الحقل {field} يجب أن يكون عدداً صحيحاً ضمن النطاق')
            result[field] = value
    for field in LIST_FIELDS:
        if field in data:
            values = data[field]
            if not isinstance(values, list) or len(values) > 20 or any(
                    not isinstance(v, str) or v not in catalog_profile.OCCASIONS for v in values):
                raise Rejected(f'الحقل {field} غير صحيح')
            result[field] = values
    for field in BOOL_FIELDS:
        if field in data:
            if type(data[field]) is not bool:
                raise Rejected(f'الحقل {field} يجب أن يكون true أو false')
            result[field] = data[field]
    if 'fit_tendency' in result and result['fit_tendency'] not in ('', 'small', 'true', 'large'):
        raise Rejected('fit_tendency غير صحيح')
    if 'price' in data:
        result['price'] = price_text(data['price'])
    if 'available' in data:
        if type(data['available']) is not bool:
            raise Rejected('available يكون true أو false')
        result['stock'] = 'متوفر' if data['available'] else 'نفذ'
    if 'status' in data:
        if not isinstance(data['status'], str) or data['status'] not in STATUSES:
            raise Rejected('الحالة تكون active أو stopped')
        result['status'] = STATUSES[data['status']]
    return result


def view(product, menger_id):
    missing = [name for name, key in (('الصور', 'image_url'), ('القياسات', 'sizes'), ('الألوان', 'colors'))
               if not product.get(key)]
    metadata = {key: product.get(key) for key in sorted((set(TEXTS) - {'name'}) |
                set(INT_FIELDS) | LIST_FIELDS | BOOL_FIELDS)}
    unknown_details = [key for key, value in metadata.items() if value is None or value == '' or value == []]
    return dict(menger_product_id=menger_id, product_id=product['product_id'], name=product['product_name'],
                price=product['price'], status='active' if product['status'] == 'active' else 'stopped',
                available=product.get('stock') != 'نفذ', missing=missing,
                metadata=metadata, unknown_details=unknown_details)


def install(module):
    def linked(db, store, menger_id):
        return db.execute('SELECT product_id,deleted FROM menger_catalog_products WHERE store_id=? AND menger_product_id=?',
                          (store, menger_id)).fetchone()

    def remember(db, store, menger_id, product_id, deleted=0):
        db.execute('''INSERT INTO menger_catalog_products VALUES(?,?,?,?,?) ON CONFLICT(store_id,menger_product_id)
            DO UPDATE SET product_id=excluded.product_id,deleted=excluded.deleted,updated_at=excluded.updated_at''',
                   (store, menger_id, product_id, deleted, datetime.now(timezone.utc).isoformat()))
        db.commit()

    def next_code(db, store, products):
        # A deleted product keeps its number: old chats and orders must never point at a new model.
        codes = [p['product_id'] for p in products if p['store_id'] == store]
        codes += [row[0] for row in db.execute('SELECT product_id FROM menger_catalog_products WHERE store_id=?', (store,))]
        numbers = [int(code[1:]) for code in codes if re.fullmatch(r'P\d+', code)]
        return f'P{max(numbers, default=0) + 1:03d}'

    def save_pictures(db, store, menger_id, sent):
        links, files = sent
        module.storage_maintenance.init(db)
        os.makedirs(module.UPLOADS_DIR, exist_ok=True)
        for index, (raw, extension) in enumerate(files, 1):
            filename, _ = module.storage_maintenance.store_upload(
                db, module.UPLOADS_DIR, store, f'menger-{index}{extension}', raw, extension, False)
            links.append(module.build_public_image_url(f'/product_image/uploads/{filename}'))
        return links

    def write(db, store, menger_id, data, create):
        fields, sent = changes(data), pictures(data)
        if not fields and sent is None:
            raise Rejected('ماكو أي تعديل بالطلب')
        with module._products_file_lock:
            products = module.load_products_from_file(all_stores=True)
            row = linked(db, store, menger_id)
            index = next((i for i, p in enumerate(products) if row and not row['deleted']
                          and p['store_id'] == store and p['product_id'] == row['product_id']), None)
            if index is None and not create:
                raise Rejected('المنتج غير موجود؛ أنشئه أولاً', 404)
            if index is None and not (fields.get('product_name') and fields.get('price')):
                raise Rejected('اسم المنتج وسعره مطلوبان')
            existing = products[index] if index is not None else None
            if sent is not None:
                fields['image_url'] = save_pictures(db, store, menger_id, sent)
            if existing is None:
                fields = dict(dict(stock='متوفر', status='active'), **fields, product_id=next_code(db, store, products))
            try:
                product = module._product_from_request(fields, existing)
                product['store_id'] = store
                if existing:
                    rows = module.variant_inventory.rows_by_product(db, store, active_only=True).get(product['product_id'])
                    if (rows and any(product.get(k) != existing.get(k) for k in ('colors', 'sizes', 'size_system'))
                            and module.variant_inventory.validated_rows(product, rows) != rows):
                        raise ValueError('تغيير القياس أو اللون يؤثر على المخزون المسجل؛ راجعه من لوحة أنيق.')
            except ValueError as exc:
                raise Rejected(str(exc)) from None
            if existing is None:
                products.append(product)
            else:
                products[index] = product
            # The link is written first: a failed file write is then repaired by Menger's retry, never duplicated.
            remember(db, store, menger_id, product['product_id'])
            module.save_products_to_file(products)
        return product, existing is None

    def remove(db, store, menger_id):
        with module._products_file_lock:
            row = linked(db, store, menger_id)
            if not row:
                raise Rejected('المنتج غير موجود', 404)
            if not row['deleted']:
                module.remove_catalog_product(db, store, row['product_id'])
                remember(db, store, menger_id, row['product_id'], 1)
        return row['product_id']

    def handle(menger_id=''):
        key = expected_key()
        if len(key) < 24 or not hmac.compare_digest(request.headers.get('X-Menger-Key', '').encode(), key.encode()):
            return jsonify(ok=False, error='مفتاح الربط غير صحيح'), 401
        if (request.content_length or 0) > MAX_BODY:
            return jsonify(ok=False, error='حجم الطلب كبير؛ قلل الصور'), 413
        data = request.get_json(silent=True) if request.method in ('POST', 'PATCH') else request.args.to_dict()
        if not isinstance(data, dict):
            return jsonify(ok=False, error='بيانات غير صالحة'), 400
        store = data.get('store_id')
        if store not in STORES:
            return jsonify(ok=False, error='هذا الربط متاح لمتجر نسمة طفل فقط'), 403
        token = module._current_store_id.set(store)
        try:
            if module.current_store_id() != store:
                raise Rejected('المتجر غير متطابق')
            unknown = sorted(set(data) - ALLOWED)
            if unknown:
                raise Rejected('حقول غير معروفة: ' + '، '.join(unknown)[:200])
            db = module.get_db()
            init_db(db)
            if request.method == 'GET':
                products = {p['product_id']: p for p in module.load_products_from_file(store)}
                rows = db.execute('SELECT menger_product_id,product_id FROM menger_catalog_products WHERE store_id=? AND deleted=0', (store,))
                return jsonify(ok=True, products=[view(products[r[1]], r[0]) for r in rows if r[1] in products])
            identity = menger_id or data.get('menger_product_id')
            if not isinstance(identity, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,80}', identity):
                raise Rejected('معرّف منتج المنجر غير صحيح')
            if menger_id and data.get('menger_product_id', menger_id) != menger_id:
                raise Rejected('معرّف المنتج بالرابط يختلف عن البيانات')
            if request.method == 'DELETE':
                return jsonify(ok=True, deleted=identity, product_id=remove(db, store, identity))
            product, created = write(db, store, identity, data, create=request.method == 'POST')
            return jsonify(ok=True, created=created, product=view(product, identity)), 201 if created else 200
        except Rejected as exc:
            return jsonify(ok=False, error=str(exc)), exc.status
        except sqlite3.Error as exc:
            print(f'[MengerProducts] {type(exc).__name__}', flush=True)
            return jsonify(ok=False, error='تعذر الحفظ حالياً؛ أعد المحاولة'), 503
        finally:
            module._current_store_id.reset(token)

    module.app.add_url_rule('/api/menger/products', 'menger_products', handle, methods=['GET', 'POST'])
    module.app.add_url_rule('/api/menger/products/<menger_id>', 'menger_product', handle, methods=['PATCH', 'DELETE'])

