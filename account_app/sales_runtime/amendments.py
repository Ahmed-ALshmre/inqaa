"""Order changes share the turn transaction. Never edit a possibly dispatched shipment."""
import json
from datetime import datetime
from zoneinfo import ZoneInfo

from .. import order_actions, pricing, product_albums, variant_inventory
from .contracts import ServiceRequired
from .orders import verified_order
from .store import Conflict, encode


def record_request(db, scope, order_id, kind, value):
    if not db.execute('SELECT 1 FROM orders WHERE id=? AND sender_id=? AND store_id=?',
                      (order_id, scope.sender, scope.store)).fetchone():
        raise Conflict('amendment_outside_scope')
    now = datetime.now(ZoneInfo('Asia/Baghdad')).isoformat()
    order_actions.record(db, scope.sender, order_id, dict(kind=kind, value=value), now, commit=False)
    return now


def editable_task(db, scope, order_id):
    row = db.execute("""SELECT status,payload FROM sales_v2_order_tasks
        WHERE scope=? AND order_id=? AND kind='fulfillment'""", (scope.key, order_id)).fetchone()
    if not row or row[0] not in ('prepared', 'queued'):
        return None
    if db.execute("""SELECT 1 FROM sales_v2_order_tasks WHERE order_id=? AND kind='confirmation'
                      AND status IN ('sending','unknown')""", (order_id,)).fetchone():
        return None
    if db.execute("""SELECT 1 FROM sales_v2_order_tasks WHERE order_id=? AND kind='notification'
                      AND status<>'queued'""", (order_id,)).fetchone():
        return None
    delivery = None
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='menger_deliveries'").fetchone():
        delivery = db.execute("""SELECT status,attempts,remote_order_id,local_store FROM menger_deliveries
                                WHERE order_id=?""", (order_id,)).fetchone()
    if delivery and (delivery[0] != 'pending' or delivery[1] or delivery[2] or delivery[3] != scope.store):
        return None
    if bool(delivery) != (row[0] == 'prepared'):
        return None
    return json.loads(row[1]), bool(delivery)


def append_line(db, scope, state, turn_id, catalog, amendment):
    """Return a receipt only if the exact order, stock and pending fulfillment agree."""
    oid = state['order_id']
    saved = verified_order(db, scope, oid)
    if not saved or oid != amendment['order_id']:
        raise ServiceRequired('order_change_requires_lookup')
    line = amendment['line']
    product = catalog.validate(line)
    if product_albums.stock_state(product) != 'available':
        raise ServiceRequired('order_change_stock_changed')
    pid = line['product_id']
    previous = saved['items']
    task = editable_task(db, scope, oid)
    if (not task or not amendment['explicit'] or state.get('price_request')
            or any(i['product_id'] == pid for i in previous)):
        return None
    booking, prepared = task
    if booking.get('items') != previous or booking.get('total_amount') != saved['total'] or booking.get('is_paid'):
        return None
    if 'is_paid' not in {col[1] for col in db.execute('PRAGMA table_info(orders)')}:
        return None
    if db.execute('SELECT 1 FROM orders WHERE id=? AND is_paid=1', (oid,)).fetchone():
        return None
    if any(i['product_id'] not in catalog.products for i in previous):
        return None
    if str(product.get('stock_quantity')).isdigit() and int(product['stock_quantity']) < line['quantity']:
        return None
    item = dict(line, product_name=product['product_name'], order_name=product.get('order_name') or product['product_name'],
                quantity_unit='piece', size_type='size')
    if line['size_system'] == 'age':
        item.update(size=f"{line['age_months']} شهر", size_type='age')
    if line['size_system'] == 'none':
        item['size_type'] = 'none'
    try:
        quote = pricing.quote(previous + [item], list(catalog.products.values()), booking['delivery_fee'])
    except (KeyError, ValueError):
        return None
    items = quote['items']
    if (items[:-1] != previous or items[-1]['product_id'] != pid or quote['delivery_fee'] != booking['delivery_fee']
            or (amendment.get('price_iqd') and amendment['price_iqd'] != items[-1]['unit_price'])):
        return None
    total = quote['product_total'] + quote['delivery_fee']
    if total - saved['total'] != items[-1]['unit_price'] or total <= saved['total']:
        return None
    variant_inventory.allocate(db, oid, scope.store, items, catalog.products.values())
    db.execute("""UPDATE orders SET order_items=?,product_total=?,total_amount=?,product_id=?,product_name=?,
        color='متعدد',size='متعدد' WHERE id=? AND store_id=? AND sender_id=? AND status='new'""",
        (encode(items), quote['product_total'], total, ', '.join(i['product_id'] for i in items),
         '، '.join(i['product_name'] for i in items), oid, scope.store, scope.sender))
    booking.update(items=items, product_total=quote['product_total'], total_amount=total)
    db.execute("""UPDATE sales_v2_order_tasks SET payload=? WHERE order_id=? AND scope=?
                  AND kind IN ('fulfillment','notification')""", (encode(booking), oid, scope.key))
    if prepared:
        from .. import menger
        if not db.execute("""DELETE FROM menger_deliveries WHERE order_id=? AND local_store=?
                            AND status='pending' AND attempts=0""", (oid, scope.store)).rowcount:
            raise Conflict('fulfillment_already_claimed')
        menger.enqueue(db, oid, booking, list(catalog.products.values()))
        check = db.execute('SELECT payload FROM menger_deliveries WHERE order_id=? AND local_store=?',
                           (oid, scope.store)).fetchone()
        if not check or json.loads(check[0])['total_price'] != total:
            raise Conflict('fulfillment_amendment_mismatch')
    if verified_order(db, scope, oid) != dict(items=items, total=total):
        raise Conflict('order_amendment_mismatch')
    state['cart'].append(line)
    return dict(order_id=oid, line_id=line['line_id'], product_id=pid, total=total)


def apply_addition(db, scope, state, turn_id, catalog, amendment, *, allow_write=None):
    latest = db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'", (scope.key,)).fetchone()[0]
    if latest != turn_id or state['control_mode'] != 'active' or (allow_write and not allow_write(scope)):
        raise Conflict('turn_superseded')
    oid = amendment['order_id']
    if amendment['line'].get('line_id') != f'addition-{turn_id}':
        raise Conflict('invalid_amendment_source')
    receipt = append_line(db, scope, state, turn_id, catalog, amendment)
    if receipt:
        return dict(amendment=True, parts=[dict(type='text', text=amendment['confirmed'], addition_receipt=receipt,
                                post_booking_upsell_done_order_id=oid)])
    now = record_request(db, scope, oid, 'add', amendment['details'])
    db.execute("""INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
        SELECT ?,?,?,?,'pending',? WHERE NOT EXISTS (SELECT 1 FROM human_reviews WHERE
        sender_id=? AND store_id=? AND reason=? AND status='pending')""",
        (scope.sender, scope.store, amendment['text'], amendment['reason'], now,
         scope.sender, scope.store, amendment['reason']))
    return dict(amendment=True, parts=[dict(type='text', text=amendment['pending'], post_booking_upsell_done_order_id=oid)])
