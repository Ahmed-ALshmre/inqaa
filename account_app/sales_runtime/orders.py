"""Atomic booking into the existing orders table, without history extraction."""
from datetime import datetime
import json
import re
from zoneinfo import ZoneInfo

from ..checkout import COLOR_REVIEW_STATUS
from .. import product_variants, variant_inventory
from .cart import CartService
from .store import Conflict, encode


CONFIRMATION = ('تم تثبيت الطلب. يرجى فحص الطلب بحضور المندوب والتأكد من الموديل والقياس. '
                'إذا لم يطابق الطلب يرجع مع المندوب بدون دفع. أهم شي فحص الطلب قبل دفع المبلغ.')


def verified_order(db, scope, order_id):
    if not order_id:
        return None
    row = db.execute('''SELECT status,order_items,total_amount,phone,province,address FROM orders
        WHERE id=? AND store_id=? AND sender_id=?''', (order_id, scope.store, scope.sender)).fetchone()
    if not row or row[0] != 'new' or not all(str(v or '').strip() for v in row[3:6]):
        return None
    try:
        items = json.loads(row[1])
    except (TypeError, ValueError):
        return None
    if not isinstance(items, list) or not items or not all(isinstance(i, dict) and i.get('product_id') for i in items):
        return None
    task = db.execute("""SELECT payload FROM sales_v2_order_tasks
                         WHERE scope=? AND order_id=? AND kind='fulfillment'""", (scope.key, order_id)).fetchone()
    if task:
        try:
            payload = json.loads(task[0])
            if (payload['items'] != items or payload['total_amount'] != row[2]
                    or any(payload.get(field) != value for field, value in zip(('phone','province','address'), row[3:6]))):
                return None
        except (ValueError, TypeError, KeyError):
            return None
    return dict(items=items, total=row[2])


def only_color_missing(readiness):
    missing = readiness['missing_fields']
    return bool(missing and not readiness['conditions']
                and all(field.startswith('cart.') and field.endswith('.color') for field in missing))


def migrate_tasks(db):
    if db.in_transaction:
        raise Conflict('migration_requires_clean_transaction')
    db.executescript('''
        CREATE TABLE IF NOT EXISTS sales_v2_order_tasks (
            id INTEGER PRIMARY KEY, scope TEXT NOT NULL, order_id INTEGER NOT NULL,
            kind TEXT NOT NULL, payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'queued',
            UNIQUE(order_id,kind));
    ''')
    columns = {row[1] for row in db.execute('PRAGMA table_info(sales_v2_order_tasks)')}
    if 'provider_id' not in columns:
        db.execute('ALTER TABLE sales_v2_order_tasks ADD COLUMN provider_id TEXT')
    db.commit()


class Orders:
    def __init__(self, store, catalog_loader, delivery_fee, confirmation=CONFIRMATION, *, allow_write=None, on_booking=None):
        self.store, self.catalog_loader = store, catalog_loader
        self.delivery_fee, self.confirmation = delivery_fee, confirmation
        self.allow_write, self.on_booking = allow_write, on_booking

    def cancel(self,scope,key,version,event_id):
        from .contracts import ServiceRequired
        def handle(state):
            if self.allow_write and not self.allow_write(scope):
                raise Conflict('turn_superseded')
            from .intent import explicit_cancellation
            if state['control_mode']!='active':raise Conflict('human_control_active')
            latest=self.store.db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'",(scope.key,)).fetchone()[0]
            if latest!=event_id:raise Conflict('turn_superseded')
            source=self.store.evidence(scope,event_id)
            if source['actor']!='customer' or not explicit_cancellation(source['payload'].get('text','')):
                raise Conflict('explicit_cancel_required')
            order_id=state.get('order_id')
            row=self.store.db.execute('SELECT status FROM orders WHERE id=? AND sender_id=? AND store_id=?',
                                     (order_id,scope.sender,scope.store)).fetchone()
            if not row:raise ServiceRequired('order_cancellation_requires_lookup')
            if row[0]=='cancelled':return dict(order_id=order_id,cancelled=True)
            from .amendments import editable_task
            pending = editable_task(self.store.db, scope, order_id)
            held_for_color = row[0] == COLOR_REVIEW_STATUS
            if not held_for_color and (row[0]!='new' or not pending):
                raise ServiceRequired('order_cancellation_requires_fulfillment_review')
            if pending and pending[1]:
                self.store.db.execute("""UPDATE menger_deliveries SET status='cancelled'
                    WHERE order_id=? AND status='pending' AND attempts=0""",(order_id,))
            self.store.db.execute("UPDATE orders SET status='cancelled' WHERE id=?",(order_id,))
            variant_inventory.allocate(self.store.db, order_id, scope.store, (), ())
            self.store.db.execute("UPDATE sales_v2_order_tasks SET status='superseded' WHERE order_id=? AND status IN ('queued','prepared')",(order_id,))
            if held_for_color:
                self.store.db.execute("""UPDATE human_reviews SET status='reviewed'
                    WHERE sender_id=? AND store_id=? AND reason=? AND status='pending'""",
                    (scope.sender, scope.store, f'تدقيق لون القطعة للطلب {order_id}'))
            state.update(order_status='cancelled',purchase_event=None,conditions=[])
            return dict(order_id=order_id,cancelled=True)
        return self.store.apply(scope,key,version,dict(event_id=event_id,action='cancel_order'),handle)

    def selected_color(self, scope, event_id, oid):
        from .intent import direct_color
        from ..checkout import is_confirmation
        event = self.store.evidence(scope, event_id)
        text = event['payload']['text']
        if not is_confirmation(text):
            # «عيني اريد احمر وازرق»: the address before the answer is not part of it.
            text = re.sub(r'^\s*(?:(?:عيني|عيوني|حبيبتي|حبيبي|حياتي|خيتي|اختي|أختي|خوية|اخي|أخي)[\s،,]+)+', '', text)
            # «ازرق واحمر» alone: one of each, returned as «أزرق|أحمر»; complete_color checks the count.
            named = product_variants.requested(text)['colors']
            if len(named) > 1 and len(named) == len(set(named)) and re.fullmatch(
                    r'\s*(?:اريد\s+|واحد\w*\s+|وحد[هة]\s+|لون\s+)*\S+(?:\s*(?:[،,+/\n]|و)?\s*(?:و?واحد\w*\s+|و?وحد[هة]\s+)?\S+){%d}\s*'
                    % (len(named) - 1), text):
                return '|'.join(named)
            return direct_color(re.sub(r'\s+(?:كلهن|كلهم|للكل|الكل|كل\s*القطع|(?:لل|ال)(?:ثلاث|ثنين|اثنين|قطعتين)\w*)\s*$', '', text.strip()))
        # A bare yes only authorizes the single option actually sent in the immediately preceding turn.
        previous = self.store.db.execute("""SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted'
                                           ORDER BY id DESC LIMIT 1""", (scope.key,)).fetchone()
        if not previous:
            return ''
        offer = json.loads(previous[0]).get('held_color_offer') or {}
        prior = self.store.db.execute("""SELECT id FROM sales_v2_events WHERE scope=? AND kind='message'
                                        AND id<? ORDER BY id DESC LIMIT 1""", (scope.key, event_id)).fetchone()
        if prior and offer.get('turn') == prior[0] and offer.get('order_id') == oid:
            return offer['color']
        return ''

    def complete_color(self, scope, key, version, event_id, color):
        """Finalize the same held order only for a single, explicit, unambiguous choice."""
        from .contracts import ServiceRequired
        from .. import product_albums
        db = self.store.db

        def handle(state):
            oid = state['order_id']
            latest = db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'",
                                (scope.key,)).fetchone()[0]
            event = self.store.evidence(scope, event_id)
            if (event_id != latest or state['control_mode'] != 'active' or event['actor'] != 'customer'
                    or not color or self.selected_color(scope, event_id, oid) != color
                    or (self.allow_write and not self.allow_write(scope))):
                raise Conflict('turn_superseded')
            row = db.execute("""SELECT order_items,product_total,delivery_fee,total_amount,phone,province,address,
                                created_at,customer_name,notes FROM orders WHERE id=? AND sender_id=? AND store_id=?
                                AND status=?""", (oid, scope.sender, scope.store, COLOR_REVIEW_STATUS)).fetchone()
            if not row or db.execute('SELECT 1 FROM sales_v2_order_tasks WHERE order_id=?', (oid,)).fetchone():
                raise ServiceRequired('order_change_requires_lookup')
            catalog = self.catalog_loader(scope.store)
            cart = CartService(self.store, catalog)
            check = cart.readiness(scope)
            if not only_color_missing(check):
                raise ServiceRequired('order_change_requires_lookup')
            items = json.loads(row[0])
            missing = [i for i in items if not i.get('color') and catalog.get(i['product_id']).get('colors')]
            # One colour answers for every waiting piece of one model («ثلاثة ٨/١٠/١٢» → «الأحمر»).
            if (not missing or len({i['product_id'] for i in missing}) != 1
                    or len(check['missing_fields']) != len(missing)):
                raise ServiceRequired('order_change_requires_lookup')
            pairs = [(i, next((l for l in state['cart'] if l['line_id'] == i.get('line_id')), None)) for i in missing]
            if any(not line or line.get('color') or line['product_id'] != item['product_id'] for item, line in pairs):
                raise ServiceRequired('order_change_requires_lookup')
            quote = cart.quote(scope, self.delivery_fee(scope.store, row[5]))
            if (tuple(row[1:4]) != (quote['product_total'], quote['delivery_fee'], quote['total'])
                    or len(items) != len(quote['items']) or any(
                        any(item.get(k) != current.get(k) for k in ('product_id','line_id','quantity','unit_price','color'))
                        for item, current in zip(items, quote['items']))):
                raise ServiceRequired('quoted_price_changed_before_booking')
            wanted = color.split('|')
            if len(wanted) > 1 and not (len(pairs) == len(wanted) and all(item['quantity'] == 1 for item, _ in pairs)):
                # Two pieces kept as one line: give each named colour its own line at the same price.
                if len(pairs) != 1 or pairs[0][0]['quantity'] != len(wanted) or pairs[0][1]['quantity'] != len(wanted):
                    raise ServiceRequired('order_change_requires_lookup')
                item, line = pairs[0]
                pairs = [(item, line)] + [(dict(item, line_id=f"{item['line_id']}n{n}"), dict(line, line_id=f"{line['line_id']}n{n}"))
                                          for n in range(1, len(wanted))]
                at, spot = items.index(item), state['cart'].index(line)
                items[at:at + 1] = [new for new, _ in pairs]
                state['cart'][spot:spot + 1] = [new for _, new in pairs]
                for new_item, new_line in pairs:
                    new_item['quantity'] = new_line['quantity'] = 1
            for (item, line), chosen in zip(pairs, wanted if len(wanted) > 1 else wanted * len(pairs)):
                line['color'] = item['color'] = chosen
                if product_albums.stock_state(catalog.validate(line)) != 'available':
                    raise ServiceRequired('order_change_stock_changed')
            variant_inventory.allocate(db, oid, scope.store, items, catalog.products.values())
            notes = (row[9] or '').removeprefix(COLOR_REVIEW_STATUS).strip()
            db.execute("""UPDATE orders SET order_items=?,color=?,notes=?,status='new' WHERE id=? AND status=?""",
                       (encode(items), color if len(items)==1 else 'متعدد', notes, oid, COLOR_REVIEW_STATUS))
            booking = dict(id=oid, sender_id=scope.sender, store_id=scope.store, created_at=row[7], items=items,
                           product_total=row[1], delivery_fee=row[2], total_amount=row[3], phone=row[4],
                           province=row[5], address=row[6], customer_name=row[8], notes=notes, _booking_actor='ai')
            db.execute("""UPDATE human_reviews SET status='reviewed' WHERE sender_id=? AND store_id=?
                          AND reason=? AND status='pending'""",
                       (scope.sender, scope.store, f'تدقيق لون القطعة للطلب {oid}'))
            self.queue_booking(scope, booking, catalog)
            state['order_status'] = 'new'
            return dict(order_id=oid, total=row[3], held_for_color=False, catalog_revision=catalog.revision)
        return self.store.apply(scope, key, version, dict(action='complete_color', event_id=event_id, color=color), handle)

    def queue_booking(self, scope, booking, catalog, held=False):
        oid = booking['id']
        if not held:
            for kind, payload in [('confirmation', dict(text=self.confirmation)), ('fulfillment', booking)]:
                self.store.db.execute('''INSERT INTO sales_v2_order_tasks(scope,order_id,kind,payload)
                    VALUES(?,?,?,?)''', (scope.key, oid, kind, encode(payload)))
        if self.on_booking:
            self.on_booking(scope, booking, list(catalog.products.values()), held)
        if not held and verified_order(self.store.db, scope, oid) != dict(items=booking['items'], total=booking['total_amount']):
            raise Conflict('order_persistence_mismatch')

    def commit(self, scope, key, version, *, allow_color_hold=False):
        # All callbacks here must be local reads; no network and no commits.
        def handle(state):
            if state.get('order_id'):
                return dict(order_id=state['order_id'], already_booked=True)
            if self.allow_write and not self.allow_write(scope):
                raise Conflict('turn_superseded')
            catalog = self.catalog_loader(scope.store)
            cart = CartService(self.store, catalog)
            readiness = cart.readiness(scope)
            held_for_color = (allow_color_hold and state['control_mode']=='active' and only_color_missing(readiness))
            if not readiness['ready'] and not held_for_color:
                raise Conflict('checkout_not_ready:' + ','.join(readiness['missing_fields']))
            quote = cart.quote(scope, self.delivery_fee(scope.store, state['contact']['province']))
            if state.get('price_request') and not quote.get('request_satisfied'):
                from .contracts import ServiceRequired
                raise ServiceRequired('quoted_price_changed_before_booking')
            # When a numeric piece count is present, respect it across all lines.
            for pid in {line['product_id'] for line in state['cart']}:
                product = catalog.get(pid)
                quantity = product.get('stock_quantity') if not product.get('variant_stock') else None
                if quantity is not None and str(quantity).isdigit():
                    requested = sum(line['quantity'] for line in state['cart'] if line['product_id']==pid)
                    if requested > int(quantity):
                        raise Conflict('checkout_quantity_exceeds_stock')
            items = []
            for line in quote['items']:
                product = catalog.get(line['product_id'])
                from ..product_albums import stock_state
                if stock_state(product) != 'available':
                    if product.get('variant_stock'):
                        raise variant_inventory.StockError(product['product_id'], [],
                                                           variant_inventory.line_key(product, line), line['quantity'])
                    raise Conflict('checkout_stock_not_confirmed')
                item = dict(line, product_name=product.get('product_name', ''), quantity_unit='piece')
                system = line['size_system']
                if system == 'age':
                    # Do not silently turn month counts into clothing sizes.
                    item.update(size=f"{line['age_months']} شهر", size_type='age')
                elif system == 'weight':
                    item.update(size_type='weight', weight=line['weight_kg'])
                else:
                    item['size_type'] = 'none' if system == 'none' else 'size'
                item['order_name'] = product.get('order_name') or item['product_name']
                items.append(item)
            contact = state['contact']
            now = datetime.now(ZoneInfo('Asia/Baghdad')).isoformat()
            names = '، '.join(i['product_name'] for i in items)
            status = COLOR_REVIEW_STATUS if held_for_color else 'new'
            notes = '\n'.join(filter(None, (COLOR_REVIEW_STATUS if held_for_color else '', state.get('delivery_note'))))
            cursor = self.store.db.execute('''INSERT INTO orders
                (sender_id,store_id,customer_name,phone,province,address,product_id,product_name,
                 color,size,notes,status,order_items,created_at,product_total,delivery_fee,total_amount)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (scope.sender, scope.store, contact.get('customer_name', ''), contact['phone'],
                 contact['province'], contact['address'], ', '.join(i['product_id'] for i in items), names,
                 items[0].get('color', '') if len(items) == 1 else 'متعدد',
                 items[0].get('size', '') if len(items) == 1 else 'متعدد',
                 notes, status, encode(items), now,
                 quote['product_total'], quote['delivery_fee'], quote['total']))
            order_id = cursor.lastrowid
            variant_inventory.allocate(self.store.db, order_id, scope.store, items,
                                       catalog.products.values())
            booking = dict(id=order_id, sender_id=scope.sender, store_id=scope.store,
                           created_at=now, items=items, notes=notes, **contact,
                           product_total=quote['product_total'], delivery_fee=quote['delivery_fee'],
                           total_amount=quote['total'], _booking_actor='ai')
            # Durable tasks survive later state versions, unlike a disposable reply draft.
            if held_for_color:
                self.store.db.execute("""INSERT INTO human_reviews
                    (sender_id,store_id,message_text,reason,status,created_at)
                    VALUES(?,?,?,?,'pending',?)""",
                    (scope.sender, scope.store, 'الطلب محفوظ وبانتظار تحديد لون القطعة',
                     f'تدقيق لون القطعة للطلب {order_id}', now))
                state['order_status'] = status
            self.queue_booking(scope, booking, catalog, held_for_color)
            state['order_id'] = order_id
            return dict(order_id=order_id, total=quote['total'], catalog_revision=catalog.revision,
                        held_for_color=held_for_color)
        command = dict(action='commit_order', allow_color_hold=True) if allow_color_hold else dict(action='commit_order')
        return self.store.apply(scope, key, version, command, handle)
