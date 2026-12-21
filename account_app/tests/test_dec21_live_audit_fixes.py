"""Intensive live-replay regression tests reproducing all 7 real production bugs
found in the Dec 20-21 live traffic audit (1,728 messages, 107 reviews, 11 orders)."""
import sqlite3
import unittest
from unittest.mock import Mock

from account_app import variant_inventory, zernio
from account_app.sales_runtime import Store, copy_guard, live as sales_runtime_live
from account_app.sales_runtime.contracts import DecisionRejected, DecisionUnavailable
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.facts import requested_fields
from account_app.sales_runtime.store import Scope


def _make_db():
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.execute('''CREATE TABLE orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, customer_name TEXT, phone TEXT,
        province TEXT, address TEXT, product_id TEXT, product_name TEXT, color TEXT, size TEXT,
        notes TEXT, status TEXT DEFAULT 'new', order_items TEXT, created_at TEXT, store_id TEXT,
        product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER, is_paid INTEGER DEFAULT 0
    )''')
    db.execute('''CREATE TABLE human_reviews (
        id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT, message_text TEXT,
        image_url TEXT, candidates_json TEXT, reason TEXT, status TEXT, admin_reply TEXT,
        created_at TEXT, replied_at TEXT
    )''')
    db.execute('''CREATE TABLE customers (
        sender_id TEXT, store_id TEXT, name TEXT, gender TEXT, phone TEXT, province TEXT,
        address TEXT, lead_score INTEGER, lead_stage TEXT, page_id TEXT DEFAULT '',
        platform TEXT DEFAULT 'facebook'
    )''')
    db.execute('''CREATE TABLE sales_tactics (
        id INTEGER PRIMARY KEY AUTOINCREMENT, store_id TEXT, situation TEXT, tactic TEXT,
        example TEXT, active INTEGER DEFAULT 1, priority INTEGER DEFAULT 0
    )''')
    variant_inventory.init(db)
    zernio.init_db(db)
    sales_runtime_live.init_db(db)
    Store(db).migrate()
    db.commit()
    return db


def _baraah_live_catalog():
    return [
        dict(
            product_id='P041', store_id='baraah-kids', product_name='قمصلة z',
            product_type='outerwear', category='outerwear', audience='boys',
            price='18000', colors='أخضر', sizes='من 4 إلى 9 سنوات',
            size_system='age', age_min_months=48, age_max_months=108,
            fabric='تركي مبطن فرو', stock='متوفر', status='active', ad_ids=['AD_P041'],
            image_url='https://cdn.test/P041.jpg',
        ),
        dict(
            product_id='P026', store_id='baraah-kids', product_name='قمصلة جوزي',
            product_type='outerwear', category='outerwear', audience='boys',
            price='12000', colors='بني', sizes='من 6 إلى 7 سنوات',
            size_system='age', age_min_months=72, age_max_months=84,
            fabric='تركي مبطن فرو', stock='متوفر', status='active', ad_ids=['AD_P026'],
            image_url='https://cdn.test/P026.jpg',
        ),
        dict(
            product_id='P042', store_id='baraah-kids', product_name='تراك قديفة',
            product_type='tracksuits', category='tracksuits', audience='boys',
            price='12000', colors='رصاصي، نيلي', sizes='من 8 إلى 14 سنة',
            size_system='age', age_min_months=96, age_max_months=168,
            fabric='قديفة شتوي', stock='متوفر', status='active',
            image_url='https://cdn.test/P042.jpg',
        ),
    ]


def _photos_for(product, colors=(), *, include_unavailable=False):
    if not product or not product.get('image_url'):
        return []
    return [dict(type='image', url=product['image_url'], product_id=product['product_id'], color=colors[0] if colors else '')]


def _policies(_sid):
    return {
        'delivery_fee': {'بغداد': 5000, 'بابل': 5000, 'واسط': 5000, 'كربلاء': 5000, 'البصرة': 5000},
        'delivery_time': '24 ساعة إلى يومين',
        'payment': 'الدفع عند الاستلام',
        'inspection_policy': 'الفحص متاح بحضور المندوب قبل الدفع',
        'shop_address': 'متجرنا إلكتروني أونلاين فقط والتوصيل لكل محافظات العراق',
    }


def _drain(store, scope):
    parts = []
    while True:
        part = store.claim_reply(scope)
        if not part:
            break
        store.settle_reply(scope, part['id'], 'accepted', f"ext-{part['id']}")
        parts.append(part['payload'])
    return parts


class Dec21LiveAuditFixesTests(unittest.TestCase):
    def setUp(self):
        self.db = _make_db()
        self.store = Store(self.db)

    def tearDown(self):
        self.db.close()

    def _entry(self, products, decide, writer=None, backup=None):
        return Entrypoint(
            self.db,
            lambda _sid: [dict(p) for p in products],
            lambda _s, _p: 5000,
            decide,
            writer=writer,
            backup=backup,
            policy_loader=_policies,
            product_photos=_photos_for,
        )

    # Live Bug #1 (rev#18837): "عمر5\nسنه" then "واسط\nقرب\nتقاطع\nالصويره\n077...\nتحياتي" -> MUST BOOK even if backup returns broken changes!
    def test_01_live_bug_18837_wasit_contact_after_age_books_instead_of_backup_plan_invalid(self):
        products = _baraah_live_catalog()
        # Turn 1: customer sends age "عمر5\nسنه" -> Turn 2: primary fails + backup returns invalid changes (like rev#18837!)
        decide = Mock(side_effect=[
            dict(intent='continue'),
            DecisionRejected('invalid_json'),
        ])
        decide.with_advice = Mock(return_value=dict(intent='continue', changes=[]))
        backup = Mock()
        backup.advise.return_value = dict(
            reason='bad', guidance='test',
            changes=[dict(new_line=True, values=dict(product_id='P041', size='5 سنوات'))],  # triggers typed_measurement_requires_own_field!
        )
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer, backup=backup)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'live_18837')

        r1 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_18837', message_id='m1',
            text='عمر5\nسنه', ad={'ad_id': 'AD_P041'},
        )
        self.assertEqual('continue', r1['action'])
        _drain(self.store, scope)

        r2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_18837', message_id='m2',
            text='واسط\nقرب\nتقاطع\nالصويره\n07701234567\nتحياتي',
        )
        self.assertEqual('booked', r2['action'], f'Lost confirmed order on rev#18837! r2={r2}')
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])
        st = self.store.snapshot(scope)['data']
        self.assertEqual(60, st['cart'][0].get('age_months'))
        self.assertEqual('واسط', st['contact'].get('province'))

    # Live Bug #2 (rev#18839): Post-booking upsell reply "تمام عيني\nهذا اللون الي بالصورة" must NOT crash!
    def test_02_live_bug_18839_upsell_this_color_in_photo_never_crashes_booked_cart(self):
        products = _baraah_live_catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'live_18839')

        # Seed booked Order #2096 + accepted post-booking upsell for P042
        import json as _json
        order_items_2096 = _json.dumps([{'product_id': 'P041', 'product_name': 'قمصلة z', 'color': 'أخضر', 'size': '9 سنوات', 'quantity': 1, 'unit_price': 18000}])
        self.db.execute(
            "INSERT INTO orders(id, sender_id, store_id, phone, province, address, product_id, product_name, color, size, status, order_items, product_total, delivery_fee, total_amount) "
            "VALUES(2096, 'live_18839', 'baraah-kids', '07752747040', 'بغداد', 'بغداد الأعظمية قرب مستشفى دجلة', 'P041', 'قمصلة z', 'أخضر', '9 سنوات', 'new', ?, 18000, 5000, 23000)",
            (order_items_2096,),
        )
        self.db.commit()
        self.store.apply(
            scope, 'seed-booked', 0, {},
            lambda st: st.update(
                order_id=2096, order_status='new', focus_product_id='P041',
                cart=[dict(line_id='L1', product_id='P041', quantity=1, color='أخضر', age_months=108, size_system='age')],
            ) or {},
        )
        ver = self.store.snapshot(scope)['version']
        self.store.enqueue_reply(scope, 'upsell-p042', ver, [dict(
            type='text',
            text='شوفي وياج تراك متوفر لنفس القياس بلون (رصاصي، نيلي) بـ12 ألف تحبين أضيفه؟',
            post_booking_upsell=dict(order_id=2096, product_id='P042', price_iqd=12000, selected_size='9 سنوات'),
        )])
        _drain(self.store, scope)

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_18839', message_id='m_upsell_yes',
            text='تمام عيني\nهذا اللون الي بالصورة',
        )
        self.assertEqual('continue', res['action'], f'Crashed on booked_cart_requires_order_change_service! {res}')
        self.assertNotEqual('booked_cart_requires_order_change_service', res.get('reason'))
        parts = _drain(self.store, scope)
        self.assertTrue(parts, 'Expected upsell follow-up reply')

    # Live Bug #3 (275601ad...): Polite gift decline "والله اني ماعندي أطفال زغار..القمصلة رايدتها هدية" closes upsell cleanly!
    def test_03_live_bug_polite_gift_decline_closes_upsell_without_pushing_colors(self):
        products = _baraah_live_catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'live_gift_decline')

        import json as _json
        order_items_2093 = _json.dumps([{'product_id': 'P041', 'product_name': 'قمصلة z', 'color': 'أخضر', 'size': '9 سنوات', 'quantity': 1, 'unit_price': 18000}])
        self.db.execute(
            "INSERT INTO orders(id, sender_id, store_id, phone, province, address, product_id, product_name, color, size, status, order_items, product_total, delivery_fee, total_amount) "
            "VALUES(2093, 'live_gift_decline', 'baraah-kids', '07701112233', 'الأنبار', 'فلوجة الجغيفي الثانية', 'P041', 'قمصلة z', 'أخضر', '9 سنوات', 'new', ?, 18000, 5000, 23000)",
            (order_items_2093,),
        )
        self.db.commit()
        self.store.apply(
            scope, 'seed-booked', 0, {},
            lambda st: st.update(
                order_id=2093, order_status='new', focus_product_id='P041',
                cart=[dict(line_id='L1', product_id='P041', quantity=1, color='أخضر', age_months=108, size_system='age')],
            ) or {},
        )
        ver = self.store.snapshot(scope)['version']
        self.store.enqueue_reply(scope, 'upsell-p042', ver, [dict(
            type='text',
            text='شوفي وياج تراك متوفر لنفس القياس بلون (رصاصي، نيلي) بـ12 ألف تحبين أضيفه؟',
            post_booking_upsell=dict(order_id=2093, product_id='P042', price_iqd=12000, selected_size='9 سنوات'),
        )])
        _drain(self.store, scope)

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_gift_decline', message_id='m_decline',
            text='والله اني ماعندي أطفال زغار..القمصلة رايدتها هدية',
        )
        self.assertEqual('continue', res['action'])
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertNotIn('يا لون تختارين', reply, f'Pushed upsell color after polite gift decline! {reply}')

    # Live Bug #4 (rev#18828): Unavailable color "حبيبي ماريد الجوزي اريد النيلي قياس 6او 7" + block "أفرزها" / "صار معتمد للطلب"
    def test_04_live_bug_18828_unavailable_color_recovers_cleanly_and_blocks_farz(self):
        for bad in ('حتى أفرزها باسمك بأقرب وجبة', 'الجوزي صار معتمد للطلب'):
            with self.assertRaises(ValueError):
                copy_guard.validate_fulfillment([dict(type='text', text=bad)], {'order_saved': False})

        products = _baraah_live_catalog()
        decide = Mock(return_value=dict(intent='continue', changes=[dict(values=dict(product_id='P026', color='نيلي'))]))
        writer = Mock(side_effect=DecisionUnavailable('writer_failed'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'live_18828')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_18828', message_id='m1',
            text='حبيبي ماريد الجوزي اريد النيلي قياس 6او 7',
            ad={'ad_id': 'AD_P026'},
        )
        self.assertEqual('continue', res['action'], f'Crashed on unavailable color! {res}')
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertIn('نيلي', reply)
        self.assertRegex(reply, r'مخلص|ما متوفر')

    # Live Bug #5 (Order #2089): "واصل بابل 18\nصحيح" -> MUST answer 18k + 5k = 23k (NEVER delivery fee alone!)
    def test_05_live_bug_order2089_wasel_babil_18_shows_full_23k_total(self):
        products = _baraah_live_catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'live_2089')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_2089', message_id='m1',
            text='واصل بابل 18\nصحيح',
            ad={'ad_id': 'AD_P041'},
        )
        self.assertEqual('continue', res['action'])
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertIn('18 ألف', reply, reply)
        self.assertIn('5 آلاف', reply, reply)
        self.assertIn('23 ألف', reply, f'Failed to show 23k total on واصل بابل 18! {reply}')

    # Live Bug #6 (rev#18831): Unmatched 1-year boys' age query recovers honestly instead of crashing!
    def test_06_live_bug_18831_unmatched_1yr_boys_query_never_crashes(self):
        products = _baraah_live_catalog()  # min age across catalog is 4 years (48m)
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('writer_failed'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'live_18831')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_18831', message_id='m1',
            text='اريد عمر سنه ولادي\nتصير صغيره',
        )
        self.assertEqual('continue', res['action'], f'Crashed on 1yr query! {res}')
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertTrue(reply.strip(), 'Empty reply on 1yr query!')

    # Live Bug #7 (02318360...): "العنوان رجاءا حتى أتمكن من زيارتكم" -> shop_address (while bare "العنوان" is NOT)
    def test_07_live_bug_visit_address_question_triggers_shop_address_without_breaking_checkout_cue(self):
        self.assertIn('shop_address', requested_fields('العنوان رجاءا حتى أتمكن من زيارتكم'))
        self.assertNotIn('shop_address', requested_fields('العنوان'))

        products = _baraah_live_catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'live_visit_addr')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='live_visit_addr', message_id='m1',
            text='العنوان رجاءا حتى أتمكن من زيارتكم',
            ad={'ad_id': 'AD_P041'},
        )
        self.assertEqual('continue', res['action'])
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertIn('أونلاين', reply, reply)


if __name__ == '__main__':
    unittest.main()
