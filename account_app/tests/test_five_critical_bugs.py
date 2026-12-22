"""Strict, zero-false-positive regression tests for the 5 critical live/audit bugs.

Bug A (Conv #6): Negative category exclusion ('غير القماصل') must NEVER send jackets,
    and switching to a newly picked alternative (16k girls' item) must NEVER bleed
    the previous product's price (12k).
Bug B (Conv #10): All-in-one booking message (product + color + size/age + phone + address)
    must capture size/age and book immediately without re-asking for size.
Bug C (Conv #3): Asking for 2-piece price with delivery ('سعر قطعتين مع التوصيل') must
    return product price + delivery fee + exact total — NEVER delivery fee alone.
Bug D (Conv #17): Conditional same-day booking ('بشرط التوصيل اليوم') must ALWAYS send an
    honest 24h-2d reply asking if that suits the customer — NEVER go silent — while keeping
    auto-booking blocked until confirmed.
Bug E (Outage Simulation): Transient fallback must fire on production partial(ai_transport.post),
    and complete provider outages across realistic turns must recover deterministically
    instead of collapsing into service_failure.
"""
import functools
import json
import re
import sqlite3
import unittest
from unittest.mock import Mock

from account_app import ai_transport, catalog_profile, sales_intelligence, variant_inventory, zernio
from account_app.sales_runtime import Store, live as sales_runtime_live
from account_app.sales_runtime.contracts import DecisionUnavailable
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.facts import alternatives as fact_alternatives
from account_app.sales_runtime.gateway import DecisionGateway, _post_with_transient_fallback, _transient_fallback_model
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


def _kids_catalog():
    return [
        dict(
            product_id='P_J1', store_id='baraah-kids', product_name='قمصلة ولادي مبطن فرو',
            product_type='outerwear', category='outerwear', audience='boys',
            price='12000', colors='أسود، نيلي', sizes='من 2 إلى 8 سنوات',
            size_system='age', age_min_months=24, age_max_months=96,
            stock='متوفر', status='active', ad_ids=['AD_J1'],
            image_url='https://cdn.test/P_J1.jpg',
        ),
        dict(
            product_id='P_J2', store_id='baraah-kids', product_name='قمصلة شتوي أطفال',
            product_type='outerwear', category='outerwear', audience='children',
            price='14000', colors='زيتوني، بيجي', sizes='من 2 إلى 8 سنوات',
            size_system='age', age_min_months=24, age_max_months=96,
            stock='متوفر', status='active',
            image_url='https://cdn.test/P_J2.jpg',
        ),
        dict(
            product_id='P_G1', store_id='baraah-kids', product_name='تراك بناتي قطن شتوي',
            product_type='tracksuits', category='tracksuits', audience='girls',
            price='16000', colors='وردي، بنفسجي', sizes='من 3 إلى 8 سنوات',
            size_system='age', age_min_months=36, age_max_months=96,
            stock='متوفر', status='active', ad_ids=['AD_G1'],
            image_url='https://cdn.test/P_G1.jpg',
        ),
        dict(
            product_id='P_B1', store_id='baraah-kids', product_name='تراك ولادي شتوي',
            product_type='tracksuits', category='tracksuits', audience='boys',
            price='15000', colors='رمادي، كحلي', sizes='من 3 إلى 8 سنوات',
            size_system='age', age_min_months=36, age_max_months=96,
            stock='متوفر', status='active',
            image_url='https://cdn.test/P_B1.jpg',
        ),
        dict(
            product_id='P_D1', store_id='baraah-kids', product_name='فستان بناتي كروهات',
            product_type='dresses', category='dresses', audience='girls',
            price='18000', colors='أحمر، بيجي', sizes='من 2 إلى 7 سنوات',
            size_system='age', age_min_months=24, age_max_months=84,
            stock='متوفر', status='active',
            image_url='https://cdn.test/P_D1.jpg',
        ),
    ]


def _adult_catalog():
    return [
        dict(
            product_id='A1', store_id='khuyoot', product_name='سوت نسائي قديفة',
            product_type='sets', category='sets', audience='women',
            price='15000', colors='أسود، ماروني، نيلي', sizes='40, 42, 44, 46, 48',
            size_system='clothing', fabric='قديفة ثقيل',
            stock='متوفر', status='active', ad_ids=['AD_A1'],
            image_url='https://cdn.test/A1.jpg',
        ),
        dict(
            product_id='A2', store_id='khuyoot', product_name='كيلوت نسائي كتان',
            product_type='trousers', category='trousers', audience='women',
            price='15000', offer='قطعتين بـ25000', colors='أسود، بيجي',
            sizes='M, L, XL, XXL', size_system='clothing', fabric='كتان بارد',
            stock='متوفر', status='active', ad_ids=['AD_A2'],
            image_url='https://cdn.test/A2.jpg',
        ),
    ]


def _photos_for(product, colors=()):
    url = product.get('image_url')
    if not url:
        return []
    return [dict(type='image', url=url, product_id=product['product_id'], color=colors[0] if colors else '')]


def _policies(store_id):
    return {
        'delivery_fee': {'بغداد': 5000, 'البصرة': 5000, 'أربيل': 5000, 'كركوك': 5000, 'النجف': 5000},
        'delivery_time': '24 ساعة إلى يومين',
        'payment': 'الدفع عند الاستلام',
        'inspection_policy': 'تقدرين تفحصين القطعة كدام المندوب قبل الدفع',
    }


def _drain_outbox(store, scope):
    """Accept all pending outbox parts and return them in delivery order."""
    parts = []
    while True:
        part = store.claim_reply(scope)
        if not part:
            break
        store.settle_reply(scope, part['id'], 'accepted', f"ext-{part['id']}")
        parts.append(part['payload'])
    return parts


class FiveCriticalBugsTests(unittest.TestCase):
    def setUp(self):
        self.db = _make_db()
        self.store = Store(self.db)

    def tearDown(self):
        self.db.close()

    def _make_entry(self, products, decide, writer=None, backup=None, *, store_id='baraah-kids'):
        return Entrypoint(
            self.db,
            lambda sid: [dict(p) for p in products],
            lambda s, p: 5000,
            decide,
            writer=writer,
            backup=backup,
            policy_loader=_policies,
            product_photos=_photos_for,
        )

    # ------------------------------------------------------------------
    # BUG A (Conv #6): Negative category exclusion + no price bleed
    # ------------------------------------------------------------------
    def test_bug_a_negative_category_exclusion_never_sends_jackets_and_never_bleeds_old_price(self):
        # Unit checks on catalog_profile, facts.alternatives, and sales_intelligence
        self.assertEqual(['outerwear'], catalog_profile.excluded_types('أريد غير القماصل'))
        self.assertEqual([], catalog_profile.query_types('أريد غير القماصل'))

        products = _kids_catalog()
        # Simulate LLM that returns simple continue plans; server deterministic logic must handle
        # negative exclusion, presentation switching, and exact 16k pricing!
        decide = Mock(return_value=dict(intent='continue'))
        # Force deterministic wording via writer outage so exact verified amounts are rendered!
        writer = Mock(side_effect=DecisionUnavailable('writer_down'))
        entry = self._make_entry(products, decide, writer=writer, store_id='baraah-kids')
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust_conv6')

        # Turn 1: Customer starts on 12k jacket P_J1 and puts an unconfirmed draft line in cart
        res1 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust_conv6', message_id='m1',
            text='شكد سعرها؟', ad={'ad_id': 'AD_J1'},
        )
        self.assertEqual('continue', res1['action'])
        parts1 = _drain_outbox(self.store, scope)
        self.assertTrue(any('12 ألف' in p.get('text', '') for p in parts1), parts1)

        # Put P_J1 (12k) into cart as an unconfirmed draft to test the hardest price-bleed scenario
        snap = self.store.snapshot(scope)
        self.store.apply(
            scope, 'seed-draft-jacket', snap['version'], {},
            lambda st: st['cart'].append(dict(line_id='L1', product_id='P_J1', quantity=1, color='أسود', size_system='age')) or {},
        )

        # Verify sales_intelligence.relevant & facts.alternatives NEVER return outerwear for 'غير القماصل'
        from account_app.sales_runtime.cart import Catalog
        cat = Catalog('baraah-kids', [dict(p) for p in products])
        alt_res = fact_alternatives(cat, 'P_J1', 'أريد غير القماصل', requested=True)
        for m in alt_res['matches']:
            self.assertNotIn(m['product_id'], {'P_J1', 'P_J2'}, f"Jacket leaked in facts.alternatives: {m}")
        rel_res = sales_intelligence.relevant(
            self.db, cat, self.store.snapshot(scope)['data'], 'P_J1', 'أريد غير القماصل', requested=True,
        )
        for m in rel_res['matches']:
            self.assertNotIn(m['product_id'], {'P_J1', 'P_J2'}, f"Jacket leaked in sales_intelligence: {m}")

        # Turn 2: Customer says "أريد غير القماصل"
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust_conv6', message_id='m2',
            text='أريد غير القماصل',
        )
        self.assertEqual('continue', res2['action'])
        parts2 = _drain_outbox(self.store, scope)
        sent_image_pids = [p.get('product_id') for p in parts2 if p.get('type') == 'image']
        self.assertTrue(sent_image_pids, f'Expected non-jacket alternative photos, got: {parts2}')
        self.assertFalse(set(sent_image_pids) & {'P_J1', 'P_J2'}, f'BUG A: Jackets sent for غير القماصل! {sent_image_pids}')
        self.assertIn('P_G1', sent_image_pids, f'Expected 16k girls tracksuit in alternatives: {sent_image_pids}')
        # Rejected jacket must be cleared from cart
        self.assertEqual([], self.store.snapshot(scope)['data']['cart'])

        # Turn 3: Customer picks the 16k girls' item and asks total with delivery
        res3 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust_conv6', message_id='m3',
            text='أريد التراك البناتي بـ16 ألف، شكد يصير ويا التوصيل لبغداد؟',
        )
        self.assertEqual('continue', res3['action'])
        parts3 = _drain_outbox(self.store, scope)
        reply3 = ' '.join(p.get('text', '') for p in parts3 if p.get('type') == 'text')
        self.assertEqual('P_G1', self.store.snapshot(scope)['data'].get('focus_product_id'))
        self.assertIn('16 ألف', reply3, f'Expected 16k price for P_G1, got: {reply3}')
        self.assertIn('21 ألف', reply3, f'Expected 21k total (16k + 5k), got: {reply3}')
        self.assertNotIn('12 ألف', reply3, f'BUG A PRICE BLEED: Old 12k jacket price bled into reply! {reply3}')
        self.assertNotIn('17 ألف', reply3, f'BUG A PRICE BLEED: Old 17k total bled into reply! {reply3}')

    def test_bug_a_stale_12k_cart_replaced_when_picking_16k_alternative(self):
        """Even if the old 12k item was NOT excluded by category, picking a 16k presented alternative
        replaces the unconfirmed single-item draft instead of bleeding 12k into the new quote."""
        products = _kids_catalog()
        # Make P_J1 a boys' tracksuit at 12k (same family) to test pure presentation-switch cart replacement
        products[0].update(product_name='تراك ولادي قديم', product_type='tracksuits', category='tracksuits')
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('writer_down'))
        entry = self._make_entry(products, decide, writer=writer, store_id='baraah-kids')
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust_conv6_b')

        # Seed unconfirmed draft cart with 12k item + prior bot message offering P_G1 (16k) and P_D1 (18k)
        self.store.apply(
            scope, 'seed-unconfirmed', 0, {},
            lambda st: st.update(
                focus_product_id='P_J1',
                cart=[dict(line_id='L1', product_id='P_J1', quantity=1, color='أسود', size_system='age')],
            ) or {},
        )
        ver = self.store.snapshot(scope)['version']
        self.store.enqueue_reply(scope, 'offer-alts', ver, [dict(
            type='text',
            text='هاي الموديلات المتوفرة: تراك بناتي قطن شتوي (16 ألف)، فستان بناتي كروهات (18 ألف) 🌷 يا موديل عجبج أكثر؟',
            question_field='product',
            offered_match_ids=['P_G1', 'P_D1'],
        )])
        _drain_outbox(self.store, scope)

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust_conv6_b', message_id='m_pick',
            text='أريد البناتي بـ16 ألف شكد ويا التوصيل لبغداد؟',
        )
        self.assertEqual('continue', res['action'])
        parts = _drain_outbox(self.store, scope)
        reply = ' '.join(p.get('text', '') for p in parts if p.get('type') == 'text')
        self.assertEqual('P_G1', self.store.snapshot(scope)['data'].get('focus_product_id'))
        self.assertIn('16 ألف', reply, reply)
        self.assertIn('21 ألف', reply, reply)
        self.assertNotIn('12 ألف', reply, reply)

    # ------------------------------------------------------------------
    # BUG B (Conv #10): All-in-one booking message must NOT re-ask size
    # ------------------------------------------------------------------
    def test_bug_b_all_in_one_clothing_booking_never_reasks_size(self):
        products = _adult_catalog()
        # Simulate a lazy/forgetful decision LLM that returns continue with EMPTY changes
        decide = Mock(return_value=dict(intent='continue', changes=[]))
        writer = Mock(return_value=[dict(type='text', text='تم تثبيت طلبج عيوني 🌷')])
        entry = self._make_entry(products, decide, writer=writer, store_id='khuyoot')
        scope = Scope('khuyoot', 'zernio', 'acc1', 'cust_conv10_adult')

        res = entry.receive(
            store_id='khuyoot', channel='zernio', account_id='acc1',
            sender_id='cust_conv10_adult', message_id='m1',
            text='أريد السوت النسائي اللون الأسود قياس 42\nبغداد المنصور شارع 14\n07701234567',
            ad={'ad_id': 'AD_A1'},
        )
        parts = _drain_outbox(self.store, scope)
        reply = ' '.join(p.get('text', '') for p in parts if p.get('type') == 'text')
        state = self.store.snapshot(scope)['data']
        self.assertEqual('booked', res['action'], f'BUG B: All-in-one booking failed to book! res={res} state={state} reply={reply}')
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])
        self.assertEqual('42', state['cart'][0].get('size'))
        self.assertEqual('أسود', state['cart'][0].get('color'))
        self.assertFalse(re.search(r'شنو\s+القياس|شكد\s+قياس|يا\s+قياس', reply), f'BUG B: Re-asked size! {reply}')

    def test_bug_b_all_in_one_kids_age_booking_never_reasks_size(self):
        products = _kids_catalog()
        decide = Mock(return_value=dict(intent='continue', changes=[]))
        writer = Mock(return_value=[dict(type='text', text='تم تثبيت طلبج عيوني 🌷')])
        entry = self._make_entry(products, decide, writer=writer, store_id='baraah-kids')
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust_conv10_kids')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust_conv10_kids', message_id='m1',
            text='أريد التراك البناتي الوردي عمر 5 سنوات\nبغداد الكرادة داخل\n07709988776',
            ad={'ad_id': 'AD_G1'},
        )
        parts = _drain_outbox(self.store, scope)
        reply = ' '.join(p.get('text', '') for p in parts if p.get('type') == 'text')
        state = self.store.snapshot(scope)['data']
        self.assertEqual('booked', res['action'], f'BUG B (kids): Failed to book! res={res} state={state} reply={reply}')
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])
        self.assertEqual(60, state['cart'][0].get('age_months'))
        self.assertEqual('وردي', state['cart'][0].get('color'))
        self.assertFalse(re.search(r'شكد\s+عمر|شنو\s+القياس', reply), f'BUG B (kids): Re-asked age/size! {reply}')

    # ------------------------------------------------------------------
    # BUG C (Conv #3): Two-piece price with delivery NEVER delivery-only
    # ------------------------------------------------------------------
    def test_bug_c_two_piece_price_with_delivery_shows_subtotal_fee_and_total(self):
        products = _adult_catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('writer_down'))
        entry = self._make_entry(products, decide, writer=writer, store_id='khuyoot')

        # Variant 1: Empty cart, standard 15k product -> 2 pieces = 30k + 5k delivery = 35k
        scope1 = Scope('khuyoot', 'zernio', 'acc1', 'cust_conv3_v1')
        res1 = entry.receive(
            store_id='khuyoot', channel='zernio', account_id='acc1',
            sender_id='cust_conv3_v1', message_id='m1',
            text='شكد سعر قطعتين مع التوصيل لبغداد؟',
            ad={'ad_id': 'AD_A1'},
        )
        self.assertEqual('continue', res1['action'])
        reply1 = ' '.join(p.get('text', '') for p in _drain_outbox(self.store, scope1) if p.get('type') == 'text')
        self.assertIn('30 ألف', reply1, f'BUG C (v1): Missing 2-piece subtotal! {reply1}')
        self.assertIn('5 آلاف', reply1, f'BUG C (v1): Missing delivery fee! {reply1}')
        self.assertIn('35 ألف', reply1, f'BUG C (v1): Missing total with delivery! {reply1}')

        # Variant 2: 1 piece ALREADY in cart (quote_turn=True, different_quantity=True)
        scope2 = Scope('khuyoot', 'zernio', 'acc1', 'cust_conv3_v2')
        self.store.apply(
            scope2, 'seed-1pc-cart', 0, {},
            lambda st: st.update(
                focus_product_id='A1',
                cart=[dict(line_id='L1', product_id='A1', quantity=1, color='أسود', size='42', size_system='clothing')],
                quote_province='بغداد',
            ) or {},
        )
        res2 = entry.receive(
            store_id='khuyoot', channel='zernio', account_id='acc1',
            sender_id='cust_conv3_v2', message_id='m2',
            text='وسعر قطعتين مع التوصيل شكد؟',
        )
        self.assertEqual('continue', res2['action'])
        reply2 = ' '.join(p.get('text', '') for p in _drain_outbox(self.store, scope2) if p.get('type') == 'text')
        self.assertIn('30 ألف', reply2, f'BUG C (v2): Missing 2-piece subtotal when 1pc in cart! {reply2}')
        self.assertIn('35 ألف', reply2, f'BUG C (v2): Missing 2-piece total when 1pc in cart! {reply2}')

        # Variant 3: Product WITH 2-piece bundle offer (25k for 2 pieces + 5k delivery = 30k)
        scope3 = Scope('khuyoot', 'zernio', 'acc1', 'cust_conv3_v3')
        res3 = entry.receive(
            store_id='khuyoot', channel='zernio', account_id='acc1',
            sender_id='cust_conv3_v3', message_id='m3',
            text='شكد سعر قطعتين مع التوصيل لبغداد؟',
            ad={'ad_id': 'AD_A2'},
        )
        self.assertEqual('continue', res3['action'])
        reply3 = ' '.join(p.get('text', '') for p in _drain_outbox(self.store, scope3) if p.get('type') == 'text')
        self.assertIn('25 ألف', reply3, f'BUG C (v3 offer): Missing 2-piece offer subtotal! {reply3}')
        self.assertIn('5 آلاف', reply3, f'BUG C (v3 offer): Missing delivery fee! {reply3}')
        self.assertIn('30 ألف', reply3, f'BUG C (v3 offer): Missing 2-piece offer total! {reply3}')

    # ------------------------------------------------------------------
    # BUG D (Conv #17): Conditional same-day booking NEVER goes silent
    # ------------------------------------------------------------------
    def test_bug_d_conditional_same_day_booking_replies_honestly_and_blocks_autobooking(self):
        products = _adult_catalog()
        # Even under complete writer outage, Conv #17 MUST reply honestly (NEVER silent / service_failure)!
        decide = Mock(side_effect=DecisionUnavailable('primary_503'))
        writer = Mock(side_effect=DecisionUnavailable('writer_503'))
        entry = self._make_entry(products, decide, writer=writer, store_id='khuyoot')
        scope = Scope('khuyoot', 'zernio', 'acc1', 'cust_conv17')

        res = entry.receive(
            store_id='khuyoot', channel='zernio', account_id='acc1',
            sender_id='cust_conv17', message_id='m1',
            text='أريد أحجزه أسود قياس 42 بغداد المنصور 07701234567 بس بشرط التوصيل اليوم',
            ad={'ad_id': 'AD_A1'},
        )
        self.assertEqual('continue', res['action'], f'BUG D: Expected continue with honest reply, got: {res}')
        self.assertEqual('queued', res['reply']['action'], f'BUG D: Reply was not queued! {res}')
        parts = _drain_outbox(self.store, scope)
        reply = ' '.join(p.get('text', '') for p in parts if p.get('type') == 'text')
        self.assertTrue(reply.strip(), 'BUG D: Silent / empty reply on conditional same-day booking!')
        self.assertRegex(reply, r'24\s*ساعة|يومين|نفس\s+اليوم', f'BUG D: Did not explain real delivery window! {reply}')
        self.assertIn('؟', reply, f'BUG D: Did not ask if the 24h-2d window suits customer! {reply}')
        # Must NOT auto-book while same-day condition is unresolved
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

        # Hour-specific hard deadline ("اريده باجر الصبح ضروري") must STILL route to human handoff
        scope_hard = Scope('khuyoot', 'zernio', 'acc1', 'cust_conv17_hard')
        decide_ok = Mock(return_value=dict(intent='conditional'))
        entry_hard = self._make_entry(products, decide_ok, writer=writer, store_id='khuyoot')
        res_hard = entry_hard.receive(
            store_id='khuyoot', channel='zernio', account_id='acc1',
            sender_id='cust_conv17_hard', message_id='m_hard',
            text='أريده باجر الصبح ضروري',
            ad={'ad_id': 'AD_A1'},
        )
        self.assertEqual('delivery_deadline', res_hard.get('reason'))
        self.assertTrue(res_hard.get('review_id'))
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    # ------------------------------------------------------------------
    # BUG E: Transient fallback on production ai_transport.post + outage survival
    # ------------------------------------------------------------------
    def test_bug_e_transient_fallback_works_with_production_partial_ai_transport_post(self):
        fake_503 = Mock(status_code=503, text='Service Unavailable')
        fake_200 = Mock(status_code=200, json=lambda: {'choices': [{'message': {'content': '{}'}}]})
        calls = []

        def fake_post(url, **kwargs):
            calls.append(kwargs['json']['model'])
            return fake_503 if len(calls) == 1 else fake_200

        # Simulate production wiring: functools.partial(ai_transport.post, ...)
        orig_post = ai_transport.post
        try:
            ai_transport.post = fake_post
            ai_transport.post.__name__ = 'post'
            ai_transport.post.__module__ = ai_transport.__name__
            prod_post = functools.partial(ai_transport.post)
            resp, used_model = _post_with_transient_fallback(
                prod_post,
                'https://openrouter.ai/api/v1/chat/completions',
                headers={'Authorization': 'Bearer test'},
                json_body={'model': 'google/gemini-3.8-flash', 'messages': []},
                timeout=15,
            )
            expected_fb = _transient_fallback_model('google/gemini-3.8-flash')
            self.assertEqual(200, resp.status_code)
            self.assertEqual(expected_fb, used_model)
            self.assertEqual(['google/gemini-3.8-flash', expected_fb], calls)
        finally:
            ai_transport.post = orig_post

    def test_bug_e_provider_outage_simulation_zero_service_failures_across_20_standard_turns(self):
        """Simulate a COMPLETE provider outage (primary + writer + backup all throwing 503)
        across 20 diverse realistic turns — assert 0 service_failure and non-empty replies."""
        products = _adult_catalog()
        kids_products = _kids_catalog()
        decide_down = Mock(side_effect=DecisionUnavailable('decision_provider_http_503'))
        writer_down = Mock(side_effect=DecisionUnavailable('writer_provider_http_503'))
        backup_down = Mock()
        backup_down.advise.side_effect = DecisionUnavailable('backup_provider_http_503')

        entry_adult = self._make_entry(products, decide_down, writer=writer_down, backup=backup_down, store_id='khuyoot')
        entry_kids = self._make_entry(kids_products, decide_down, writer=writer_down, backup=backup_down, store_id='baraah-kids')

        scenarios = [
            # (entry, store_id, ad_id, text)
            (entry_adult, 'khuyoot', None, 'السلام عليكم'),
            (entry_adult, 'khuyoot', None, 'مرحبا'),
            (entry_adult, 'khuyoot', None, 'هلو حبيبتي'),
            (entry_adult, 'khuyoot', None, 'صباح الخير'),
            (entry_adult, 'khuyoot', 'AD_A1', 'بشكد السعر؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'شكد التوصيل لبغداد؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'شكد سعر قطعتين مع التوصيل لبغداد؟'),
            (entry_adult, 'khuyoot', 'AD_A2', 'شكد سعر قطعتين مع التوصيل؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'شنو القماش؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'شنو الألوان المتوفرة؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'شنو القياسات المتوفرة؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'كم مدة التوصيل؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'اكو فحص قبل الدفع؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'يوصل اليوم؟'),
            (entry_adult, 'khuyoot', 'AD_A1', 'أريد أحجزه أسود قياس 42 بشرط التوصيل اليوم'),
            (entry_adult, 'khuyoot', 'AD_A1', 'أريد أسود قياس 42'),
            (entry_adult, 'khuyoot', 'AD_A1', 'أريد أسود قياس 42 بغداد المنصور 07701234567'),
            (entry_kids, 'baraah-kids', 'AD_G1', 'عمرها 5 سنوات'),
            (entry_kids, 'baraah-kids', 'AD_G1', 'وردي عمر 4 سنوات بغداد الكرادة 07709988776'),
            (entry_kids, 'baraah-kids', 'AD_J1', 'أريد غير القماصل'),
        ]
        service_failures = []
        silent_turns = []
        for idx, (ent, sid, ad_id, msg) in enumerate(scenarios, 1):
            sender = f'outage_sim_{idx}'
            scope = Scope(sid, 'zernio', 'acc1', sender)
            kwargs = dict(store_id=sid, channel='zernio', account_id='acc1',
                          sender_id=sender, message_id=f'm_{idx}', text=msg)
            if ad_id:
                kwargs['ad'] = {'ad_id': ad_id}
            res = ent.receive(**kwargs)
            if res.get('action') in {'service_failure', 'needs_review'}:
                service_failures.append((idx, msg, res))
                continue
            parts = _drain_outbox(self.store, scope)
            has_content = any((p.get('type') == 'text' and p.get('text', '').strip()) or p.get('type') == 'image' for p in parts)
            if not has_content:
                silent_turns.append((idx, msg, res, parts))

        self.assertEqual([], service_failures, f'BUG E: Outage caused service_failure on turns: {service_failures}')
        self.assertEqual([], silent_turns, f'BUG E: Outage caused silent turns: {silent_turns}')


if __name__ == '__main__':
    unittest.main()
