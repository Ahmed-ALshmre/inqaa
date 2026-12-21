"""Full acceptance test suite implementing Section 07 (12 tests) & Section 06 guards
from the Baraah-Kids staff booking playbook PDF (Dec 21, 2026).

1. Ad jacket + quoted reply on tracksuit -> answers about tracksuit, never books jacket.
2. Five photos (3 clear, 1 ambiguous, 1 duplicate) -> answers every clear photo,
   targeted question on the 1 ambiguous photo, no raw numbering on native reply, no double-count.
3. Same color on hidden tracksuit -> never sells or suggests hidden/inactive product.
4. Color photo request + age in same sentence -> filters color photos by age stock & remembers age.
5. "ابني عمره 3 أريد قياس 4" -> stores 4 (48 months) as requested size, never 3 or a 3rd size.
6. Multi-photo 1-available pivot -> 2 photos (1 OOS, 1 available) then "شكد سعره؟" pivots to the 1 available item.
7. "قطعتين واصلات شكد؟" -> computes offer + delivery once, never opens an order from a price question.
8. "بس داشوف" (exploration, stops checkout push) & "بس هذني" / "بس القطعتين احجز" (closes upsell scope)
   + secondary offer rejection ("لا ما أريده مو راح آخذ هذه") keeps original cart intact!
9. Ten side-turns after picking 2 colors + scattered contact details -> preserves both colors & size,
   books ONE order once details complete.
10. Conditional tomorrow booking ("بشرط يوصل باجر") -> does NOT book and does NOT promise tomorrow;
    explains actual 24h-2d window and waits for acceptance.
11. Duplicate message delivery / idempotency -> no duplicate orders, no false confirmation.
12. Section 06 guards: Order 2094 (no premature "فرز" claim before save), Order 2097 ("العنوان" vs "وين عنوان محلكم؟"),
    persistent rejected colors ("ما أريد كله أسود") & rejected categories ("ما أريد تنورة وبلوز ردت فساتين").
"""
import re
import sqlite3
import unittest
from unittest.mock import Mock

from account_app import product_variants, sales_intelligence, variant_inventory, zernio
from account_app.sales_runtime import Store, copy_guard, live as sales_runtime_live
from account_app.sales_runtime.cart import Catalog
from account_app.sales_runtime.contracts import DecisionUnavailable
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.facts import alternatives as fact_alternatives, requested_fields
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


def _catalog():
    return [
        dict(
            product_id='P_JACKET', store_id='baraah-kids', product_name='قمصلة ولادي شتوي',
            product_type='outerwear', category='outerwear', audience='boys',
            price='18000', colors='أسود، نيلي', sizes='من 2 إلى 8 سنوات',
            size_system='age', age_min_months=24, age_max_months=96,
            stock='متوفر', status='active', ad_ids=['AD_JACKET'],
            image_url='https://cdn.test/P_JACKET.jpg',
        ),
        dict(
            product_id='P_TRACK_NAVY', store_id='baraah-kids', product_name='تراك نيلي ولادي',
            product_type='tracksuits', category='tracksuits', audience='boys',
            price='15000', offer='قطعتين بـ25000', colors='نيلي، أخضر، رمادي',
            sizes='من 2 إلى 8 سنوات', size_system='age', age_min_months=24, age_max_months=96,
            fabric='قطن مبطن شتوي', stock='متوفر', status='active', ad_ids=['AD_TRACK'],
            image_url='https://cdn.test/P_TRACK_NAVY.jpg',
        ),
        dict(
            product_id='P_TRACK_GREEN_OOS', store_id='baraah-kids', product_name='تراك أخضر مخلص',
            product_type='tracksuits', category='tracksuits', audience='boys',
            price='15000', colors='أخضر', sizes='من 2 إلى 8 سنوات',
            size_system='age', age_min_months=24, age_max_months=96,
            stock='غير متوفر', status='active',
            image_url='https://cdn.test/P_TRACK_GREEN_OOS.jpg',
        ),
        dict(
            product_id='P_TRACK_HIDDEN', store_id='baraah-kids', product_name='تراك مخفي أسود',
            product_type='tracksuits', category='tracksuits', audience='boys',
            price='14000', colors='أسود', sizes='من 2 إلى 8 سنوات',
            size_system='age', age_min_months=24, age_max_months=96,
            stock='متوفر', status='inactive',
            image_url='https://cdn.test/P_TRACK_HIDDEN.jpg',
        ),
        dict(
            product_id='P_DRESS_PINK', store_id='baraah-kids', product_name='فستان بناتي وردي',
            product_type='dresses', category='dresses', audience='girls',
            price='16000', colors='وردي، جوزي', sizes='من 2 إلى 7 سنوات',
            size_system='age', age_min_months=24, age_max_months=84,
            stock='متوفر', status='active',
            image_url='https://cdn.test/P_DRESS_PINK.jpg',
        ),
        dict(
            product_id='P_SKIRT_BLACK', store_id='baraah-kids', product_name='تنورة وبلوز أسود',
            product_type='skirts', category='skirts', audience='girls',
            price='14000', colors='أسود', sizes='من 2 إلى 7 سنوات',
            size_system='age', age_min_months=24, age_max_months=84,
            stock='متوفر', status='active',
            image_url='https://cdn.test/P_SKIRT_BLACK.jpg',
        ),
    ]


def _photos_for(product, colors=(), *, include_unavailable=False):
    if not product:
        return []
    base = product.get('image_url')
    if not base:
        return []
    if colors:
        return [dict(type='image', url=f"{base}?color={c}", product_id=product['product_id'], color=c) for c in colors]
    return [dict(type='image', url=base, product_id=product['product_id'], color='')]


def _policies(_sid):
    return {
        'delivery_fee': {'بغداد': 5000, 'البصرة': 5000, 'أربيل': 5000},
        'delivery_time': '24 ساعة إلى يومين',
        'payment': 'الدفع عند الاستلام',
        'inspection_policy': 'الفحص متاح بحضور المندوب قبل الدفع',
        'shop_address': 'متجرنا إلكتروني أونلاين فقط والتوصيل لكل العراق',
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


class PdfStaffPlaybookAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.db = _make_db()
        self.store = Store(self.db)

    def tearDown(self):
        self.db.close()

    def _entry(self, products, decide, writer=None, media_observer=None):
        return Entrypoint(
            self.db,
            lambda _sid: [dict(p) for p in products],
            lambda _s, _p: 5000,
            decide,
            writer=writer,
            policy_loader=_policies,
            product_photos=_photos_for,
            media=media_observer,
        )

    # 1. Ad jacket + quoted reply on tracksuit
    def test_01_ad_jacket_then_quoted_reply_on_tracksuit_answers_tracksuit_never_jacket(self):
        products = _catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't01')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t01', message_id='m1',
            text='شكد سعره؟',
            ad={'ad_id': 'AD_JACKET'},
            quoted_message={'direction': 'outgoing', 'product_id': 'P_TRACK_NAVY', 'text': 'تراك نيلي ولادي بـ15 ألف'},
        )
        self.assertEqual('continue', res['action'])
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertEqual('P_TRACK_NAVY', self.store.snapshot(scope)['data'].get('focus_product_id'))
        self.assertIn('15 ألف', reply)
        self.assertNotIn('18 ألف', reply)
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    # 2. Five photos: 3 clear, 1 ambiguous, 1 duplicate -> no raw numbering on native reply, no double-count
    def test_02_five_photos_one_ambiguous_one_duplicate_native_reply_no_raw_numbers(self):
        products = _catalog()
        obs = Mock(return_value=dict(
            status='ambiguous',
            product_ids=['P_JACKET', 'P_TRACK_NAVY', 'P_DRESS_PINK', 'P_JACKET'],
            positions=[
                {'product_id': 'P_JACKET'},
                {'product_id': 'P_TRACK_NAVY'},
                {'product_id': 'P_DRESS_PINK'},
                {'product_id': 'P_JACKET'},  # duplicate angle of P_JACKET
                {},                          # 1 ambiguous photo
            ],
            partial_album=True,
        ))
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer, media_observer=obs)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't02')

        urls = [f'https://img.test/p{i}.jpg' for i in range(1, 6)]
        photo_sources = {
            urls[i]: {'platform_id': f'mid_{i+1}', 'local_id': i + 1, 'native_reply': True}
            for i in range(5)
        }
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t02', message_id='m1',
            text='ذني موجودات؟', media_kind='image', media_ref=urls,
            photo_sources=photo_sources,
        )
        parts = _drain(self.store, scope)
        texts = [p.get('text', '') for p in parts if p.get('type') == 'text']
        # Deduplicated: 3 distinct clear answers + 1 targeted clarification on the ambiguous photo (NOT 4 clear!)
        self.assertEqual(4, len(texts), texts)
        # Native replyTo attached on all 4 bubbles (no duplicate catalog re-uploads!)
        self.assertEqual(0, sum(1 for p in parts if p.get('type') == 'image'))
        self.assertEqual(['mid_1', 'mid_2', 'mid_3', 'mid_5'], [p.get('reply_to_platform_id') for p in parts])
        # No raw "رقم 1 / رقم 2" numbering when native replyTo is used
        self.assertFalse(any(re.search(r'رقم\s*\d', t) for t in texts), texts)
        # Clarification asks for distinguishing feature/name, NOT re-upload of album
        self.assertNotIn('لقطة أوضح', texts[-1])
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    # 3. Hidden/inactive product never sold or recommended even on exact color match
    def test_03_hidden_inactive_product_never_sold_or_recommended(self):
        products = _catalog()
        cat = Catalog('baraah-kids', products)
        alt = fact_alternatives(cat, 'P_JACKET', 'تراك أسود', requested=True)
        self.assertNotIn('P_TRACK_HIDDEN', [m['product_id'] for m in alt['matches']])
        rel = sales_intelligence.relevant(self.db, cat, {'cart': []}, 'P_JACKET', 'تراك أسود', requested=True)
        self.assertNotIn('P_TRACK_HIDDEN', [m['product_id'] for m in rel['matches']])

    # 4. Color photo request + age in same sentence filters by age stock AND remembers age
    def test_04_color_photos_with_age_filters_by_age_stock_and_remembers_age(self):
        products = _catalog()
        # Only 'نيلي' and 'رمادي' are stocked in 5 سنوات (60 شهر); 'أخضر' is OOS in 5 سنوات!
        products[1]['variant_stock'] = [
            {'color': 'نيلي', 'size': '60 شهر', 'quantity': 3, 'available': True},
            {'color': 'رمادي', 'size': '60 شهر', 'quantity': 2, 'available': True},
            {'color': 'أخضر', 'size': '60 شهر', 'quantity': 0, 'available': False},
            {'color': 'أخضر', 'size': '36 شهر', 'quantity': 4, 'available': True},
        ]
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't04')

        # Turn 1: Ask for color photos + state age 5 years in same sentence
        res1 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t04', message_id='m1',
            text='دزيلي صور الألوان لعمر 5 سنوات',
            ad={'ad_id': 'AD_TRACK'},
        )
        self.assertEqual('continue', res1['action'])
        parts1 = _drain(self.store, scope)
        sent_colors = [p.get('color') for p in parts1 if p.get('type') == 'image']
        self.assertIn('نيلي', sent_colors)
        self.assertIn('رمادي', sent_colors)
        self.assertNotIn('أخضر', sent_colors, f'OOS color for age 5 leaked in photos! {sent_colors}')
        # Age remembered in session state!
        self.assertEqual(60, (self.store.snapshot(scope)['data'].get('stated_child_age_months') or {}).get('age_months'))

        # Turn 2: Customer picks color 'نيلي' with phone & address -> must remember age=60 and NEVER re-ask age!
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t04', message_id='m2',
            text='أريد النيلي\nبغداد المنصور شارع 14\n07701234567',
        )
        parts2 = _drain(self.store, scope)
        reply2 = ' '.join(p.get('text', '') for p in parts2 if p.get('type') == 'text')
        self.assertEqual('booked', res2['action'], f'Failed to book using remembered age! res={res2} reply={reply2}')
        self.assertEqual(60, self.store.snapshot(scope)['data']['cart'][0].get('age_months'))
        self.assertNotIn('شكد عمر', reply2)

    # 5. "ابني عمره 3 أريد قياس 4" -> stores 4 (48m) as requested size
    def test_05_actual_age_3_but_requested_size_4_stores_48_months(self):
        self.assertEqual(4.0, product_variants.child_age('ابني عمره 3 أريد قياس 4'))
        self.assertEqual([4.0], product_variants.child_ages('ابني عمره 3 أريد قياس 4'))
        self.assertEqual(4.0, product_variants.child_age('عمرهن 3 بس قياس 3 سنوات يجي زغير عليهن أريد عمر 4'))
        self.assertEqual([4.0], product_variants.child_ages('عمرهن 3 بس قياس 3 سنوات يجي زغير عليهن أريد عمر 4'))

        products = _catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't05')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t05', message_id='m1',
            text='ابني عمره 3 أريد قياس 4 لون نيلي\nبغداد الكرادة\n07701122334',
            ad={'ad_id': 'AD_TRACK'},
        )
        self.assertEqual('booked', res['action'])
        self.assertEqual(48, self.store.snapshot(scope)['data']['cart'][0].get('age_months'))

    # 6. Multi-photo 1-available pivot (Page 1/3/9)
    def test_06_two_photos_one_oos_one_available_then_price_question_pivots_to_available(self):
        products = _catalog()
        obs = Mock(return_value=dict(
            status='ambiguous',
            product_ids=['P_TRACK_GREEN_OOS', 'P_TRACK_NAVY'],
            positions=[{'product_id': 'P_TRACK_GREEN_OOS'}, {'product_id': 'P_TRACK_NAVY'}],
            partial_album=False,
        ))
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer, media_observer=obs)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't06')

        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t06', message_id='m1',
            text='ذني موجودات عمر 5 سنوات؟',
            media_kind='image', media_ref=['https://img.test/g.jpg', 'https://img.test/n.jpg'],
        )
        _drain(self.store, scope)

        # Turn 2: Singular "شكد سعره؟" -> must auto-pivot to P_TRACK_NAVY (the ONLY available one!)
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t06', message_id='m2',
            text='شكد سعره؟',
        )
        self.assertEqual('continue', res2['action'])
        reply2 = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertEqual('P_TRACK_NAVY', self.store.snapshot(scope)['data'].get('focus_product_id'))
        self.assertIn('15 ألف', reply2, reply2)

    # 7. "قطعتين واصلات شكد؟" -> offer + delivery once, never opens an order
    def test_07_two_pieces_delivered_price_question_never_opens_order(self):
        products = _catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't07')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t07', message_id='m1',
            text='قطعتين واصلات شكد؟',
            ad={'ad_id': 'AD_TRACK'},
        )
        self.assertEqual('continue', res['action'])
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertIn('25 ألف', reply, reply)
        self.assertIn('5 آلاف', reply, reply)
        self.assertIn('30 ألف', reply, reply)
        self.assertIsNone(self.store.snapshot(scope)['data'].get('purchase_event'))
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    # 8. "بس داشوف" (stops checkout push), "بس القطعتين احجز" (closes upsell), secondary reject keeps cart
    def test_08_just_browsing_scope_closed_and_secondary_offer_rejection(self):
        products = _catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)

        # 8a) "اي بس داشوف" -> stops checkout push (question_field=None, no purchase_event)
        scope_a = Scope('baraah-kids', 'zernio', 'acc1', 't08a')
        res_a = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t08a', message_id='m1',
            text='اي بس داشوف', ad={'ad_id': 'AD_TRACK'},
        )
        self.assertEqual('continue', res_a['action'])
        parts_a = _drain(self.store, scope_a)
        self.assertTrue(parts_a)
        self.assertIsNone(parts_a[-1].get('question_field'))
        self.assertIsNone(self.store.snapshot(scope_a)['data'].get('purchase_event'))

        # 8b) "بس القطعتين احجز" -> marks upsell_closed=True and suppresses post-booking cross-sell!
        scope_b = Scope('baraah-kids', 'zernio', 'acc1', 't08b')
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t08b', message_id='m1',
            text='بس القطعتين احجز نيلي عمر 5 سنوات', ad={'ad_id': 'AD_TRACK'},
        )
        _drain(self.store, scope_b)
        self.assertTrue(self.store.snapshot(scope_b)['data'].get('upsell_closed'))

        # 8c) Rejecting a secondary offered item ("لا مااريده مو راح اخذ هذه") keeps original cart item!
        scope_c = Scope('baraah-kids', 'zernio', 'acc1', 't08c')
        self.store.apply(
            scope_c, 'seed-cart', 0, {},
            lambda st: st.update(
                focus_product_id='P_DRESS_PINK',
                purchase_event=1,
                cart=[dict(line_id='L1', product_id='P_TRACK_NAVY', quantity=1, color='نيلي', age_months=60, size_system='age')],
            ) or {},
        )
        res_c = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t08c', message_id='m2',
            text='لا مااريده مو راح اخذ هذه',
        )
        self.assertEqual('continue', res_c['action'])
        st_c = self.store.snapshot(scope_c)['data']
        self.assertEqual(1, len(st_c['cart']), 'Secondary offer rejection wiped original cart!')
        self.assertEqual('P_TRACK_NAVY', st_c['cart'][0]['product_id'])
        self.assertEqual(1, st_c.get('purchase_event'))

    # 9. Ten side-turns after selecting 2 colors + scattered contact details -> single order
    def test_09_ten_side_turns_keep_both_colors_and_size_then_book_once(self):
        products = _catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't09')

        # Seed 2 chosen lines (2 colors, same age 4y)
        self.store.apply(
            scope, 'seed-two-colors', 0, {},
            lambda st: st.update(
                focus_product_id='P_TRACK_NAVY',
                purchase_event=1,
                cart=[
                    dict(line_id='L1', product_id='P_TRACK_NAVY', quantity=1, color='نيلي', age_months=48, size_system='age'),
                    dict(line_id='L2', product_id='P_TRACK_NAVY', quantity=1, color='رمادي', age_months=48, size_system='age'),
                ],
            ) or {},
        )
        side_questions = [
            'شنو القماش؟',
            'اكو فحص قبل الدفع؟',
            'كم مدة التوصيل؟',
            'شكد التوصيل لبغداد؟',
            'الدفع عند الاستلام؟',
            'وين عنوان محلكم؟',
            'القماش قطن؟',
            'اذا مو نفس القياس اكدر ارجعه بيد المندوب؟',
            'شكد الحساب الكلي مع التوصيل؟',
            'تمام عيوني',
        ]
        for idx, q in enumerate(side_questions, 1):
            r = entry.receive(
                store_id='baraah-kids', channel='zernio', account_id='acc1',
                sender_id='t09', message_id=f'side_{idx}', text=q,
            )
            self.assertEqual('continue', r['action'], f'Failed on side turn {idx}: {q}')
            _drain(self.store, scope)
            self.assertEqual(2, len(self.store.snapshot(scope)['data']['cart']))

        # Scattered contact details: address first, then phone
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t09', message_id='addr', text='بغداد الكرادة داخل قرب ساحة كهرمانة',
        )
        _drain(self.store, scope)
        res_book = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t09', message_id='phone', text='07705556677',
        )
        self.assertEqual('booked', res_book['action'])
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])
        st_final = self.store.snapshot(scope)['data']
        self.assertEqual({'نيلي', 'رمادي'}, {ln['color'] for ln in st_final['cart']})
        self.assertEqual({48}, {ln['age_months'] for ln in st_final['cart']})

    # 10. Conditional tomorrow booking ("بشرط يوصل باجر") -> no booking, honest window reply
    def test_10_conditional_tomorrow_booking_blocks_order_and_replies_honestly(self):
        products = _catalog()
        decide = Mock(side_effect=DecisionUnavailable('outage'))
        writer = Mock(side_effect=DecisionUnavailable('outage'))
        entry = self._entry(products, decide, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 't10')

        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t10', message_id='m1',
            text='أريد أحجزه نيلي عمر 5 سنوات بغداد المنصور 07701234567 بشرط يوصل باجر',
            ad={'ad_id': 'AD_TRACK'},
        )
        self.assertEqual('continue', res['action'])
        reply = ' '.join(p.get('text', '') for p in _drain(self.store, scope) if p.get('type') == 'text')
        self.assertIn('ما نكدر نضمن يوصل باجر', reply)
        self.assertIn('24 ساعة', reply)
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    # 11. Duplicate message delivery / idempotency -> exactly 1 order, no double booking
    def test_11_duplicate_booking_message_is_idempotent_single_order(self):
        products = _catalog()
        decide = Mock(return_value=dict(intent='continue'))
        writer = Mock(side_effect=DecisionUnavailable('deterministic'))
        entry = self._entry(products, decide, writer=writer)
        kwargs = dict(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='t11', message_id='dup_msg_1',
            text='أريد النيلي عمر 5 سنوات\nبغداد المنصور شارع 14\n07701234567',
            ad={'ad_id': 'AD_TRACK'},
        )
        res1 = entry.receive(**kwargs)
        res2 = entry.receive(**kwargs)
        self.assertEqual('booked', res1['action'])
        self.assertEqual('booked', res2['action'])
        self.assertEqual(res1['order_id'], res2['order_id'])
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    # 12. Section 06 audit guards: Order 2094 (فرز), Order 2097 (العنوان vs وين عنوان محلكم), persistent exclusions
    def test_12_section06_guards_no_premature_farz_address_cue_and_persistent_exclusions(self):
        # Order 2094: premature "فرز" / "تم الفرز" must be rejected when order_saved=False
        for bad in ('تم الفرز حبيبتي', 'فرزتلج القطعة يمي', 'هسه نفرز الطلب إلج'):
            with self.assertRaises(ValueError):
                copy_guard.validate_fulfillment([dict(type='text', text=bad)], {'order_saved': False})

        # Order 2097: bare "العنوان" is NOT shop_address; "وين عنوان محلكم؟" IS shop_address
        self.assertNotIn('shop_address', requested_fields('العنوان'))
        self.assertIn('shop_address', requested_fields('وين عنوان محلكم؟'))

        # Persistent rejected color ("ما أريد كله أسود") and rejected category ("ما أريد تنورة وبلوز")
        products = _catalog()
        cat = Catalog('baraah-kids', products)
        rel = sales_intelligence.relevant(
            self.db, cat,
            {'cart': [], 'rejected_colors': ['أسود'], 'rejected_categories': ['skirts']},
            'P_JACKET', 'بعد شنو عندكم موديلات بناتي؟', requested=True,
        )
        match_ids = [m['product_id'] for m in rel['matches']]
        self.assertNotIn('P_SKIRT_BLACK', match_ids)
        self.assertIn('P_DRESS_PINK', match_ids)


if __name__ == '__main__':
    unittest.main()
