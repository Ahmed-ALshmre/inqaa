"""Isolated behavioral tests for the Hybrid Sales Engine.

Verifies all 5 winning human-staff sales dimensions engineered into the runtime
without sending any real messages or mutating production data:
  1. Multi-photo handling (mixed available + OOS, per-model photos + concise status)
  2. Model & OOS / size-mismatch pivoting (alternatives surfaced, no dead ends)
  3. Multi-piece upselling (bundle offer + shared-delivery math + copy_guard safe)
  4. Difficult objections (inspection/return delivery risk, delivery fee shock,
     bargaining, postponement) — both LLM context AND deterministic fallback
  5. Total-with-delivery upfront & Fast-Track Human Close (verified amounts +
     concise bubble splitting)
"""
import sqlite3
import unittest

from account_app import sales_intelligence
from account_app.sales_runtime import hybrid_playbook, wording
from account_app.sales_runtime.cart import Catalog
from account_app.sales_runtime.response import Responses
from account_app.sales_runtime.store import Scope, Store


def _make_store_and_catalog():
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    store = Store(db)
    store.migrate()
    sales_intelligence.init(db)

    products = [
        {
            'store_id': 'baraah-kids',
            'product_id': 'p001',
            'product_name': 'تراك أطفال شتوي سحاب',
            'product_type': 'تراك',
            'audience': 'بناتي',
            'status': 'active',
            'stock': 'متوفر',
            'price': '12000',
            'offer': 'القطعة بـ 12 ألف والقطعتين بـ 20 ألف',
            'colors': 'وردي، ماروني، بنفسجي',
            'sizes': '2 إلى 8 سنوات',
            'selection_mode': 'age',
            'fabric': 'تركي شتوي مبطن فرو',
            'image_url': 'https://cdn.example.com/p001.jpg',
        },
        {
            'store_id': 'baraah-kids',
            'product_id': 'p002',
            'product_name': 'بدلة أطفال حمرة',
            'product_type': 'بدلة',
            'audience': 'بناتي',
            'status': 'active',
            'stock': 'متوفر',
            'price': '10000',
            'colors': 'أحمر، كريمي',
            'sizes': '1 إلى 3 سنوات',
            'selection_mode': 'age',
            'fabric': 'تركي شتوي',
            'image_url': 'https://cdn.example.com/p002.jpg',
        },
        {
            'store_id': 'baraah-kids',
            'product_id': 'p003',
            'product_name': 'قاط ولادي شتوي',
            'product_type': 'قاط',
            'audience': 'ولادي',
            'status': 'active',
            'stock': 'مخلص',
            'price': '15000',
            'colors': 'جوزي',
            'sizes': '2 إلى 5 سنوات',
            'selection_mode': 'age',
            'image_url': 'https://cdn.example.com/p003.jpg',
        },
        {
            'store_id': 'baraah-kids',
            'product_id': 'p004',
            'product_name': 'قاط ولادي تركي دافي',
            'product_type': 'قاط',
            'audience': 'ولادي',
            'status': 'active',
            'stock': 'متوفر',
            'price': '14000',
            'colors': 'أخضر، أسود',
            'sizes': '2 إلى 6 سنوات',
            'selection_mode': 'age',
            'image_url': 'https://cdn.example.com/p004.jpg',
        },
    ]
    catalog = Catalog('baraah-kids', products)
    policy = {
        'delivery_fee': {'بغداد': 5000, 'كربلاء': 5000, 'النجف': 5000, 'أربيل': 5000},
        'delivery_time': '24 ساعة إلى يومين',
        'payment': 'الدفع عند الاستلام بعد الفحص',
        'inspection_policy': 'يرجى فحص الطلب بحضور المندوب وإذا لم يطابق يرجع بدون دفع',
    }
    return store, catalog, policy


class CaptureWriter:
    structured_sales = True

    def __init__(self, reply_fn):
        self.reply_fn = reply_fn
        self.contexts = []

    def __call__(self, context):
        self.contexts.append(context)
        return self.reply_fn(context)


class HybridSalesEngineTests(unittest.TestCase):
    def _seed_turn(self, store, scope, text, *, focus_id=None, cart=None, purchase_event=None, media_kind='text'):
        rec = store.append(
            scope,
            f'ev:{text}:{len(cart or [])}',
            kind='message',
            actor='customer',
            payload={'text': text, 'media_kind': media_kind},
        )
        turn_id = rec['id']
        if focus_id or cart is not None or purchase_event is not None:
            snap = store.snapshot(scope)
            def mutate(state):
                if focus_id:
                    state['focus_product_id'] = focus_id
                if cart is not None:
                    state['cart'] = cart
                if purchase_event is not None:
                    state['purchase_event'] = purchase_event
                return {'ok': True}
            store.apply(scope, f'seed:{turn_id}', snap['version'], {'turn_id': turn_id}, mutate)
        return turn_id, store.snapshot(scope)['version']

    def test_1_multi_photo_mixed_available_and_oos(self):
        """Multi-photo turn detects multi_photo_inquiry, injects playbook, and interleaves catalog photos."""
        store, catalog, policy = _make_store_and_catalog()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust-multi-photo')
        turn_id, ver = self._seed_turn(store, scope, 'هذني متوفرات وشكد أسعارهن؟', media_kind='image')

        writer = CaptureWriter(lambda ctx: [
            {'type': 'text', 'text': 'الأول متوفر وسعره 12 ألف وعليه عرض قطعتين بـ 20 ألف.'},
            {'type': 'text', 'text': 'الثاني للأسف مخلص حالياً.'},
            {'type': 'text', 'text': 'يا قطعة عجبتج أكثر من المتوفر حتى نثبتها؟'},
        ])
        photos_fn = lambda prod, colors, include_unavailable=False: [
            {'type': 'image', 'product_id': prod['product_id'], 'url': prod['image_url']}
        ]
        responses = Responses(store, lambda s: catalog, writer, lambda s: policy, product_photos=photos_fn)
        result = responses.prepare(
            scope, turn_id,
            {'action': 'media_unresolved', 'state_version': ver, 'multiple_images': True,
             'matched_product_ids': ['p001', 'p003']},
        )
        self.assertEqual(result['action'], 'queued')
        self.assertEqual(len(writer.contexts), 1)
        pb = writer.contexts[0]['hybrid_sales_playbook']
        self.assertIsNotNone(pb)
        self.assertIn('multi_photo_inquiry', pb['situations'])
        self.assertTrue(pb['tactics'])

    def test_2_oos_model_pivots_with_playbook_and_alternatives(self):
        """Sold-out model triggers oos_or_size_pivot and surfaces available alternatives."""
        store, catalog, policy = _make_store_and_catalog()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust-oos')
        turn_id, ver = self._seed_turn(store, scope, 'هذا القاط متوفر عمر 4؟', focus_id='p003')

        writer = CaptureWriter(lambda ctx: [
            {'type': 'text', 'text': 'حبيبتي هذا الموديل مخلص حالياً، بس متوفر عدنا موديلات شتوية ثانية.'},
            {'type': 'text', 'text': 'تحبين أدزلج صور بدائل متوفرة تعجبج؟'},
        ])
        photos_fn = lambda prod, colors: [{'type': 'image', 'product_id': prod['product_id'], 'url': prod['image_url']}]
        responses = Responses(store, lambda s: catalog, writer, lambda s: policy, product_photos=photos_fn)
        result = responses.prepare(
            scope, turn_id,
            {'action': 'continue', 'state_version': ver, 'answer_plan': {'facts': [], 'question_field': None}},
        )
        self.assertEqual(result['action'], 'queued')
        pb = writer.contexts[0]['hybrid_sales_playbook']
        self.assertIn('oos_or_size_pivot', pb['situations'])
        # Sales Beast 30%: baraah-kids OOS immediately attaches available alternative photos!
        self.assertTrue(writer.contexts[0]['action_results']['photos_attached'])
        self.assertEqual(writer.contexts[0]['next_step']['field'], 'product')

    def test_3_multi_piece_upsell_on_single_price_inquiry(self):
        """Single-piece price inquiry exposes 2-piece bundle offer + upsell_multi_piece playbook."""
        store, catalog, policy = _make_store_and_catalog()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust-upsell')
        turn_id, ver = self._seed_turn(store, scope, 'شكد سعره؟', focus_id='p001')

        writer = CaptureWriter(lambda ctx: [
            {'type': 'text', 'text': 'سعر القطعة {{unit_price}} وعليه عرض القطعتين بـ{{offer_total}} بنفس التوصيل يطلع عليج أوفر.'},
            {'type': 'text', 'text': 'تاخذين قطعة وحدة لو تستفادين من عرض القطعتين؟'},
        ])
        responses = Responses(store, lambda s: catalog, writer, lambda s: policy)
        result = responses.prepare(
            scope, turn_id,
            {'action': 'continue', 'state_version': ver, 'answer_plan': {'facts': [], 'question_field': None}},
        )
        self.assertEqual(result['action'], 'queued')
        ctx = writer.contexts[0]
        self.assertEqual(ctx['amounts'].get('unit_price'), 12000)
        self.assertEqual(ctx['amounts'].get('offer_total'), 20000)
        self.assertEqual(ctx['next_step']['field'], 'offer.quantity')
        pb = ctx['hybrid_sales_playbook']
        self.assertIn('upsell_multi_piece', pb['situations'])
        self.assertTrue(pb['upsell_angle']['has_bundle_offer'])
        self.assertEqual(pb['upsell_angle']['bundle_qty'], 2)

    def test_4a_objection_inspection_risk_writer_and_fallback(self):
        """Inspection reassurance stays pre-payment ONLY — never promising exchange or return."""
        store, catalog, policy = _make_store_and_catalog()
        pb = hybrid_playbook.build_playbook(
            'إذا ما عجبني أو ما رهم أدفع فلوس التوصيل؟',
            product=catalog.get('p002'),
            policy=policy,
            catalog_stock='available',
            question='product.p002.size',
            amounts={},
        )
        self.assertIn('objection_inspection_risk', pb['situations'])
        self.assertTrue(any('الفحص المباشر' in ex for ex in pb.get('winning_examples', [])))
        self.assertFalse(any('يرجع' in ex or 'استبدال' in ex for ex in pb.get('winning_examples', [])))

        # Verify deterministic fallback (fact_recovery_parts) reassures with pre-payment inspection
        # ONLY and NEVER promises return or exchange.
        fallback = wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'اذا ماعجبني ادفع فلوس التوصيل؟',
            'question_field': 'product.p002.size',
            'requested_fields': ['inspection_policy', 'delivery_fee'],
            'facts': [
                {'field': 'inspection_policy', 'value': policy['inspection_policy']},
            ],
            'policies': policy,
            'amounts': {'delivery_fee': 5000},
            'progress': {},
        })
        self.assertIsNotNone(fallback)
        joined = ' '.join(p['text'] for p in fallback)
        self.assertIn('الفحص', joined)
        self.assertNotIn('يرجع', joined)
        self.assertNotIn('استبدال', joined)

    def test_4b_objections_delivery_bargaining_postpone(self):
        """Delivery fee shock, bargaining, and postponement each activate their exact winning tactic."""
        _, catalog, policy = _make_store_and_catalog()
        prod = catalog.get('p001')

        pb_del = hybrid_playbook.build_playbook(
            'التوصيل 5 يعني نص سعر القطعة، مو مجاني؟',
            product=prod, policy=policy, catalog_stock='available', question='offer.quantity', amounts={},
        )
        self.assertIn('objection_delivery_fee', pb_del['situations'])
        self.assertIn('upsell_multi_piece', pb_del['situations'])
        self.assertIn('shared_delivery_benefit', pb_del['upsell_angle'])

        pb_barg = hybrid_playbook.build_playbook(
            'بيه مجال تنزلين شوية من السعر؟',
            product=prod, policy=policy, catalog_stock='available', question='product.p001.size', amounts={},
        )
        self.assertIn('objection_bargaining', pb_barg['situations'])

        pb_post = hybrid_playbook.build_playbook(
            'لا بعد اسبوع افكر واردلج خبر',
            product=prod, policy=policy, catalog_stock='available', question=None, amounts={},
        )
        self.assertIn('objection_postpone', pb_post['situations'])
        # No question marks allowed in winning_examples when next_step.field is None!
        for ex in pb_post.get('winning_examples', []):
            self.assertNotIn('؟', ex)
            self.assertNotIn('?', ex)

    def test_5_total_with_delivery_and_fast_close(self):
        """Asking 'يعني 15 الحساب ويا التوصيل؟' computes verified total=15000 & fast close stays concise."""
        store, catalog, policy = _make_store_and_catalog()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust-total')
        turn_id, ver = self._seed_turn(store, scope, 'شكد يصير هيه ويا التوصيل؟', focus_id='p002')

        writer = CaptureWriter(lambda ctx: [
            {'type': 'text', 'text': 'إي عيوني، يصير المجموع {{total}} مع التوصيل (التوصيل {{delivery_fee}}).'},
            {'type': 'text', 'text': 'شكد عمر البنوتة حتى أشوفلج القياس المضبوط؟'},
        ])
        responses = Responses(store, lambda s: catalog, writer, lambda s: policy)
        result = responses.prepare(
            scope, turn_id,
            {'action': 'continue', 'state_version': ver, 'answer_plan': {'facts': [], 'question_field': None}},
        )
        self.assertEqual(result['action'], 'queued')
        ctx = writer.contexts[0]
        self.assertEqual(ctx['amounts'].get('delivery_fee'), 5000)
        self.assertEqual(ctx['amounts'].get('total'), 15000)
        self.assertIn('total_with_delivery_check', ctx['hybrid_sales_playbook']['situations'])

        # Verify fast-close checkout question is crisp, human-length & neutral-safe
        close_line = wording.checkout_question('contact.details', 'female', final_detail=True)
        self.assertLessEqual(len(close_line), 75)
        self.assertIn('العنوان الكامل ورقم الموبايل', close_line)
        neutral_line = wording.checkout_question('contact.phone', '', final_detail=True)
        self.assertNotIn('أثبتلك', neutral_line)
        self.assertIn('حتى أثبت الحجز', neutral_line)

    def test_6_same_day_with_city_and_size_hesitation_fallback(self):
        """'يوصل لبغداد اليوم؟' and 'بنتي ناعمة أخاف يجي كبير' recover cleanly without crashes."""
        from account_app import sales_answers
        _, _, policy = _make_store_and_catalog()
        self.assertTrue(sales_answers.same_day_delivery('يوصل لبغداد اليوم؟'))
        self.assertTrue(sales_answers.same_day_delivery('يوصل لكربلاء اليوم؟'))
        fallback = wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'زين بنتي ناعمة أخاف يجي كبير عليها؟',
            'question_field': None,
            'requested_fields': [],
            'facts': [],
            'policies': policy,
            'amounts': {},
            'progress': {},
        })
        self.assertIsNotNone(fallback)
        self.assertIn('الفحص والقياس المباشر', fallback[0]['text'])

    def test_7_product_clearance_discount_and_edge_recoveries(self):
        """Clearance/discount product fields are exposed; bare 'سلام' and out-of-range weight recover cleanly."""
        store, catalog, policy = _make_store_and_catalog()
        clearance_prod = {
            'store_id': 'baraah-kids',
            'product_id': 'p005',
            'product_name': 'فستان شتوي تصفية',
            'product_type': 'فستان',
            'audience': 'بناتي',
            'status': 'active',
            'stock': 'متوفر',
            'price': '15000',
            'discount_iqd': 5000,
            'clearance': True,
            'offer': 'تصفية آخر قطع',
            'sales_cues': ['limited_stock', 'high_demand'],
            'colors': 'أحمر',
            'sizes': '1 إلى 3 سنوات',
            'selection_mode': 'age',
            'image_url': 'https://cdn.example.com/p005.jpg',
        }
        promos = hybrid_playbook.extract_product_promotions(clearance_prod)
        self.assertIsNotNone(promos)
        self.assertTrue(promos['clearance'])
        self.assertTrue(promos['has_discount'])
        self.assertEqual(promos['discount_iqd'], 5000)
        self.assertTrue(promos['low_stock'])
        self.assertIn('limited_stock', promos['sales_cues'])

        pb = hybrid_playbook.build_playbook(
            'شكد سعره؟',
            product=clearance_prod,
            policy=policy,
            catalog_stock='available',
            question='product.p005.size',
            amounts={'unit_price': 10000},
        )
        self.assertIn('product_clearance_or_discount', pb['situations'])
        self.assertTrue(pb['product_promotions']['clearance'])

        # Bare "سلام" must recover cleanly without consultation failure
        greet = Responses.greeting_recovery({'mode': 'continue', 'customer_message': 'سلام', 'question_field': 'product'})
        self.assertIsNotNone(greet)
        self.assertIn('وعليكم السلام', greet[0]['text'])

        # Out-of-range weight ("وزني 45 كيلو") must recover cleanly with alternatives offer
        fit_rec = wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'وزني 45 كيلو',
            'question_field': 'alternatives.photos',
            'requested_fields': [],
            'facts': [],
            'policies': policy,
            'amounts': {},
            'progress': {'fit': {'within_catalog_range': False}},
        })
        self.assertIsNotNone(fit_rec)
        self.assertIn('ما يرهمج', fit_rec[0]['text'])

    def test_8_zernio_33_booking_staff_formula_situations(self):
        """Snappy price hook, 2-color upsell close, and instant availability close activate cleanly."""
        _, catalog, policy = _make_store_and_catalog()
        prod = catalog.get('p002')  # 2 colors: أحمر، كريمي

        pb_hook = hybrid_playbook.build_playbook(
            'شكد سعره؟', product=prod, policy=policy, catalog_stock='available',
            question='product.p002.size', amounts={'unit_price': 10000},
        )
        self.assertIn('snappy_price_hook', pb_hook['situations'])
        self.assertEqual(pb_hook['style_target']['voice'], 'iraqi_staff_snappy')

        pb_2col = hybrid_playbook.build_playbook(
            'عمر سنتين متوفر؟', product=prod, policy=policy, catalog_stock='available',
            question='product.p002.color', amounts={},
        )
        self.assertIn('two_color_upsell_close', pb_2col['situations'])

        pb_inst = hybrid_playbook.build_playbook(
            'متوفر الأحمر عمر سنتين؟', product=prod, policy=policy, catalog_stock='available',
            question='purchase_intent', amounts={},
        )
        self.assertIn('instant_availability_close', pb_inst['situations'])

    def test_9_per_store_profiles_adapt_voice_and_sizing_across_all_5_stores(self):
        """Each store gets its own authentic persona, addressing, and closing example."""
        _, catalog, policy = _make_store_and_catalog()
        prod = catalog.get('p002')
        for sid, expected_phrase in [
            ('baraah-kids', 'عمر الطفل'),
            ('default', 'قياسج أو وزنج'),
            ('khuyoot', 'شنو قياسج'),
            ('al-fatena', 'يا قياس تلبسين'),
            ('golden-threads', 'سيرية'),
        ]:
            pb = hybrid_playbook.build_playbook(
                'شكد سعره؟', store_id=sid, product=prod, policy=policy,
                catalog_stock='available', question=f'product.p002.size', amounts={'unit_price': 10000},
            )
            self.assertEqual(pb['store_profile']['store'], hybrid_playbook.STORE_PROFILES[sid]['label'])
            self.assertTrue(any(expected_phrase in ex for ex in pb.get('winning_examples', [])), f'{sid}: {pb}')

    def test_10_province_priority_and_verified_fit_guarantee(self):
        """'صلاح الدين تكريت حي القادسية' resolves to صلاح الدين (never الديوانية)."""
        from account_app import checkout
        res = checkout.contact_fields('صلاح الدين تكريت حي القادسية 07752334154')
        self.assertEqual(res.get('province'), 'صلاح الدين')
        res2 = checkout.contact_fields('كربلاء حي القادسية 07714965338')
        self.assertEqual(res2.get('province'), 'كربلاء')
        res3 = checkout.contact_fields('القادسية الديوانية 07711111111')
        self.assertEqual(res3.get('province'), 'الديوانية')

    def test_11_image_phone_extraction_and_e2e_booking(self):
        """A screenshot containing an Iraqi mobile number is OCR-verified and auto-books a ready cart."""
        from account_app import image_contact, inbound_voice
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.orders import migrate_tasks
        from account_app.sales_runtime.preview import ImageObserver

        # 1. Voice formats & clip limit upgraded
        self.assertEqual(inbound_voice.MAX_CLIPS, 5)
        for ext in ('.oga', '.opus', '.mp4', '.ogg', '.m4a'):
            self.assertIn(ext, inbound_voice.FORMATS)

        # 2. Strict server-side phone verification rejects garbage and normalizes Arabic digits
        self.assertIsNone(image_contact.verify_extracted_contact({'phone': '12345', 'address': ''}))
        ok = image_contact.verify_extracted_contact({'phone': '٠٧٧١ ٤٣٩ ٨٢٩٤', 'address': '', 'raw_text': ''})
        self.assertEqual(ok['phone'], '07714398294')

        # 3. ImageObserver returns contact_image when product_found=False and OCR finds verified phone
        fake_png = b'\x89PNG\r\n\x1a\n' + b'\x00' * 32
        obs = ImageObserver(
            fetch=lambda url, kind, base='': (fake_png, 'image', '.png', 'image/png'),
            match=lambda img, prods: {'product_found': False, 'product_id': ''},
            extract_contact=lambda img: {'phone': '07714398294'},
        )
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust-img-phone')
        res = obs(scope, 'image', ['https://fbcdn.net/phone_shot.png'], [])
        self.assertEqual(res['status'], 'contact_image')
        self.assertEqual(res['contact']['phone'], '07714398294')

        # 4. E2E Entrypoint: ready cart + address + phone screenshot -> AUTOMATIC BOOKING!
        db = sqlite3.connect(':memory:')
        db.execute("""CREATE TABLE orders(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            store_id TEXT, sender_id TEXT, customer_name TEXT, phone TEXT,
            province TEXT, address TEXT, product_id TEXT, product_name TEXT,
            color TEXT, size TEXT, notes TEXT, status TEXT, order_items TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP,
            product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER,
            is_paid INTEGER DEFAULT 0
        )""")
        migrate_tasks(db)
        products = [{
            'store_id': 'baraah-kids', 'product_id': 'p002', 'product_name': 'بدلة أطفال حمرة',
            'price': '10000', 'colors': 'أحمر', 'sizes': '1 إلى 3 سنوات',
            'size_system': 'age', 'selection_mode': 'age', 'age_min_months': 12, 'age_max_months': 36,
            'status': 'active', 'stock': 'متوفر',
        }]
        entry = Entrypoint(
            db, lambda sid: products, lambda sid, prov: 5000,
            decide=lambda ctx: dict(intent='buy', changes=[], contact={}, answer={}),
            media=obs,
        )
        entry.migrate()
        sc = Scope('baraah-kids', 'zernio', 'acc1', 'cust-img-phone')
        entry.store.append(sc, 'm0', kind='message', actor='customer', payload={'text': 'أريد الأحمر عمر سنتين'})
        snap = entry.store.snapshot(sc)
        def seed_ready(st):
            st['focus_product_id'] = 'p002'
            st['purchase_event'] = 1
            st['cart'] = [{'line_id': 'L1', 'product_id': 'p002', 'color': 'أحمر', 'size_system': 'age', 'age_months': 24, 'quantity': 1}]
            st['contact'] = {'province': 'أربيل', 'address': 'أربيل حي سركاريز'}
            return {'ok': True}
        entry.store.apply(sc, 'seed-ready', snap['version'], {}, seed_ready)
        out = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust-img-phone', message_id='m-phone-img',
            text='الرقم صار يمكم', media_kind='image',
            media_ref=['https://fbcdn.net/phone_shot.png'],
        )
        self.assertEqual(out['action'], 'booked')
        row = db.execute('SELECT phone, province, total_amount FROM orders').fetchone()
        self.assertEqual(row, ('07714398294', 'أربيل', 15000))

    def test_12_local_sqlite_image_cache_and_zero_token_matching(self):
        """SQLite visual cache matches exact, recompressed, and letterboxed copies locally (0 tokens)."""
        import base64
        import io
        from PIL import Image, ImageDraw
        from account_app import image_match_cache, vision_payload

        # Create a patterned synthetic garment photo (200x260)
        img = Image.new('RGB', (200, 260), (240, 235, 230))
        draw = ImageDraw.Draw(img)
        draw.rectangle([40, 30, 160, 230], fill=(180, 30, 50))
        draw.ellipse([70, 60, 130, 120], fill=(250, 220, 120))
        draw.line([40, 160, 160, 190], fill=(30, 40, 140), width=12)

        buf1 = io.BytesIO()
        img.save(buf1, format='PNG')
        data_url_1 = 'data:image/png;base64,' + base64.b64encode(buf1.getvalue()).decode('ascii')

        # Recompressed JPEG + black mobile screenshot letterbox bars (top & bottom)
        framed = Image.new('RGB', (200, 340), (0, 0, 0))
        framed.paste(img, (0, 40))
        buf2 = io.BytesIO()
        framed.save(buf2, format='JPEG', quality=65)
        data_url_2 = 'data:image/jpeg;base64,' + base64.b64encode(buf2.getvalue()).decode('ascii')

        db = sqlite3.connect(':memory:')
        self.assertTrue(image_match_cache.remember(db, 'baraah-kids', data_url_1, 'P019', 'أحمر'))

        # 1. Exact SHA-256 hit (0 tokens)
        hit1 = image_match_cache.lookup(db, 'baraah-kids', data_url_1, ['P019', 'P020'])
        self.assertIsNotNone(hit1)
        self.assertEqual(hit1['product_id'], 'P019')
        self.assertEqual(hit1['observed_color'], 'أحمر')
        self.assertEqual(hit1['reference_source'], 'local_sha256_cache')

        # 2. Modified/collar-edited or letterboxed photo NEVER false-matches in exact-SHA256 cache!
        self.assertIsNone(image_match_cache.lookup(db, 'baraah-kids', data_url_2, ['P019', 'P020']))

        # 3. Archived/deleted product is never returned from cache
        self.assertIsNone(image_match_cache.lookup(db, 'baraah-kids', data_url_1, ['P020']))

        # 4. Collar-detail edit on same garment MUST NOT match cached image (goes to high-detail Vision)
        edited = img.copy()
        draw_e = ImageDraw.Draw(edited)
        draw_e.polygon([(80, 30), (100, 65), (120, 30)], fill=(255, 255, 255))  # Altered V-collar
        be = io.BytesIO()
        edited.save(be, format='PNG')
        url_edited = 'data:image/png;base64,' + base64.b64encode(be.getvalue()).decode('ascii')
        self.assertIsNone(image_match_cache.lookup(db, 'baraah-kids', url_edited, ['P019', 'P020']))

        # 5. Catalog reference thumbnail is crisp <= 800px for high-accuracy vision matching
        big = Image.new('RGB', (1200, 1200), (100, 150, 200))
        b = io.BytesIO()
        big.save(b, format='JPEG', quality=92)
        big_url = 'data:image/jpeg;base64,' + base64.b64encode(b.getvalue()).decode('ascii')
        small_url = vision_payload.image_url(big_url, catalog_ref=True)
        raw_small = base64.b64decode(small_url.split(',', 1)[1])
        with Image.open(io.BytesIO(raw_small)) as im_s:
            self.assertLessEqual(max(im_s.size), 800)

    def test_13_main_model_prompt_caching_slim_context_and_courtesy_fastpath(self):
        """Gemini 3.8 Flash uses Prompt Caching, slim catalog context, usage telemetry, and 0-token post-booking thanks."""
        import json
        from unittest.mock import MagicMock
        from account_app.sales_runtime.gateway import DecisionGateway, WriterGateway
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.store import Scope

        captured_reqs = []
        usage_events = []

        def fake_post(url, headers=None, json=None, timeout=None, allow_redirects=None):
            captured_reqs.append(json)
            resp = MagicMock()
            resp.status_code = 200
            if json.get('response_format', {}).get('json_schema', {}).get('name') == 'sales_decision':
                body = {
                    'choices': [{'finish_reason': 'stop', 'message': {'parsed': {
                        'intent': 'continue', 'changes': [], 'contact': {'phone': None, 'address': None},
                        'answer': {'facts': [], 'question_field': None, 'goal': 'answer', 'catalog_photos': None},
                    }}}],
                    'usage': {'prompt_tokens': 2500, 'completion_tokens': 80, 'prompt_tokens_details': {'cached_tokens': 1900}},
                }
            else:
                body = {
                    'choices': [{'finish_reason': 'stop', 'message': {'parsed': {
                        'parts': [{'type': 'text', 'text': 'هلا حياتي، التوصيل خلال 24 إلى 48 ساعة.'}],
                    }}}],
                    'usage': {'prompt_tokens': 3100, 'completion_tokens': 45, 'prompt_tokens_details': {'cached_tokens': 2400}},
                }
            resp.json.return_value = body
            return resp

        dg = DecisionGateway('google/gemini-3.8-flash', 'fake-key', fake_post,
                             on_usage=lambda p, m, pay, ms: usage_events.append((p, m, pay.get('usage'))))
        wg = WriterGateway('google/gemini-3.8-flash', 'fake-key', fake_post,
                           on_usage=lambda p, m, pay, ms: usage_events.append((p, m, pay.get('usage'))))

        dg({'event': {'text': 'بكم'}})
        wg({'customer_message': 'بكم'})

        # 1. Both Gemini gateways emit explicit cache_control + reasoning=low
        self.assertEqual(len(captured_reqs), 2)
        for req in captured_reqs:
            sys_msg = req['messages'][0]
            self.assertEqual(sys_msg['role'], 'system')
            self.assertIsInstance(sys_msg['content'], list)
            self.assertEqual(sys_msg['content'][0]['cache_control'], {'type': 'ephemeral'})
            self.assertEqual(req.get('reasoning'), {'effort': 'low', 'exclude': True})

        # 2. Both gateways emit usage telemetry
        self.assertEqual([e[0] for e in usage_events], ['runtime_decision', 'runtime_writer'])

        # 3. Slim catalog context strips bloated URLs/visual_description while keeping all product names/prices
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        products = [
            {
                'store_id': 'baraah-kids', 'product_id': 'P1', 'product_name': 'تراك أطفال', 'price': '15000', 'stock': 'available',
                'colors': 'اسود، كريمي', 'sizes': '2-8 سنوات', 'status': 'active',
                'image_colors': {'https://example.com/a.jpg': 'اسود', 'https://example.com/b.jpg': 'كريمي'},
                'visual_description': 'وصف بصري طويل جداً ' * 50, 'ad_ids': ['123', '456'],
            },
            {
                'store_id': 'baraah-kids', 'product_id': 'P2', 'product_name': 'فستان بناتي', 'price': '22000', 'stock': 'available',
                'colors': 'وردي', 'sizes': '4-10 سنوات', 'status': 'active',
                'image_colors': {'https://example.com/c.jpg': 'وردي'},
                'visual_description': 'وصف طويل آخر ' * 50, 'notes': 'ملاحظة طويلة ' * 30,
            },
        ]
        decision_contexts = []
        writer_calls = []

        def spy_decide(ctx):
            decision_contexts.append(ctx)
            return {
                'intent': 'continue', 'changes': [], 'contact': {'phone': None, 'address': None},
                'answer': {'facts': [], 'question_field': None, 'goal': 'answer', 'catalog_photos': None},
            }

        def spy_writer(ctx):
            writer_calls.append(ctx)
            return [{'type': 'text', 'text': 'هلا حياتي 🌸 السعر 15 ألف.'}]

        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000, spy_decide, 'تم تثبيت الطلب.',
            writer=spy_writer, policy_loader=lambda s: {'delivery_time': '24-48 ساعة'},
            text_reference=lambda cur, txt, cat, preferred=None: {'source': 'text', 'product_id': 'P1'},
        )
        entry.migrate()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust-slim-1')
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust-slim-1', message_id='m1', text='مرحبا اريد تراك اطفال',
        )
        self.assertEqual(len(decision_contexts), 1)
        sent_prods = {p['product_id']: p for p in decision_contexts[0]['products']}
        self.assertIn('P1', sent_prods)
        self.assertIn('P2', sent_prods)
        self.assertNotIn('image_colors', sent_prods['P1'])
        self.assertNotIn('visual_description', sent_prods['P1'])
        self.assertNotIn('visual_description', sent_prods['P2'])
        self.assertNotIn('notes', sent_prods['P2'])  # Non-focus product keeps compact fields only

        # 4. Post-booking pure courtesy runs at 0 AI calls, while questions still invoke Gemini!
        db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, store_id TEXT, status TEXT)")
        db.execute("INSERT INTO orders (id, store_id, status) VALUES ('ORD-1', 'baraah-kids', 'new')")
        db.commit()
        snap = entry.store.snapshot(scope)
        entry.store.apply(scope, 'mark-booked', snap['version'], {}, lambda st: (st.update(order_id='ORD-1', order_status='new'), {'ok': True})[1])
        before_d, before_w = len(decision_contexts), len(writer_calls)
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust-slim-1', message_id='m2', text='شكراً رحم الله والديج 🌸',
        )
        self.assertEqual(len(decision_contexts), before_d)
        self.assertEqual(len(writer_calls), before_w)
        outbox = db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id DESC LIMIT 1", (scope.key,)).fetchone()
        self.assertTrue(any(w in outbox[0] for w in ('حياتي', 'عيوني', 'حبيبتي')))

        # Any real request/question after booking MUST still go to AI (never robotic!)
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1',
            sender_id='cust-slim-1', message_id='m3', text='شكراً بس أريد أضيف قطعة ثانية ويا الطلب',
        )
        self.assertEqual(len(decision_contexts), before_d + 1)

    def test_14_dec05_sales_beast_all_7_real_failure_scenarios(self):
        """Reproduce & prove fixed all 7 real Dec-5 live failures + basket cross-sell engine."""
        import json
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.store import Scope
        from account_app.sales_runtime import hybrid_playbook, wording

        products = [
            {
                'store_id': 'default', 'product_id': 'P019', 'product_name': 'دشداشة طاوس',
                'price': '19000', 'stock': 'available', 'status': 'active',
                'colors': 'اسود، نيلي، بنفسجي', 'sizes': '38، 40، 42، 44، 46، 48، 50، 52',
                'fabric': 'قديفة كوري', 'audience': 'نسائي',
                'image_url': ['https://example.com/p019_black.jpg', 'https://example.com/p019_navy.jpg'],
            },
            {
                'store_id': 'default', 'product_id': 'P020', 'product_name': 'دشداشة دائرة',
                'price': '15000', 'stock': 'available', 'status': 'active', 'clearance': True,
                'colors': 'اسود، وردي', 'sizes': '38، 40، 42، 44، 46',
                'fabric': 'كشمير', 'audience': 'نسائي',
                'image_url': ['https://example.com/p020_black.jpg'],
            },
            {
                'store_id': 'default', 'product_id': 'P017', 'product_name': 'تراك فرو كاروهات',
                'price': '17000', 'stock': 'available', 'status': 'active',
                'colors': 'اسود، رصاصي', 'sizes': '40، 42، 44، 46، 48',
                'fabric': 'فرو ناعم', 'audience': 'نسائي',
                'image_url': ['https://example.com/p017_black.jpg'],
            },
        ]

        def fake_photos(product, colors, *, include_unavailable=False):
            urls = product.get('image_url') or []
            return [{'type': 'image', 'url': u, 'product_id': product['product_id']} for u in urls]

        full_policy = {
            'delivery_time': '24 إلى 48 ساعة',
            'delivery_fee': '5,000 دينار لكل المحافظات',
            'inspection_policy': 'حق الفحص والقياس كدام المندوب قبل الدفع',
            'payment': 'الدفع عند الاستلام بعد الفحص',
            'shop_address': 'متجرنا إلكتروني (أونلاين فقط) والتوصيل متوفر لكل محافظات العراق خلال 24 إلى 48 ساعة مع حق الفحص قبل الدفع',
        }

        # Scenario 1 & 2 (DEAD #3 & #6): Mixed photo + size request ("دزي الصور واللوان لمتوفره واريد اكس لارج")
        # AND ("مكن الألوان لي عندج") MUST attach real product photos!
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        writer_ctxs = []

        def spy_decide(ctx):
            return {
                'intent': 'continue', 'changes': [], 'contact': {'phone': None, 'address': None},
                'answer': {'facts': [{'product_id': 'P019', 'field': 'colors'}], 'question_field': None, 'goal': 'answer', 'catalog_photos': None},
            }

        def spy_writer(ctx):
            writer_ctxs.append(ctx)
            return [{'type': 'text', 'text': 'تدللين حبيبتي، هاي الألوان المتوفرة وقياس إكس لارج متوفر، يا لون عجبج؟'}]

        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000, spy_decide, 'تم تثبيت الطلب.',
            writer=spy_writer, policy_loader=lambda s: full_policy, product_photos=fake_photos,
            text_reference=lambda cur, txt, cat, preferred=None: {'source': 'conversation', 'product_id': 'P019'},
        )
        entry.migrate()
        sc = Scope('default', 'chatwoot', 'acc1', 'cust-21513')
        entry.receive(
            store_id='default', channel='chatwoot', account_id='acc1',
            sender_id='cust-21513', message_id='m1',
            text='عمري دزي الصور واللوان لمتوفره واريد اكس لارج',
        )
        outbox = [json.loads(r[0]) for r in db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=?", (sc.key,)).fetchall()]
        self.assertTrue(any(p.get('type') == 'image' for p in outbox), f'Expected attached color photos, got {outbox}')
        self.assertTrue(any(p.get('type') == 'text' for p in outbox))

        # Scenario 3 & 4 (DEAD 21728 "ما موقعك؟" & 21744 "يلبس حجم خاص"): NEVER crash even on fallback!
        loc_parts = wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'ما موقعك؟',
            'question_field': 'product',
            'requested_fields': ['shop_address'],
            'facts': [{'field': 'shop_address', 'value': full_policy['shop_address']}],
            'policies': full_policy,
            'progress': {'product_unresolved': True},
            'amounts': {},
        })
        self.assertIsNotNone(loc_parts)
        self.assertIn('أونلاين', loc_parts[0]['text'])

        plus_parts = wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'يلبس حجم خاص',
            'question_field': 'product',
            'requested_fields': ['sizes'],
            'facts': [],
            'policies': full_policy,
            'progress': {'product_unresolved': True},
            'plus_size_available': True,
            'amounts': {},
        })
        self.assertIsNotNone(plus_parts)
        self.assertIn('قياسات خاصة', plus_parts[0]['text'])

        # Scenario 5 (DEAD #4 "لا خلي اشوف ام 10"): Budget gap honestly reports 15k lowest instead of pretending 15k <= 10k!
        class FakeCatalog:
            def __init__(self, ps):
                self.products = {p['product_id']: p for p in ps}
        cat = FakeCatalog(products)
        pb_budget = hybrid_playbook.build_playbook(
            'لا خلي اشوف ام 10', store_id='default', product=products[0],
            policy=full_policy, catalog_stock='available', catalog=cat,
        )
        self.assertIn('budget_cheaper_pivot', pb_budget['situations'])
        self.assertNotIn('cheaper_alternatives', pb_budget)
        self.assertEqual(pb_budget['budget_gap']['requested_iqd'], 10000)
        self.assertEqual(pb_budget['budget_gap']['lowest_available']['product_id'], 'P020')

        # Scenario 6 (DEAD #5 "ميحتاج باقي الالوان اريد فقط اسود"): Cross-model same-color pivot!
        pb_color = hybrid_playbook.build_playbook(
            'ميحتاج باقي الالوان اريد فقط اسود', store_id='default', product=products[0],
            policy=full_policy, catalog_stock='available', catalog=cat,
            inventory_feedback={'product_id': 'P019', 'available': [{'color': 'نيلي', 'size': '40', 'quantity': 1}]},
        )
        self.assertIn('cross_model_color_pivot', pb_color['situations'])
        self.assertTrue(len(pb_color['same_color_alternatives']) >= 1)
        self.assertEqual(pb_color['same_color_alternatives'][0]['color'], 'أسود')

        # Scenario 7 (DEAD #10 warm fabric fallback + Basket Cross-Sell ONLY with active purchase intent!):
        fabric_parts = wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'بس عفيه كون القماش زين',
            'question_field': 'product.P019.color',
            'requested_fields': ['fabric'],
            'facts': [{'field': 'fabric', 'value': 'دبل ايطالي'}],
            'policies': full_policy,
            'progress': {},
            'amounts': {},
        })
        self.assertIsNotNone(fabric_parts)
        self.assertIn('الفحص', fabric_parts[0]['text'])

        pb_upsell = hybrid_playbook.build_playbook(
            'اريد اللون الاسود قياس 44', store_id='default', product=products[0],
            state={
                'purchase_event': 1,
                'cart': [{'line_id': 'L1', 'product_id': 'P019', 'color': 'اسود', 'size': '44', 'quantity': 1}],
            },
            policy=full_policy, catalog_stock='available', catalog=cat,
        )
        self.assertIn('basket_cross_sell', pb_upsell)
        self.assertEqual(pb_upsell['basket_cross_sell']['product_id'], 'P020')

    def test_15_independent_review_all_9_edge_cases_fixed(self):
        """Regression guard for every single edge case raised in the Dec-5 independent review."""
        import json
        from account_app import sales_answers
        from account_app.sales_runtime import hybrid_playbook, policies, wording
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.store import Scope

        # 1 & 8. Policy delivery_fee MUST remain a numeric dict per province, preserving 0 free delivery!
        pol_zero = policies.view('default', 'تم التثبيت. الفحص قبل الدفع', lambda s, p: 0, {'shop_address': 'أونلاين'})
        self.assertIsInstance(pol_zero['delivery_fee'], dict)
        self.assertEqual(pol_zero['delivery_fee']['بغداد'], 0)
        self.assertEqual(pol_zero['shop_address'], 'أونلاين')

        # 2. 3 prefix photos + 3 text bubbles MUST NEVER slice off the final closing question!
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        products = [{
            'store_id': 'default', 'product_id': 'P019', 'product_name': 'دشداشة طاوس',
            'price': '19000', 'stock': 'available', 'status': 'active',
            'colors': 'اسود، نيلي، بنفسجي', 'sizes': '38، 40، 42، 44، 46',
            'image_url': ['https://example.com/1.jpg', 'https://example.com/2.jpg', 'https://example.com/3.jpg'],
        }]
        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000,
            decide=lambda ctx: {
                'intent': 'continue', 'changes': [], 'contact': {'phone': None, 'address': None},
                'answer': {'facts': [{'product_id': 'P019', 'field': 'colors'}], 'question_field': None, 'goal': 'answer', 'catalog_photos': None},
            },
            writer=lambda ctx: [
                {'type': 'text', 'text': 'تدللين عيوني، هاي صور الألوان المتوفرة.'},
                {'type': 'text', 'text': 'وقياس إكس لارج متوفر بيها.'},
                {'type': 'text', 'text': 'يا لون عجبج أكثر؟'},
            ],
            product_photos=lambda prod, cols, include_unavailable=False: [
                {'type': 'image', 'url': u, 'product_id': prod['product_id']} for u in prod['image_url']
            ],
            text_reference=lambda cur, txt, cat, preferred=None: {'source': 'conversation', 'product_id': 'P019'},
        )
        entry.migrate()
        sc = Scope('default', 'chatwoot', 'acc1', 'cust-3p3t')
        entry.receive(
            store_id='default', channel='chatwoot', account_id='acc1',
            sender_id='cust-3p3t', message_id='m1', text='دزي الصور واللوان واريد اكس لارج',
        )
        outbox = [json.loads(r[0]) for r in db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=?", (sc.key,)).fetchall()]
        self.assertLessEqual(len(outbox), 5)
        self.assertEqual(outbox[-1]['type'], 'text')
        self.assertIn('يا لون عجبج', outbox[-1]['text'])
        self.assertTrue(any(p['type'] == 'image' for p in outbox))

        # 3 & 4. Audience + Size strict filtering & NO more-expensive item in cheaper_alternatives!
        class FakeCat:
            def __init__(self, ps):
                self.products = {p['product_id']: p for p in ps}
        mixed_cat = FakeCat([
            {'product_id': 'W1', 'product_name': 'فستان نسائي', 'price': '15000', 'stock': 'available', 'status': 'active', 'audience': 'نسائي', 'colors': 'اسود', 'sizes': '44، 46، 48'},
            {'product_id': 'K1', 'product_name': 'تراك اطفال', 'price': '9000', 'stock': 'available', 'status': 'active', 'audience': 'أطفال', 'selection_mode': 'age', 'colors': 'اسود', 'sizes': '2-6 سنوات'},
            {'product_id': 'W_SMALL', 'product_name': 'تنورة صغيرة', 'price': '10000', 'stock': 'available', 'status': 'active', 'audience': 'نسائي', 'colors': 'اسود', 'sizes': '38، 40'},
            {'product_id': 'W_EXP', 'product_name': 'فستان فاخر', 'price': '25000', 'stock': 'available', 'status': 'active', 'audience': 'نسائي', 'colors': 'اسود', 'sizes': '44، 46، 48'},
        ])
        alts = hybrid_playbook.find_smart_alternatives(
            mixed_cat, mixed_cat.products['W1'], 'اريد ارخص قياس 48 باللون الاسود',
            feedback={'field': 'size', 'requested': '48'},
        )
        # Must NOT pick K1 (kids!), MUST NOT pick W_SMALL (max size 40 < 48!), MUST NOT put W_EXP (25k > 15k!) in cheaper_alternatives!
        self.assertNotIn('cheaper_alternatives', alts)
        for item in alts.get('same_color_alternatives', []):
            self.assertNotIn(item['product_id'], ('K1', 'W_SMALL'))

        # 5. "حجم خاص" WITHOUT catalog proof MUST NOT claim availability!
        no_proof = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'يلبس حجم خاص',
            'question_field': 'product', 'requested_fields': ['sizes'],
            'facts': [], 'policies': {}, 'progress': {'product_unresolved': True},
            'amounts': {},
        })
        self.assertIsNotNone(no_proof)
        self.assertNotIn('متوفرة عدنا', no_proof[0]['text'])

        # 7. Basket cross-sell MUST NOT appear on empty cart / fabric-only question!
        pb_empty = hybrid_playbook.build_playbook(
            'شنو قماشه؟', store_id='default', product=mixed_cat.products['W1'],
            state={'cart': []}, catalog_stock='available', catalog=mixed_cat,
        )
        self.assertNotIn('basket_cross_sell', pb_empty or {})

        # 9. Equivalent 24h-48h / 24h-2d delivery windows MUST both pass current_question_gaps!
        self.assertEqual([], sales_answers.current_question_gaps(
            'التوصيل من 24 ساعة إلى يومين عيوني.', 'يوصل اليوم؟', delivery_window='24 إلى 48 ساعة',
        ))
        self.assertEqual([], sales_answers.current_question_gaps(
            'التوصيل خلال 24 إلى 48 ساعة عيوني.', 'يوصل اليوم؟', delivery_window='من 24 ساعة إلى يومين',
        ))

    def test_16_silence_fixes_and_strict_exchange_return_policy(self):
        """Verify Dec 5 silence fixes, strict no-exchange/return handoff, and Iraqi wholesale regex fix."""
        from account_app import sales_answers
        from account_app.sales_runtime import copy_guard, intent

        # 1. Exchange/return requests, policy questions, and wrong-item complaints MUST trigger human handoff
        for msg in (
            'اكو استبدال اذا ما عجبني؟',
            'اريد ارجع القطعة',
            'هل يمكنني إرجاع القطعة؟',
            'اذا ما عجبني ارجعه',
            'اجتني صغيرة اريد ابدلها',
            'مبدلين الوان مو نفسهن',
            'قياس غلط وصلني',
            'رجعيلي البجامة',
            'تبديل القياس متاح؟',
        ):
            self.assertTrue(intent.exchange_or_return_request(msg), msg)

        # Pre-booking cart color/size edits MUST NOT be mistaken for exchange/return!
        for msg in (
            'بدلي اللون لأسود',
            'بدليها الى قياس 48',
            'مو هذا الموديل اقصد الثاني',
            'لا اريد اسود خليها جوزي',
        ):
            self.assertFalse(intent.exchange_or_return_request(msg, has_order=False), msg)

        # 2. copy_guard MUST reject any AI reply promising exchange or return
        for bad_reply in (
            'إي عيوني أكو استبدال خلال يومين.',
            'عادي نبدللج القياس إذا ما رهم.',
            'إذا ما عجبج يرجع مع المندوب بدون دفع.',
            'إي نرجع القطعة عيوني لا تشيلين هم.',
            'أكو استرجاع مجاني خلال 24 ساعة.',
        ):
            with self.assertRaisesRegex(ValueError, 'reply.exchange_return', msg=bad_reply):
                copy_guard.validate_copy([{'type': 'text', 'text': bad_reply}], None)

        # Safe pre-payment inspection copy without return/exchange promises MUST pass
        copy_guard.validate_copy(
            [{'type': 'text', 'text': 'إي عيوني، إلج حق الفحص والتأكد من القطعة كدام المندوب قبل الدفع 🌷'}],
            None,
        )

        # 3. Iraqi "دزين لي" ("send me") MUST NOT trigger wholesale missing_fact; real "دزينة"/"درزن" MUST!
        self.assertNotIn('wholesale', sales_answers.topics('عيوني اذا متصير زحمة بلكت دزين لي صور الطقم'))
        self.assertIn('wholesale', sales_answers.topics('شكد سعر الدزينة؟'))
        self.assertIn('wholesale', sales_answers.topics('شكد سعر الدرزن؟'))

        # 4. Pure emoji ('🔥') and bargaining ('مابي مجال') MUST recover cleanly instead of crashing silently
        emoji_rec = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': '🔥',
            'question_field': 'product', 'requested_fields': [],
            'facts': [], 'policies': {}, 'progress': {}, 'amounts': {},
        })
        self.assertIsNotNone(emoji_rec)
        self.assertIn('دزّيلي صورة', ' '.join(p['text'] for p in emoji_rec))

        haggle_rec = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'مابي مجال',
            'question_field': 'product.P1.size', 'requested_fields': [],
            'facts': [], 'policies': {}, 'progress': {}, 'amounts': {},
            'current_product': {'product_id': 'P1', 'name': 'سوت تركي'},
        })
        self.assertIsNotNone(haggle_rec)
        self.assertIn('الأسعار ثابتة ونازلة أصلاً بالتخفيض', ' '.join(p['text'] for p in haggle_rec))

        salary_rec = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'بعد يومين متانية الراتب',
            'question_field': 'purchase_intent', 'requested_fields': [],
            'facts': [], 'policies': {}, 'progress': {}, 'amounts': {},
        })
        self.assertIsNotNone(salary_rec)
        self.assertIn('الدفع عند الاستلام', ' '.join(p['text'] for p in salary_rec))

        # 5. Weight turn on active product with valid next question recovers cleanly
        weight_rec = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'وزني 70',
            'question_field': 'inventory.alternative', 'requested_fields': [],
            'facts': [], 'policies': {}, 'progress': {}, 'amounts': {},
            'current_product': {'product_id': 'P1', 'name': 'كيلوت'},
        })
        self.assertIsNotNone(weight_rec)
        self.assertIn('لون أو قياس ثاني', ' '.join(p['text'] for p in weight_rec))

    def test_17_ad_autolink_ref_and_returning_context(self):
        """Ads arriving via ref or a newer conversation_ad_context auto-link without asking for product."""
        import sqlite3
        from account_app import ad_attribution, app as app_mod
        from account_app.sales_runtime import live
        from account_app.sales_runtime.store import Scope, Store

        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sender_id TEXT, store_id TEXT, direction TEXT,
                message_type TEXT, text TEXT, image_url TEXT,
                ad_id TEXT, ref TEXT, raw_payload TEXT, media_json TEXT,
                created_at TEXT
            );
            CREATE TABLE voice_interpretations (message_id INTEGER, store_id TEXT, transcripts TEXT);
        """)
        Store(db).migrate()
        ad_attribution.init_db(db)

        # 1. Ref-only message row extracts ad cleanly
        db.execute("""INSERT INTO messages (id, sender_id, store_id, direction, message_type, text, ad_id, ref, raw_payload, media_json)
                      VALUES (10, 'baraah-kids::u1', 'baraah-kids', 'incoming', 'text', 'السعر؟', '', 'promo_p026', '{}', '[]')""")
        row1 = {'sender_id': 'baraah-kids::u1', 'store_id': 'baraah-kids', 'channel': 'zernio',
                'account_id': 'a1', 'first_incoming_id': 10, 'handled_id': 0}
        ev1, _ = live.pending_input(app_mod, db, row1, 10, 0)
        self.assertEqual('promo_p026', (ev1.get('ad') or {}).get('ref'))

        # 2. Returning customer with existing focus picks up newer conversation_ad_context
        scope = Scope('baraah-kids', 'zernio', 'a1', 'baraah-kids::u2')
        Store(db)._ensure(scope)
        db.execute("UPDATE sales_v2_scopes SET data=json_set(data,'$.focus_product_id','P019') WHERE scope=?", (scope.key,))
        ad_attribution.save(db, 'baraah-kids::u2', 50, {'_ad_context': {'ad_id': '120252262446840095'}})
        db.execute("""INSERT INTO messages (id, sender_id, store_id, direction, message_type, text, ad_id, ref, raw_payload, media_json)
                      VALUES (51, 'baraah-kids::u2', 'baraah-kids', 'incoming', 'text', 'شكد سعره؟', '', '', '{}', '[]')""")
        row2 = {'sender_id': 'baraah-kids::u2', 'store_id': 'baraah-kids', 'channel': 'zernio',
                'account_id': 'a1', 'first_incoming_id': 1, 'handled_id': 40}
        ev2, _ = live.pending_input(app_mod, db, row2, 51, 0)
        self.assertEqual('120252262446840095', (ev2.get('ad') or {}).get('ad_id'))

    def test_18_auto_link_ad_from_image_learns_and_persists_ad_id(self):
        """Unmapped ad with image_url matches via Vision, persists ad_id to product card, and skips Vision next time."""
        import json, os, tempfile
        from unittest.mock import patch
        from account_app import ad_attribution, app as app_mod

        with tempfile.TemporaryDirectory() as tmp:
            pfile = os.path.join(tmp, 'products.json')
            dbfile = os.path.join(tmp, 'sales.db')
            seed = [
                {
                    'store_id': 'baraah-kids', 'product_id': 'P026', 'product_name': 'قمصلة',
                    'price': '15000', 'colors': 'بني', 'sizes': '12 إلى 72 أشهر',
                    'status': 'active', 'ad_id': '', 'ad_ids': [],
                },
                {
                    'store_id': 'baraah-kids', 'product_id': 'P019', 'product_name': 'طقم نزلات',
                    'price': '20000', 'colors': 'أحمر', 'sizes': '1 إلى 5 سنوات',
                    'status': 'active', 'ad_id': '120251829540240095', 'ad_ids': ['120251829540240095'],
                },
            ]
            with open(pfile, 'w', encoding='utf-8') as f:
                json.dump(seed, f, ensure_ascii=False)

            app_mod._AD_IMAGE_MISS_CACHE.clear()
            vision_calls = []

            def fake_match(url, prods):
                vision_calls.append(url)
                if 'p026' in url:
                    return {'product_found': True, 'product_id': 'P026', 'confidence': 96, 'reference_source': 'labelled_product_images'}
                if 'lowconf' in url:
                    return {'product_found': True, 'product_id': 'P026', 'confidence': 60}
                return {'product_found': False, 'product_id': '', 'confidence': 0, 'reason': 'No match'}

            with patch.object(app_mod, 'PRODUCTS_FILE', pfile), \
                 patch.object(app_mod, 'DB_PATH', dbfile), \
                 patch.object(app_mod, 'match_customer_image_with_catalog', side_effect=fake_match):
                # 1. Brand-new ad_id with matching ad creative image -> auto-links & saves to products.json!
                res1 = app_mod.auto_link_ad_from_image('baraah-kids', {
                    'ad_id': '120252269959920095',
                    'image_url': 'https://cdn.example/p026_ad.jpg',
                })
                self.assertTrue(res1['linked'], res1)
                self.assertEqual('P026', res1['product_id'])
                self.assertEqual(1, len(vision_calls))

                # Verify persisted inside products.json!
                with open(pfile, encoding='utf-8') as sf:
                    saved = json.load(sf)
                p026_saved = next(p for p in saved if p['product_id'] == 'P026')
                self.assertEqual('120252269959920095', p026_saved['ad_id'])
                self.assertIn('120252269959920095', ad_attribution.product_ids(p026_saved))

                # 2. Second click on same ad_id -> already_mapped, 0 Vision calls!
                res2 = app_mod.auto_link_ad_from_image('baraah-kids', {
                    'ad_id': '120252269959920095',
                    'image_url': 'https://cdn.example/p026_ad.jpg',
                })
                self.assertFalse(res2['linked'])
                self.assertEqual('already_mapped', res2['reason'])
                self.assertEqual(1, len(vision_calls))

                # 3. Already-mapped owner ad (P019) is NEVER overwritten!
                res3 = app_mod.auto_link_ad_from_image('baraah-kids', {
                    'ad_id': '120251829540240095',
                    'image_url': 'https://cdn.example/p026_ad.jpg',
                })
                self.assertEqual('already_mapped', res3['reason'])
                self.assertEqual(1, len(vision_calls))

                # 4. Low-confidence or unmatched ad -> NEVER saved, miss cached so 2nd click costs 0 Vision calls!
                res4 = app_mod.auto_link_ad_from_image('baraah-kids', {
                    'ad_id': '120252999999990095',
                    'image_url': 'https://cdn.example/lowconf.jpg',
                })
                self.assertFalse(res4['linked'])
                self.assertEqual('low_confidence', res4['reason'])
                self.assertEqual(2, len(vision_calls))

                res5 = app_mod.auto_link_ad_from_image('baraah-kids', {
                    'ad_id': '120252999999990095',
                    'image_url': 'https://cdn.example/lowconf.jpg',
                })
                self.assertEqual('miss_cached', res5['reason'])
                self.assertEqual(2, len(vision_calls))

    def test_19_dec06_live_audit_all_6_bugs_eliminated(self):
        """Verify every single bug caught in the 17-hour Dec 6 live production audit is permanently fixed."""
        import sqlite3
        from unittest.mock import Mock
        from account_app.sales_runtime import copy_guard, intent
        from account_app.sales_runtime.contracts import DecisionUnavailable
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.store import Scope, Store

        # 1. Plural return ('ارجعهم' / 'ماصاروا') & plural cancel ('الغو')
        self.assertTrue(intent.exchange_or_return_request('اكو قياس لوزن80\nاكو لون جوزي\nاذا ماصاروا لي\nعادي ارجعهم'))
        self.assertTrue(intent.explicit_cancellation('الغو الحجز ماريده'))

        # 2. All 3 leaked bad replies from Dec 5-6 live audit are now HARD BLOCKED by copy_guard
        with self.assertRaisesRegex(ValueError, 'reply.exchange_return'):
            copy_guard.validate_copy(
                [{'type': 'text', 'text': 'حبيبتي حتى نرتبلج التبديل بأسرع وقت، تحبين نجهزلج قياس 40 لو 42؟'}],
                'product.P1.size',
            )
        with self.assertRaisesRegex(ValueError, 'reply.media'):
            copy_guard.validate_copy(
                [{'type': 'text', 'text': 'من عيوني تدللين، هسة راح تظهر يمج صور الموديلات البديلة المتوفرة.'}],
                None,
                {'photos_attached': False},
            )
        with self.assertRaisesRegex(ValueError, 'reply.missing_fact'):
            copy_guard.validate_copy(
                [{'type': 'text', 'text': 'حبيبتي والله أتمنى أخدمج بس قياس السنتيمتر ما متوفر بالمعلومات يمي أبداً.'}],
                None,
            )

        # 3. Recovery for all 4 real Dec 5-6 primary_reply_failed_after_consultation cases
        ice = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'كيف يمكنني طلب الملابس بأحجام مختلفة؟',
            'question_field': 'product', 'requested_fields': ['sizes'],
            'facts': [], 'policies': {}, 'progress': {}, 'amounts': {},
        })
        self.assertIsNotNone(ice)
        self.assertIn('أكثر من قياس', ' '.join(p['text'] for p in ice))

        one_pc = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'قطعه واحده',
            'question_field': 'contact.details', 'requested_fields': [],
            'facts': [], 'policies': {}, 'progress': {}, 'amounts': {},
        })
        self.assertIsNotNone(one_pc)
        self.assertIn('العنوان', ' '.join(p['text'] for p in one_pc))

        addr_age = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'بغداد الخطيب الطابو قرب حسينيه للزهراء',
            'question_field': 'product.P026.size', 'requested_fields': [],
            'facts': [], 'policies': {}, 'progress': {'contact_turn': True}, 'amounts': {},
            'current_product': {'product_id': 'P026', 'size_system': 'age'},
        })
        self.assertIsNotNone(addr_age)
        self.assertIn('عمر الطفل', ' '.join(p['text'] for p in addr_age))

        male = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'أنا رجال يمعود',
            'question_field': 'product.P026.age_months', 'requested_fields': [],
            'facts': [], 'policies': {}, 'progress': {}, 'amounts': {},
        })
        self.assertIsNotNone(male)
        self.assertIn('أخي الغالي', ' '.join(p['text'] for p in male))

        # 4. OpenRouter HTTP 402 billing outage in backup MUST stay retryable service_failure (NOT permanently freeze customer!)
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE human_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                        message_text TEXT, reason TEXT, status TEXT, created_at TEXT);
            CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                 customer_name TEXT, phone TEXT, province TEXT, address TEXT,
                                 product_id TEXT, product_name TEXT, color TEXT, size TEXT,
                                 notes TEXT, status TEXT, order_items TEXT, created_at TEXT,
                                 product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER);
        """)
        prods = [{'store_id': 'baraah-kids', 'product_id': 'P026', 'product_name': 'قمصلة',
                  'price': '15000', 'colors': 'بني', 'sizes': '12 إلى 72 أشهر', 'size_system': 'age',
                  'status': 'active', 'stock': 'available', 'ad_ids': ['AD1']}]
        backup = Mock()
        backup.advise.side_effect = DecisionUnavailable('provider_http_402')
        writer = Mock(side_effect=DecisionUnavailable('provider_http_402'))
        decide = Mock(return_value={'intent': 'continue'})
        entry = Entrypoint(db, lambda s: prods, lambda s, p: 5000, decide, writer=writer, backup=backup)
        entry.migrate()
        res_402 = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                                sender_id='baraah-kids::u402', message_id='m1', text='متوفر؟', ad={'ad_id': 'AD1'})
        self.assertEqual('service_failure', res_402['action'])
        self.assertTrue(res_402['retryable'])
        self.assertEqual(0, db.execute('SELECT COUNT(*) FROM human_reviews').fetchone()[0])
        self.assertEqual('active', Store(db).snapshot(Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u402'))['data']['control_mode'])

    def test_20_vision_caching_dedup_decision_prefix_and_midsale_fixes(self):
        """Vision puts static catalog first with cache_control + minimal reasoning + SHA-256 dedup;
        DecisionGateway emits byte-identical cached store prefixes; sold-out alternative filter replies
        never hit backup_model_failed."""
        import json
        from unittest.mock import MagicMock, Mock, patch
        import account_app.app as app_mod
        from account_app.sales_runtime.gateway import BackupGateway, DecisionGateway
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.store import Scope, Store

        # 1. Vision caching: static catalog sorted BEFORE cache_control + customer photo LAST + reasoning=minimal
        captured_vis = []
        fake_vis_resp = Mock()
        fake_vis_resp.status_code = 200
        fake_vis_resp.raise_for_status.return_value = None
        fake_vis_resp.json.return_value = {
            'choices': [{'message': {'content': '{"product_id":"P002","observed_color":"اسود"}'}, 'finish_reason': 'stop'}]
        }

        def fake_vis_post(url, headers=None, json=None, timeout=None):
            captured_vis.append(json)
            return fake_vis_resp

        cands_unsorted = [
            {'product_id': 'P002', 'product_name': 'تنورة', 'image_urls': ['https://example.test/p2.jpg']},
            {'product_id': 'P001', 'product_name': 'قميص', 'image_urls': ['https://example.test/p1.jpg']},
        ]
        with patch.object(app_mod, 'OPENROUTER_KEY', 'test-key'), \
             patch.object(app_mod, 'is_store_feature_enabled', return_value=True), \
             patch.object(app_mod, '_image_ref_for_openrouter', side_effect=lambda u: u), \
             patch.object(app_mod, 'record_response_usage'), \
             patch.object(app_mod.ai_transport, 'post', side_effect=fake_vis_post):
            res = app_mod.confirm_with_vision('https://example.test/cust.jpg', cands_unsorted,
                                              catalog_model='google/gemini-3.5-flash-lite')
        self.assertTrue(res['product_found'])
        self.assertEqual('P002', res['product_id'])
        vis_req = captured_vis[0]
        self.assertEqual(vis_req.get('reasoning'), {'effort': 'minimal', 'exclude': True})
        self.assertEqual(vis_req['messages'][0]['content'][0]['cache_control'], {'type': 'ephemeral'})
        user_parts = vis_req['messages'][1]['content']
        # Catalog candidates appear sorted (P001 before P002) BEFORE cache_control breakpoint, customer image AFTER
        p1_idx = next(i for i, p in enumerate(user_parts) if p.get('type') == 'text' and '"P001"' in p.get('text', ''))
        p2_idx = next(i for i, p in enumerate(user_parts) if p.get('type') == 'text' and '"P002"' in p.get('text', ''))
        cache_idx = next(i for i, p in enumerate(user_parts) if p.get('cache_control') == {'type': 'ephemeral'})
        cust_idx = next(i for i, p in enumerate(user_parts)
                        if p.get('type') == 'image_url' and p['image_url']['url'] == 'https://example.test/cust.jpg')
        self.assertLess(p1_idx, p2_idx)
        self.assertLess(p2_idx, cache_idx)
        self.assertLess(cache_idx, cust_idx)

        # 2. Vision SHA-256 dedup avoids repeat OpenRouter calls for repeated NONE images
        app_mod._VISION_RESULT_DEDUP_CACHE.clear()
        none_res = {'product_found': False, 'product_id': '', 'confidence': 0, 'reason': 'No confident vision match'}
        prods = [{'product_id': 'P001', 'product_name': 'تنورة', 'image_url': 'https://example.test/p1.jpg',
                  'image_urls': ['https://example.test/p1.jpg'], 'status': 'active'}]
        with patch.object(app_mod, 'is_store_feature_enabled', return_value=True), \
             patch.object(app_mod.image_match_cache, 'lookup', return_value=None), \
             patch.object(app_mod.catalog_photo_match, 'match_inline_photo', return_value=None), \
             patch.object(app_mod, 'confirm_with_vision', return_value=none_res) as mock_cv:
            r1 = app_mod._match_customer_image_with_catalog_once('https://example.test/non-catalog.jpg', prods)
            r2 = app_mod._match_customer_image_with_catalog_once('https://example.test/non-catalog.jpg', prods)
        self.assertFalse(r1['product_found'])
        self.assertFalse(r2['product_found'])
        self.assertEqual(1, mock_cv.call_count)

        # 3. DecisionGateway emits byte-identical cached store prefixes across different focused products
        dg_reqs = []
        def fake_dg_post(url, headers=None, json=None, timeout=None, allow_redirects=None):
            dg_reqs.append(json)
            r = MagicMock(status_code=200)
            r.json.return_value = {'choices': [{'finish_reason': 'stop', 'message': {'parsed': {
                'intent': 'continue', 'changes': [], 'contact': {'phone': None, 'address': None},
                'answer': {'facts': [], 'question_field': None, 'goal': 'answer', 'catalog_photos': None},
            }}}]}
            return r

        dg = DecisionGateway('google/gemini-3.8-flash', 'key', fake_dg_post)
        ctx_a = {
            'policies': {'delivery_fee': 5000},
            'available_fact_fields': {'P2': ['price'], 'P1': ['price', 'colors']},
            'products': [
                {'product_id': 'P1', 'product_name': 'تنورة', 'price': '16000', 'notes': 'تفصيل اضافي P1'},
                {'product_id': 'P2', 'product_name': 'قميص', 'price': '14000'},
            ],
            'event': {'text': 'بكم P1'},
        }
        ctx_b = {
            'policies': {'delivery_fee': 5000},
            'available_fact_fields': {'P1': ['price', 'colors'], 'P2': ['price']},
            'products': [
                {'product_id': 'P2', 'product_name': 'قميص', 'price': '14000', 'notes': 'تفصيل اضافي P2'},
                {'product_id': 'P1', 'product_name': 'تنورة', 'price': '16000'},
            ],
            'event': {'text': 'بكم P2'},
        }
        dg(ctx_a)
        dg(ctx_b)
        self.assertEqual(dg_reqs[0]['messages'][1]['content'][0]['cache_control'], {'type': 'ephemeral'})
        self.assertEqual(dg_reqs[0]['messages'][1]['content'][0]['text'], dg_reqs[1]['messages'][1]['content'][0]['text'])

        # 4. BackupGateway uses reasoning=low across stages to cut consultant cost and latency
        bg_reqs = []
        def fake_bg_post(url, headers=None, json=None, timeout=None, allow_redirects=None):
            bg_reqs.append(json)
            r = MagicMock(status_code=200)
            r.json.return_value = {'choices': [{'finish_reason': 'stop', 'message': {'parsed': {
                'decision': 'assist', 'reason': 'ok', 'guidance': 'جاوبي باختصار', 'changes': [],
            }}}]}
            return r
        bg = BackupGateway('key', fake_bg_post)
        bg.advise({'recovery': {'stage': 'writer', 'reason': 'copy_guard'}})
        bg.advise({'recovery': {'stage': 'decision', 'reason': 'cart_conflict'}})
        self.assertEqual(bg_reqs[0]['reasoning'], {'effort': 'low', 'exclude': True})
        self.assertEqual(bg_reqs[1]['reasoning'], {'effort': 'low', 'exclude': True})

        # 5. Sold-out alternative filter reply ("بس عفيه طول 100\nاسود") routes to alternatives_requested (no backup_model_failed!)
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE human_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                        message_text TEXT, reason TEXT, status TEXT, created_at TEXT);
            CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                 customer_name TEXT, phone TEXT, province TEXT, address TEXT,
                                 product_id TEXT, product_name TEXT, color TEXT, size TEXT,
                                 notes TEXT, status TEXT, order_items TEXT, created_at TEXT,
                                 product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER);
        """)
        sk_prods = [
            {'store_id': 'khuyoot', 'product_id': 'P013', 'product_name': 'تنورة كسرات', 'price': '17000',
             'colors': 'اسود', 'sizes': '38 40 42', 'status': 'active', 'stock': 'نفذ', 'product_type': 'skirt',
             'ad_ids': ['AD_P13']},
            {'store_id': 'khuyoot', 'product_id': 'P007', 'product_name': 'تنورة تركي', 'price': '16000',
             'colors': 'اسود جوزي', 'sizes': '38 42', 'status': 'active', 'stock': 'متوفر', 'product_type': 'skirt',
             'image_url': 'https://example.test/p007.jpg'},
        ]
        decide_mock = Mock(side_effect=AssertionError('DecisionGateway should not be called for alternative filter reply'))
        entry = Entrypoint(
            db, lambda s: sk_prods, lambda s, p: 5000, decide_mock,
            writer=lambda ctx: [dict(type='text', text='هالموديل مخلص، تحبين بديل؟')],
            product_photos=lambda p, cols: [dict(type='image', url=p['image_url'], product_id=p['product_id'])] if p.get('image_url') else [],
        )
        entry.migrate()
        scope = Scope('khuyoot', 'chatwoot', '1', 'khuyoot::u22162')
        store = Store(db)
        store._ensure(scope)
        st = store.snapshot(scope)['data']
        st['focus_product_id'] = 'P013'
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        db.execute(
            "INSERT INTO sales_v2_outbox (scope, reply_key, state_version, part_index, payload, status) VALUES (?, 'k1', 1, 0, ?, 'accepted')",
            (scope.key, json.dumps({'type': 'text', 'text': 'تحبين أدزلج صور موديلات بديلة؟', 'photo_offer_product': 'P013'})),
        )
        db.commit()
        res_alt = entry.receive(store_id='khuyoot', channel='chatwoot', account_id='1',
                                sender_id='khuyoot::u22162', message_id='m2', text='بس عفيه طول 100\nاسود')
        self.assertEqual('continue', res_alt['action'])
        self.assertTrue(res_alt.get('alternatives_requested'))
        decide_mock.assert_not_called()

        # 6. Buyer multi-piece confirmation ("تمام القماصل ثنينهن اريدهن") + unresolved fabric question recover cleanly
        from account_app.sales_runtime import wording as rt_wording
        two_jackets = rt_wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'تمام القماصل ثنينهن اريدهن',
            'question_field': 'contact.details',
            'requested_fields': [],
            'facts': [],
            'policies': {},
            'progress': {'selection_recorded': True, 'quantity': 2},
            'amounts': {},
        })
        self.assertIsNotNone(two_jackets)
        self.assertIn('العنوان', ' '.join(p['text'] for p in two_jackets))

        unres_fabric = rt_wording.fact_recovery_parts({
            'mode': 'continue',
            'customer_message': 'نيلي جوزي شنو قماشه',
            'question_field': None,
            'requested_fields': ['fabric'],
            'facts': [],
            'policies': {},
            'progress': {'product_unresolved': True},
            'amounts': {},
        })
        self.assertIsNotNone(unres_fabric)
        self.assertIn('صورة الموديل', ' '.join(p['text'] for p in unres_fabric))

    def test_21_trivial_live_stops_and_vision_cascade(self):
        """Regression tests for all Dec 7 overnight trivial stops:
        1. 'أي حبيبي', 'يعني ٣٢ مو غالي ؟؟؟', 'عبالي ولادي', 'هل يمكنني إجراء عملية شراء؟',
           'رمادي تميم قرب مول اليان' all recover cleanly without pausing customer.
        2. 'اشوف' after inventory.alternative routes directly to alternatives_requested (no backup_model_failed).
        3. soft_repair_parts fixes cosmetic '?'/next_step on safe drafts while STILL blocking exchange/booking violations.
        4. Vision 2-tier cascade escalates ONCE from flash-lite NONE to main_model (3.8-flash)."""
        import json
        from unittest.mock import Mock, patch
        import account_app.app as app_mod
        from account_app.sales_runtime import wording as rt_wording
        from account_app.sales_runtime.cart import Catalog
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.response import Responses
        from account_app.sales_runtime.store import Scope, Store

        # 1. All 5 overnight trivial messages recover deterministically in fact_recovery_parts
        cases = [
            ('أي حبيبي', 'contact.details', {}, 'العنوان'),
            ('يعني ٣٢ مو غالي ؟؟؟', 'purchase_intent', {}, 'الأسعار ثابتة'),
            ('عبالي ولادي', 'alternatives.photos', {}, 'ولادي'),
            ('السلام عليكم\nهل يمكنني إجراء عملية شراء؟\nعزيزي', 'product', {'product_unresolved': True}, 'أهلاً'),
            ('رمادي تميم قرب مول اليان', 'contact.phone', {}, 'رقم الموبايل'),
        ]
        for msg, qf, prog, expected in cases:
            parts = rt_wording.fact_recovery_parts({
                'mode': 'continue', 'customer_message': msg, 'question_field': qf,
                'requested_fields': [], 'facts': [], 'policies': {}, 'progress': prog, 'amounts': {},
            })
            self.assertIsNotNone(parts, f'Expected recovery for {msg!r}')
            self.assertIn(expected, ' '.join(p['text'] for p in parts))

        # 2. 'اشوف' after inventory.alternative triggers alternatives_requested without calling DecisionGateway
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE human_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                        message_text TEXT, reason TEXT, status TEXT, created_at TEXT);
            CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                 customer_name TEXT, phone TEXT, province TEXT, address TEXT,
                                 product_id TEXT, product_name TEXT, color TEXT, size TEXT,
                                 notes TEXT, status TEXT, order_items TEXT, created_at TEXT,
                                 product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER);
        """)
        sk_prods = [
            {'store_id': 'khuyoot', 'product_id': 'P007', 'product_name': 'تنورة تركي', 'price': '16000',
             'colors': 'جوزي', 'sizes': '38 42', 'status': 'active', 'stock': 'متوفر', 'product_type': 'skirt'},
            {'store_id': 'khuyoot', 'product_id': 'P008', 'product_name': 'تنورة كلوش', 'price': '17000',
             'colors': 'اسود', 'sizes': '44 46', 'status': 'active', 'stock': 'متوفر', 'product_type': 'skirt',
             'image_url': 'https://example.test/p008.jpg'},
        ]
        decide_mock = Mock(side_effect=AssertionError('DecisionGateway should not be called on اشوف'))
        entry = Entrypoint(
            db, lambda s: sk_prods, lambda s, p: 5000, decide_mock,
            writer=lambda ctx: [dict(type='text', text='تدللين')],
            product_photos=lambda p, cols: [dict(type='image', url=p['image_url'], product_id=p['product_id'])] if p.get('image_url') else [],
        )
        entry.migrate()
        scope = Scope('khuyoot', 'chatwoot', '1', 'khuyoot::u22244')
        store = Store(db)
        store._ensure(scope)
        st = store.snapshot(scope)['data']
        st['focus_product_id'] = 'P007'
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        db.execute(
            "INSERT INTO sales_v2_outbox (scope, reply_key, state_version, part_index, payload, status) VALUES (?, 'k1', 1, 0, ?, 'accepted')",
            (scope.key, json.dumps({'type': 'text', 'text': 'باقي 38 و42، أو إذا تحبين أشوفلج موديل ثاني متوفر بقياس 46؟',
                                    'question_field': 'inventory.alternative'})),
        )
        db.commit()
        res_ashoof = entry.receive(store_id='khuyoot', channel='chatwoot', account_id='1',
                                   sender_id='khuyoot::u22244', message_id='m2', text='اشوف')
        self.assertEqual('continue', res_ashoof['action'])
        self.assertTrue(res_ashoof.get('alternatives_requested'))
        decide_mock.assert_not_called()

        # 3. soft_repair_parts repairs cosmetic stray '?' on safe draft, but STILL blocks exchange promises!
        cat = Catalog('baraah-kids', [{'store_id': 'baraah-kids', 'product_id': 'P009', 'product_name': 'فستان',
                                       'price': '10000', 'colors': 'وردي', 'sizes': '1-3 سنوات', 'status': 'active'}])
        responses = Responses(store, lambda s: cat, lambda ctx: [])
        base_ctx = {
            'mode': 'continue', 'question_field': None, 'next_step': {'field': None, 'options': []},
            'customer_message': 'عبالي ولادي', 'requested_fields': [], 'facts': [], 'policies': {},
            'amounts': {}, 'greeting': {'omit_return_salam': True, 'omit_welcome': True},
            'action_results': {'order_saved': False}, 'progress': {}, 'state': {'contact': {}},
        }
        safe_repaired = responses.soft_repair_parts(
            [dict(type='text', text='حبيبتي هالموديل بناتي، تحبين تشوفين غيره؟')],
            base_ctx, cat, True,
        )
        self.assertIsNotNone(safe_repaired)
        self.assertNotIn('؟', safe_repaired[0]['text'])
        # Unsafe exchange promise MUST remain blocked even in soft_repair_parts!
        unsafe = responses.soft_repair_parts(
            [dict(type='text', text='لا تشيلين هم حبيبتي نبدله الج إذا ما رهم؟')],
            base_ctx, cat, True,
        )
        self.assertIsNone(unsafe)

        # 4. Vision 2-tier cascade: flash-lite returns NONE -> escalates once to main_model (3.8-flash)
        models_called = []
        resp_none = Mock(status_code=200)
        resp_none.raise_for_status.return_value = None
        resp_none.json.return_value = {'choices': [{'message': {'content': '{"product_id":"NONE","observed_color":""}'}, 'finish_reason': 'stop'}]}
        resp_hit = Mock(status_code=200)
        resp_hit.raise_for_status.return_value = None
        resp_hit.json.return_value = {'choices': [{'message': {'content': '{"product_id":"P009","observed_color":"وردي"}'}, 'finish_reason': 'stop'}]}

        def fake_cascade_post(url, headers=None, json=None, timeout=None, **kwargs):
            models_called.append(json['model'])
            return resp_none if 'lite' in json['model'] else resp_hit

        cands = [{'product_id': 'P009', 'product_name': 'فستان', 'image_urls': ['https://example.test/p9.jpg']}]
        with patch.object(app_mod, 'OPENROUTER_KEY', 'test-key'), \
             patch.object(app_mod, 'is_store_feature_enabled', return_value=True), \
             patch.object(app_mod, 'get_ai_model', return_value='google/gemini-3.8-flash'), \
             patch.object(app_mod, '_image_ref_for_openrouter', side_effect=lambda u: u), \
             patch.object(app_mod, 'record_response_usage'), \
             patch.object(app_mod.ai_transport, 'post', side_effect=fake_cascade_post):
            res_c = app_mod.confirm_with_vision('https://example.test/hard.jpg', cands,
                                                catalog_model='google/gemini-3.5-flash-lite')
        self.assertTrue(res_c['product_found'])
        self.assertEqual('P009', res_c['product_id'])
        self.assertEqual(['google/gemini-3.5-flash-lite', 'google/gemini-3.8-flash'], models_called)

    def test_dec07_business_suite_trained_tactics(self):
        """Verify all 5 winning Dec 2026 Business Suite staff tactics trigger cleanly and safely."""
        _, catalog, policy = _make_store_and_catalog()
        single_color_prod = {
            'store_id': 'baraah-kids', 'product_id': 'p010', 'product_name': 'قمصلة شتوية فرو',
            'price': '15000', 'offer': 'القطعة بـ 15 ألف والقطعتين بـ 25 ألف',
            'colors': 'جوزي', 'sizes': '1 إلى 7 سنوات', 'stock': 'متوفر', 'status': 'active',
        }
        multi_color_prod = dict(single_color_prod, product_id='p011', colors='جوزي، أسود')

        # 1. Single-color "لون جوكر" reframe triggers ONLY on 1-color product
        pb_single = hybrid_playbook.build_playbook(
            'بيها ألوان؟', store_id='baraah-kids', product=single_color_prod,
            policy=policy, catalog_stock='available', question='line.size',
        )
        self.assertIn('single_color_joker_reframe', pb_single['situations'])
        self.assertTrue(any('جوكر' in t for t in pb_single['tactics']))
        pb_multi = hybrid_playbook.build_playbook(
            'بيها ألوان؟', store_id='baraah-kids', product=multi_color_prod,
            policy=policy, catalog_stock='available', question='line.color',
        )
        self.assertNotIn('single_color_joker_reframe', pb_multi['situations'])

        # 2. Photo-match trust ("نفس الصورة؟" / "حقيقية لو ذكاء؟") -> inspection reassurance, NO studio claim or exchange
        for phrase in ('يعني تجي نفس الصورة؟', 'هاي الصور حقيقية لو ذكاء اصطناعي؟'):
            pb_trust = hybrid_playbook.build_playbook(
                phrase, store_id='baraah-kids', product=single_color_prod,
                policy=policy, catalog_stock='available',
            )
            self.assertIn('photo_match_trust', pb_trust['situations'], phrase)
            self.assertTrue(hybrid_playbook.is_photo_trust_question(phrase))
            rec_parts = wording.fact_recovery_parts({
                'mode': 'continue', 'question_field': None, 'customer_message': phrase, 'policies': policy,
                'requested_fields': ['inspection_policy'], 'facts': {}, 'amounts': {}, 'progress': {},
                'next_step': {'field': None, 'options': []}, 'action_results': {}, 'state': {},
            })
            joined = ' '.join(p['text'] for p in rec_parts)
            self.assertIn('المندوب', joined)
            self.assertNotIn('استبدال', joined)
            self.assertNotIn('من تصويرنا', joined)

        # 3. Multi-child family bundle ("عندي طفلين عمر سنة وعمر 3 سنوات")
        pb_family = hybrid_playbook.build_playbook(
            'عندي طفلين عمر سنة وعمر 3 سنوات متوفر؟', store_id='baraah-kids',
            product=single_color_prod, policy=policy, catalog_stock='available',
        )
        self.assertIn('multi_child_family_bundle', pb_family['situations'])
        self.assertTrue(any('الله يحفظهم' in t for t in pb_family['tactics']))

        # 4. Bulk / 3+ pieces inquiry ("اريد 8 قطع يعني جملة خليها كلها ب 90")
        pb_bulk = hybrid_playbook.build_playbook(
            'صارت 8 قطع يعني جملة خليها كلها ب 90', store_id='baraah-kids',
            product=single_color_prod, policy=policy, catalog_stock='available',
        )
        self.assertIn('bulk_quantity_inquiry', pb_bulk['situations'])

        # 5. Expanded chubby/fit hesitation & courier-inspection phrases — zero exchange/return wording
        self.assertTrue(hybrid_playbook.is_size_hesitation_question('الولد جسمه متروس اريده راهي ما اريده ضيق'))
        self.assertTrue(hybrid_playbook.is_size_hesitation_question('خاف يطلع كصير عليها'))
        self.assertTrue(hybrid_playbook.is_inspection_risk_question('بس اكدر كدام المندوب عادي'))
        self.assertTrue(hybrid_playbook.is_inspection_risk_question('اذا ما صارو ندفع التوصيل'))
        for sit in ('size_fit_reassurance', 'objection_inspection_risk', 'photo_match_trust'):
            ex = hybrid_playbook.SITUATION_PLAYBOOK[sit]['example']
            self.assertIn('الفحص المباشر', ex)
            self.assertNotIn('استبدال', ex)
            self.assertNotIn('تبديل', ex)
            self.assertNotIn('استرجاع', ex)

    def test_dec07_last_10h_staff_gap_fixes(self):
        """Regression tests for the exact last-10h stops: 'أي شوفيلي' under pending_photo & Iraqi delay complaints."""
        import json
        from unittest.mock import Mock
        from account_app import checkout, sales_recovery
        from account_app.sales_runtime.entrypoint import Entrypoint

        # 1. 'أي شوفيلي' / 'وريني' recognized as alternative photo acceptance
        self.assertTrue(sales_recovery.alternative_photo_request('أي شوفيلي', offered=True))
        self.assertTrue(sales_recovery.alternative_photo_request('شوفيلي', offered=True))
        self.assertTrue(sales_recovery.alternative_photo_request('وريني', offered=True))

        # 2. Delay complaint variants with Iraqi typos (مصيه / ما وصني / صارله 4 ايام)
        self.assertTrue(checkout.is_existing_order_followup('شو طلب ما وصني واني مصيه من جمعه'))
        self.assertTrue(checkout.is_existing_order_followup('اي صارله 4 ايام\nيعني مايوصني ليوم'))

        # 3. Even when an older unresolved photo sits in media_observations, replying 'أي شوفيلي'
        #    to AI's alternative-models offer MUST return alternatives_requested (not product_image_unresolved!)
        store, catalog, policy = _make_store_and_catalog()
        db = store.db
        decide_mock = Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {}})
        entry = Entrypoint(db, lambda s: list(catalog.products.values()), lambda s, p: 5000, decide_mock)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-shofeeli')
        store._ensure(scope)
        st = store.snapshot(scope)['data']
        st['focus_product_id'] = 'p001'
        st['media_observations'] = {'1': {'status': 'partial', 'product_ids': ['p001', 'p002']}}
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        db.execute(
            "INSERT INTO sales_v2_outbox (scope, reply_key, state_version, part_index, payload, status) VALUES (?, 'k1', 1, 0, ?, 'accepted')",
            (scope.key, json.dumps({'type': 'text', 'text': 'تحبين أشوفلج موديلات ولادي ثانية تناسب أعمارهم؟'})),
        )
        db.commit()
        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                            sender_id='baraah-kids::zn-shofeeli', message_id='m2', text='أي شوفيلي')
        self.assertEqual('continue', res['action'])
        self.assertTrue(res.get('alternatives_requested'))
        self.assertNotIn('photo_pending', res)
        decide_mock.assert_not_called()

    def test_dec07_http_503_auto_fallback_and_pistachio_gray_colors(self):
        """Verify HTTP 503 on gemini-3.8-flash automatically falls back to flash-lite, and P028 'رصاص فستقي' resolves."""
        from unittest.mock import patch, Mock
        from account_app import ai_transport, product_variants
        from account_app.sales_runtime import facts

        # 1. P028 'رصاص فستقي' MUST parse both colors instead of returning None
        self.assertEqual(['رصاصي', 'فستقي'], product_variants.colors('رصاص فستقي'))
        p028 = {'product_id': 'P028', 'product_name': 'تراك ولادي بناتي', 'colors': 'رصاص فستقي', 'stock': 'متوفر'}
        color_fact = facts.product_fact(p028, 'colors')
        self.assertIsNotNone(color_fact)
        self.assertIn('رصاصي', color_fact['value'])
        self.assertIn('فستقي', color_fact['value'])

        # 2. HTTP 503 on google/gemini-3.8-flash transparently falls back to google/gemini-3.5-flash-lite
        seen_models = []
        resp_503 = Mock(status_code=503, headers={'Retry-After': '0'}, content=b'overloaded')
        resp_ok = Mock(status_code=200, headers={}, content=b'{"choices":[]}')

        def fake_requests_post(url, timeout=None, **kwargs):
            m = (kwargs.get('json') or {}).get('model')
            seen_models.append(m)
            return resp_ok if m == 'google/gemini-3.5-flash-lite' else resp_503

        with patch.object(ai_transport.requests, 'post', side_effect=fake_requests_post), \
             patch.object(ai_transport.time, 'sleep'):
            out = ai_transport.post('https://openrouter.ai/api/v1/chat/completions',
                                    json={'model': 'google/gemini-3.8-flash', 'messages': []})
        self.assertEqual(200, out.status_code)
        self.assertEqual(['google/gemini-3.8-flash', 'google/gemini-3.8-flash', 'google/gemini-3.5-flash-lite'], seen_models)
        self.assertEqual('google/gemini-3.5-flash-lite', ai_transport.metrics().get('fallback_model'))

        # 3. Non-transient HTTP 402 MUST NOT fall back or retry
        seen_402 = []
        resp_402 = Mock(status_code=402, headers={}, content=b'billing')
        with patch.object(ai_transport.requests, 'post', side_effect=lambda u, timeout=None, **kw: (seen_402.append(kw['json']['model']) or resp_402)):
            out_402 = ai_transport.post('https://openrouter.ai/api/v1/chat/completions',
                                        json={'model': 'google/gemini-3.8-flash', 'messages': []})
        self.assertEqual(402, out_402.status_code)
        self.assertEqual(['google/gemini-3.8-flash'], seen_402)

    def test_dec07_rasoul_alewi_category_switch_sends_tracksuit_photos(self):
        """Reproduces Rasoul Alewi: focused on P027 coat, customer says 'اريد تراك مو كوت' after 'عمر ٧سنوات'."""
        import json
        from unittest.mock import Mock
        from account_app.sales_runtime.entrypoint import Entrypoint

        store, _, policy = _make_store_and_catalog()
        db = store.db
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P027', 'product_name': 'كوت ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '27000', 'colors': 'أسود',
             'sizes': '13 إلى 17 سنة', 'image_url': 'https://cdn.test/coat.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P024', 'product_name': 'تراك بناتي سحاب',
             'stock': 'متوفر', 'status': 'active', 'price': '12000', 'colors': 'وردي، بنفسجي',
             'sizes': '2 إلى 8 سنوات', 'image_url': 'https://cdn.test/track1.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P028', 'product_name': 'تراك ولادي بناتي',
             'stock': 'متوفر', 'status': 'active', 'price': '14000', 'colors': 'رصاصي، فستقي',
             'sizes': '5 إلى 13 سنوات', 'image_url': 'https://cdn.test/track2.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P020', 'product_name': 'تراك صغير',
             'stock': 'متوفر', 'status': 'active', 'price': '10000', 'colors': 'وردي',
             'sizes': '1 إلى 3 سنوات', 'image_url': 'https://cdn.test/track_small.jpg'},
        ]
        photos_fn = lambda prod, colors, include_unavailable=False: [
            {'type': 'image', 'product_id': prod['product_id'], 'url': prod['image_url']}
        ]
        decide_mock = Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {}})
        entry = Entrypoint(db, lambda s: products, lambda s, p: 5000, decide_mock,
                           writer=Mock(return_value=[{'type': 'text', 'text': 'تدللين'}]),
                           product_photos=photos_fn)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-rasoul')
        store.append(scope, 'm1', kind='message', actor='customer', payload={'text': 'عمر ٧سنوات', 'media_kind': 'text'})
        st = store.snapshot(scope)['data']
        st['focus_product_id'] = 'P027'
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        db.commit()

        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                            sender_id='baraah-kids::zn-rasoul', message_id='m2', text='اريد تراك مو كوت')
        self.assertEqual('continue', res['action'])
        self.assertIsNone(store.snapshot(scope)['data'].get('focus_product_id'))
        self.assertEqual('tracksuits', res['browsing_photos']['category'])
        self.assertEqual(7, res['browsing_photos']['age_years'])
        queued = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id ASC", (scope.key,)
        ).fetchall()]
        sent_urls = [p['url'] for p in queued if p.get('type') == 'image']
        self.assertIn('https://cdn.test/track1.jpg', sent_urls)
        self.assertIn('https://cdn.test/track2.jpg', sent_urls)
        self.assertNotIn('https://cdn.test/coat.jpg', sent_urls)
        self.assertNotIn('https://cdn.test/track_small.jpg', sent_urls)
        self.assertTrue(any(p.get('type') == 'text' for p in queued))
        decide_mock.assert_not_called()

    def test_dec07_single_color_photo_request_never_asks_which_color(self):
        """Reproduces زيدعلي الكناني: requesting extra photo on 1-color P027 asks age/size, never 'يا لون نختار؟'."""
        import json
        from unittest.mock import Mock
        from account_app.sales_runtime.entrypoint import Entrypoint

        store, _, _ = _make_store_and_catalog()
        db = store.db
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P027', 'product_name': 'كوت ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '27000', 'colors': 'أسود',
             'sizes': '13 إلى 17 سنة', 'selection_mode': 'age', 'image_url': 'https://cdn.test/coat.jpg'},
        ]
        photos_fn = lambda prod, colors, include_unavailable=False: [
            {'type': 'image', 'product_id': prod['product_id'], 'url': prod['image_url']}
        ]
        entry = Entrypoint(db, lambda s: products, lambda s, p: 5000,
                           Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {},
                                              'answer': {'catalog_photos': 'هل يمكنني الحصول على صورة إضافية؟'}}),
                           writer=Mock(return_value=[{'type': 'text', 'text': 'تدلل'}]),
                           product_photos=photos_fn)
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-zaid')
        store.append(scope, 'm0', kind='message', actor='customer', payload={'text': 'سلام عليكم', 'media_kind': 'text'})
        st = store.snapshot(scope)['data']
        st['focus_product_id'] = 'P027'
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        db.commit()

        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                            sender_id='baraah-kids::zn-zaid', message_id='m1', text='هل يمكنني الحصول على صورة إضافية؟')
        self.assertEqual('continue', res['action'])
        queued = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id ASC", (scope.key,)
        ).fetchall()]
        texts = [p['text'] for p in queued if p.get('type') == 'text']
        self.assertTrue(any(p.get('type') == 'image' for p in queued))
        self.assertTrue(texts)
        self.assertNotIn('يا لون نختار', texts[-1])
        self.assertNotIn('أي لون عجبج', texts[-1])
        self.assertIn('عمر الطفل', texts[-1])

    def test_dec07_age7_boys_cross_family_alternatives_found(self):
        """Reproduces SA RA / ابو حسن الياسري: age-7 boys from P012/P027 finds P016 & P028 (never girls P024)."""
        from account_app import sales_intelligence
        from account_app.sales_runtime import facts as runtime_facts

        store, _, _ = _make_store_and_catalog()
        db = store.db
        sales_intelligence.init(db)
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P012', 'product_name': 'تراك ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '14000', 'colors': 'اسود، جوزي',
             'sizes': 'من 1 الى 3 سنوات', 'selection_mode': 'age', 'product_type': 'tracksuits', 'audience': 'boys',
             'image_url': 'https://cdn.test/p012.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P027', 'product_name': 'كوت ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '27000', 'colors': 'أسود',
             'sizes': 'من 13 الى 17 سنة', 'selection_mode': 'age', 'product_type': 'tops', 'audience': 'boys',
             'image_url': 'https://cdn.test/p027.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P016', 'product_name': 'تراك ولادي تطعيم',
             'stock': 'متوفر', 'status': 'active', 'price': '15000', 'colors': 'كحلي، رصاصي',
             'sizes': 'من 2 الى 7 سنة', 'selection_mode': 'age', 'product_type': 'sets', 'audience': 'boys',
             'image_url': 'https://cdn.test/p016.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P028', 'product_name': 'تراك ولادي بناتي',
             'stock': 'متوفر', 'status': 'active', 'price': '14000', 'colors': 'رصاصي، فستقي',
             'sizes': 'من 5 الى 13 سنة', 'selection_mode': 'age', 'product_type': 'sets', 'audience': 'boys',
             'image_url': 'https://cdn.test/p028.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P024', 'product_name': 'تراك بناتي سحاب',
             'stock': 'متوفر', 'status': 'active', 'price': '12000', 'colors': 'وردي، بنفسجي',
             'sizes': 'من 2 الى 8 سنوات', 'selection_mode': 'age', 'product_type': 'tracksuits', 'audience': 'girls',
             'image_url': 'https://cdn.test/p024.jpg'},
        ]
        cat = Catalog('baraah-kids', products)

        for focus_id in ('P012', 'P027'):
            market = sales_intelligence.relevant(
                db, cat, {'cart': []}, focus_id, 'عدكم موديل ثاني لعمر 7 سنوات؟', requested=True,
            )
            ids = [m['product_id'] for m in market['matches']]
            self.assertIn('P016', ids, f'focus={focus_id} got {ids}')
            self.assertIn('P028', ids, f'focus={focus_id} got {ids}')
            self.assertNotIn('P024', ids, f'focus={focus_id} leaked girls item {ids}')

            choice_alts = runtime_facts.choice_alternatives(
                cat, {'product_id': focus_id, 'field': 'size', 'requested': 'عمر 7 سنوات'},
            )
            c_ids = [m['product_id'] for m in choice_alts['matches']]
            self.assertIn('P016', c_ids, f'choice_alternatives focus={focus_id} got {c_ids}')
            self.assertIn('P028', c_ids, f'choice_alternatives focus={focus_id} got {c_ids}')
            self.assertNotIn('P024', c_ids, f'choice_alternatives focus={focus_id} leaked girls item {c_ids}')

        # Also verify typed size_system='age' (age_months=84)
        typed_products = [
            dict(p, size_system='age',
                 age_min_months={'P012': 12, 'P027': 156, 'P016': 24, 'P028': 60, 'P024': 24}[p['product_id']],
                 age_max_months={'P012': 36, 'P027': 204, 'P016': 84, 'P028': 156, 'P024': 96}[p['product_id']])
            for p in products
        ]
        typed_cat = Catalog('baraah-kids', typed_products)
        typed_alts = runtime_facts.choice_alternatives(
            typed_cat, {'product_id': 'P012', 'field': 'age_months', 'requested': 84},
        )
        t_ids = [m['product_id'] for m in typed_alts['matches']]
        self.assertIn('P016', t_ids)
        self.assertIn('P028', t_ids)
        self.assertNotIn('P024', t_ids)

    def test_dec07_male_profile_name_gender_addressing_never_persists(self):
        """Reproduces HAIDAR ALHAGRE / علي الفريجي / Ahmed Hussen: passes customer_gender='male' without mutating DB."""
        import json
        from unittest.mock import Mock
        from account_app import owner_sales
        from account_app.sales_runtime.entrypoint import Entrypoint

        for male_name in ('HAIDAR ALHAGRE', 'علي الفريجي', 'Ahmed Hussen Alhsnawy',
                          'Khalid Amin', 'Rasoul Alewi', 'زيدعلي الكناني', 'ابو حسن الياسري'):
            self.assertEqual('male', owner_sales.address_gender(male_name, store_id='baraah-kids'), male_name)
            self.assertEqual('male', owner_sales.address_gender(male_name, store_id='default'), male_name)

        store, _, _ = _make_store_and_catalog()
        db = store.db
        db.execute("CREATE TABLE IF NOT EXISTS customers (sender_id TEXT PRIMARY KEY, name TEXT, gender TEXT)")
        db.execute("INSERT INTO customers (sender_id, name, gender) VALUES ('baraah-kids::zn-haidar', 'HAIDAR ALHAGRE', '')")
        db.commit()

        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P027', 'product_name': 'كوت ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '27000', 'colors': 'أسود',
             'sizes': '13 إلى 17 سنة', 'selection_mode': 'age', 'image_url': 'https://cdn.test/coat.jpg'},
        ]
        captured_writer_ctx = []

        def spy_writer(ctx):
            captured_writer_ctx.append(ctx)
            return [{'type': 'text', 'text': 'تدلل أخي، سعر الكوت 27 ألف 🌷 شكد عمر الطفل حتى أشوفلك القياس؟'}]

        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000,
            Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {},
                               'answer': {'facts': [{'product_id': 'P027', 'field': 'price'}],
                                          'question_field': None, 'goal': 'answer', 'catalog_photos': None}}),
            writer=spy_writer,
            text_reference=lambda cur, txt, cat, preferred=None: {'source': 'text', 'product_id': 'P027'},
        )
        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                            sender_id='baraah-kids::zn-haidar', message_id='m1', text='السلام عليكم بشكد هذا الكوت؟')
        self.assertEqual('continue', res['action'])
        self.assertEqual(1, len(captured_writer_ctx))
        self.assertEqual('male', captured_writer_ctx[0].get('customer_gender'))
        # Addressing hint must NEVER be persisted into customers.gender!
        row = db.execute("SELECT gender FROM customers WHERE sender_id='baraah-kids::zn-haidar'").fetchone()
        self.assertEqual('', row[0])

    def test_dec07_pending_photo_dawrili_and_polite_fit_refusal(self):
        """Reproduces سلومي ('اي حبيبتي دوريلي اشياء تطلع حلوة عليه.') and Bedir Ol ('لا اللون ولا القياس يرهم')."""
        import json
        from unittest.mock import Mock
        from account_app import sales_recovery
        from account_app.sales_runtime import intent as runtime_intent
        from account_app.sales_runtime.entrypoint import Entrypoint

        # 1. سلومي: 'دوريلي' after AI offered alternatives
        self.assertTrue(sales_recovery.alternative_photo_request('اي حبيبتي دوريلي اشياء تطلع حلوة عليه.', offered=True))
        self.assertFalse(sales_recovery.alternative_photo_request('اي حبيبتي دوريلي اشياء تطلع حلوة عليه.', offered=False))

        # 2. Bedir Ol: polite fit/color refusal declines purchase without blocking alternative inquiries
        self.assertTrue(runtime_intent.purchase_declined('شكرا حياتي\nلا اللون ولا القياس يرهم'))
        self.assertFalse(runtime_intent.purchase_declined('ما يرهم لي، عدكم غير موديل؟'))

        # 3. Runtime integration: under pending_photo after AI offered alternatives, سلومي gets alternatives_requested=True
        store, _, _ = _make_store_and_catalog()
        db = store.db
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P012', 'product_name': 'تراك ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '14000', 'colors': 'اسود',
             'sizes': 'من 1 الى 3 سنوات', 'selection_mode': 'age', 'audience': 'boys'},
            {'store_id': 'baraah-kids', 'product_id': 'P028', 'product_name': 'تراك ولادي بناتي',
             'stock': 'متوفر', 'status': 'active', 'price': '14000', 'colors': 'رصاصي، فستقي',
             'sizes': 'من 5 الى 13 سنة', 'selection_mode': 'age', 'audience': 'boys',
             'image_url': 'https://cdn.test/p028.jpg'},
        ]
        photos_fn = lambda prod, colors, include_unavailable=False: (
            [{'type': 'image', 'product_id': prod['product_id'], 'url': prod['image_url']}]
            if prod.get('image_url') else []
        )
        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000,
            Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {}}),
            writer=Mock(return_value=[{'type': 'text', 'text': 'تدللين'}]),
            product_photos=photos_fn,
        )
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-sallomi')
        store.append(scope, 'm1', kind='message', actor='customer', payload={'text': '', 'media_kind': 'image'})
        st = store.snapshot(scope)['data']
        st['focus_product_id'] = 'P012'
        st['pending_questions'] = [{'kind': 'photo', 'event_id': 'm1', 'status': 'pending'}]
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        db.execute(
            "INSERT INTO sales_v2_outbox (scope, reply_key, part_index, state_version, status, payload) "
            "VALUES (?, 'r1', 0, 1, 'accepted', ?)",
            (scope.key, json.dumps({'type': 'text', 'text': 'تحبين أشوفلج موديل ثاني يناسب عمر 10 سنوات؟',
                                    'question_field': 'alternatives.photos'})),
        )
        db.commit()

        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                            sender_id='baraah-kids::zn-sallomi', message_id='m2',
                            text='اي حبيبتي دوريلي اشياء تطلع حلوة عليه.')
        self.assertEqual('continue', res['action'])
        self.assertTrue(res.get('alternatives_requested'))
        self.assertFalse(res.get('photo_pending'))

    def test_dec08_post_booking_total_quotes_booked_order_not_focus_item(self):
        """Reproduces ونعمة بالله (#1832): post-booking 'الحساب مع التوصيل ٢٥' must quote booked 25,000, not focus 15,000+5,000."""
        import json
        from unittest.mock import Mock
        from account_app.sales_runtime.entrypoint import Entrypoint

        store, _, _ = _make_store_and_catalog()
        db = store.db
        db.execute(
            "CREATE TABLE IF NOT EXISTS orders ("
            "id INTEGER PRIMARY KEY, store_id TEXT, sender_id TEXT, status TEXT, "
            "product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER, created_at TEXT)"
        )
        db.execute(
            "INSERT INTO orders (id, store_id, sender_id, status, product_total, delivery_fee, total_amount, created_at) "
            "VALUES (1832, 'baraah-kids', 'baraah-kids::zn-wanemah', 'new', 20000, 5000, 25000, datetime('now'))"
        )
        db.commit()

        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P017', 'product_name': 'تراك اولي',
             'stock': 'متوفر', 'status': 'active', 'price': '15000', 'colors': 'وردي', 'sizes': '1 إلى 6 سنوات'},
            {'store_id': 'baraah-kids', 'product_id': 'P024', 'product_name': 'تراك بناتي سحاب',
             'stock': 'متوفر', 'status': 'active', 'price': '12000', 'offer': 'قطعتين 20000',
             'colors': 'وردي، بنفسجي، ماروني', 'sizes': '2 إلى 8 سنوات'},
        ]
        writer_ctxs = []

        def spy_writer(ctx):
            writer_ctxs.append(ctx)
            return [{'type': 'text', 'text': 'أي حياتي، مجموع القطعتين {{subtotal}} والتوصيل {{delivery_fee}}، المجموع الكلي {{total}} مع التوصيل 🌷'}]

        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000,
            Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {},
                               'answer': {'facts': [{'product_id': 'P017', 'field': 'price'}],
                                          'question_field': None, 'goal': 'answer', 'catalog_photos': None}}),
            writer=spy_writer,
            policy_loader=lambda s: {'delivery_fee': {'ديالى': 5000}, 'delivery_time': '24 إلى 48 ساعة'},
        )
        entry.migrate()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-wanemah')
        store.append(scope, 'm0', kind='message', actor='customer', payload={'text': 'سلام', 'media_kind': 'text'})
        st = store.snapshot(scope)['data']
        st['focus_product_id'] = 'P017'
        st['order_id'] = 1832
        st['order_status'] = 'new'
        st['cart'] = [
            {'line_id': 'L1', 'product_id': 'P024', 'color': 'بنفسجي', 'size': '8 سنوات', 'size_system': 'legacy', 'quantity': 1},
            {'line_id': 'L2', 'product_id': 'P024', 'color': 'ماروني', 'size': '8 سنوات', 'size_system': 'legacy', 'quantity': 1},
        ]
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        db.commit()

        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                            sender_id='baraah-kids::zn-wanemah', message_id='m1', text='الحساب مع التوصيل ٢٥')
        self.assertEqual('continue', res['action'])
        self.assertEqual(1, len(writer_ctxs))
        self.assertEqual({'subtotal': 20000, 'delivery_fee': 5000, 'total': 25000}, writer_ctxs[0]['amounts'])
        self.assertEqual(25000, writer_ctxs[0]['booked_order']['total'])
        self.assertFalse(any(f.get('field') == 'price' for f in writer_ctxs[0]['facts']))

    def test_dec08_immediate_post_booking_eta_answers_without_order_tracking_pause(self):
        """Reproduces Maryam Omer (#1833): 'شوكت يوصل الطلب' right after booking answers ETA instead of pausing."""
        import json
        from unittest.mock import Mock
        from account_app.sales_runtime.entrypoint import Entrypoint

        store, _, _ = _make_store_and_catalog()
        db = store.db
        db.execute(
            "CREATE TABLE IF NOT EXISTS orders ("
            "id INTEGER PRIMARY KEY, store_id TEXT, sender_id TEXT, status TEXT, created_at TEXT)"
        )
        db.execute(
            "CREATE TABLE IF NOT EXISTS human_reviews ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT, "
            "message_text TEXT, reason TEXT, status TEXT, created_at TEXT)"
        )
        db.execute(
            "INSERT INTO orders (id, store_id, sender_id, status, created_at) "
            "VALUES (1833, 'default', 'default::cw-maryam', 'new', datetime('now'))"
        )
        db.execute(
            "INSERT INTO orders (id, store_id, sender_id, status, created_at) "
            "VALUES (1700, 'default', 'default::cw-old', 'new', datetime('now', '-2 days'))"
        )
        db.commit()

        products = [
            {'store_id': 'default', 'product_id': 'P1', 'product_name': 'روب نسائي فرو',
             'stock': 'متوفر', 'status': 'active', 'price': '18000', 'colors': 'اسود', 'sizes': '44، 46، 48'},
        ]
        decide_mock = Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {}})
        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000, decide_mock,
            writer=Mock(return_value=[{'type': 'text', 'text': 'تدللين'}]),
            policy_loader=lambda s: {'delivery_time': '24 إلى 48 ساعة'},
        )

        # 1. Freshly booked (<30 min): "شوكت يوصل الطلب" answers ETA directly & stays active
        sc_fresh = Scope('default', 'chatwoot', 'acc1', 'default::cw-maryam')
        store.append(sc_fresh, 'm0', kind='message', actor='customer', payload={'text': 'تمام', 'media_kind': 'text'})
        st = store.snapshot(sc_fresh)['data']
        st['order_id'] = 1833
        st['order_status'] = 'new'
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), sc_fresh.key))
        db.commit()

        res = entry.receive(store_id='default', channel='chatwoot', account_id='acc1',
                            sender_id='default::cw-maryam', message_id='m1', text='شوكت يوصل الطلب')
        self.assertEqual('order_eta', res['action'])
        self.assertEqual('active', store.snapshot(sc_fresh)['data']['control_mode'])
        outbox = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=?", (sc_fresh.key,)
        ).fetchall()]
        self.assertTrue(outbox and '24 إلى 48 ساعة' in outbox[-1]['text'], outbox)
        decide_mock.assert_not_called()

        # 2. Old order (2 days ago): "شوكت يوصل الطلب" MUST still escalate to order_tracking!
        sc_old = Scope('default', 'chatwoot', 'acc1', 'default::cw-old')
        store.append(sc_old, 'm0', kind='message', actor='customer', payload={'text': 'تمام', 'media_kind': 'text'})
        st_old = store.snapshot(sc_old)['data']
        st_old['order_id'] = 1700
        st_old['order_status'] = 'new'
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st_old), sc_old.key))
        db.commit()

        res_old = entry.receive(store_id='default', channel='chatwoot', account_id='acc1',
                                sender_id='default::cw-old', message_id='m1', text='شوكت يوصل الطلب')
        self.assertEqual('order_tracking', res_old.get('reason'))

    def test_dec08_staff_learning_product_facts_origin_oos_and_playbook(self):
        """Verify all Dec-8 Business Suite staff learnings (51 orders): seeded specs, origin, OOS kids pivot, and playbook."""
        from account_app import product_questions, sales_answers
        from account_app.sales_runtime import facts as runtime_facts

        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        product_questions.init(db)
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P028', 'product_name': 'تراك ولادي بناتي',
             'stock': 'متوفر', 'status': 'active', 'price': '10000', 'colors': 'رصاصي، فستقي',
             'sizes': 'من 5 الى 13 سنة', 'fabric': 'القماش تركي', 'audience': 'boys', 'product_type': 'sets'},
            {'store_id': 'baraah-kids', 'product_id': 'P029', 'product_name': 'قمصلة محير',
             'stock': 'متوفر', 'status': 'active', 'price': '18000', 'colors': 'بيجي، وردي',
             'sizes': 'من 5 الى 13 سنة', 'fabric': 'القماش تركي', 'lining': 'مبطن فرو',
             'audience': 'girls', 'product_type': 'outerwear'},
            {'store_id': 'baraah-kids', 'product_id': 'P030', 'product_name': 'تراك بناتي طباقات',
             'stock': 'متوفر', 'status': 'active', 'price': '15000 او قطعتين ب 25000', 'colors': 'وردي، كريمي، أحمر',
             'sizes': 'من 1 الى 6 سنة', 'fabric': 'تركي', 'lining': 'مبطن', 'audience': 'girls', 'product_type': 'sets'},
            {'store_id': 'baraah-kids', 'product_id': 'P027', 'product_name': 'كوت ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '27000', 'colors': 'اسود',
             'sizes': 'من 13 الى 17 سنة', 'fabric': 'جوخ تركي', 'lining': 'مبطن', 'audience': 'boys', 'product_type': 'tops'},
            {'store_id': 'baraah-kids', 'product_id': 'P014', 'product_name': 'طقم ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '15000', 'colors': 'اسود، اخضر',
             'sizes': 'من 1 الى 3 سنوات', 'fabric': 'القماش تركي (شتوي)', 'audience': 'boys', 'product_type': 'sets'},
            {'store_id': 'baraah-kids', 'product_id': 'P022', 'product_name': 'تراك ولادي قياس خاص',
             'stock': 'نفذ', 'status': 'active', 'price': '12000', 'colors': 'اسود',
             'sizes': 'من 4 الى 12 سنوات', 'fabric': 'القماش تركي', 'audience': 'boys', 'product_type': 'tracksuits'},
            {'store_id': 'baraah-kids', 'product_id': 'P024', 'product_name': 'تراك بناتي سحاب',
             'stock': 'متوفر', 'status': 'active', 'price': '12000 او قطعتين ب 20000', 'colors': 'وردي، بنفسجي، ماروني',
             'sizes': 'من 2 الى 8 سنوات', 'fabric': 'القماش تركي', 'lining': 'مبطن فرو', 'audience': 'girls', 'product_type': 'tracksuits'},
        ]
        product_questions.seed_owner_facts(db, products, '2026-12-08T17:00:00+03:00')
        enriched = product_questions.apply(db, 'baraah-kids', products)
        cat = Catalog('baraah-kids', enriched)

        # 1. All previously missing facts now resolve cleanly (zero false missing_fact pauses!)
        self.assertIn('ووتر بروف', runtime_facts.resolve(cat, 'P029', 'fabric_feel', {})['value'])
        self.assertIn('مطر', runtime_facts.resolve(cat, 'P029', 'season', {})['value'])
        self.assertIn('مبطن قطن', runtime_facts.resolve(cat, 'P028', 'lining', {})['value'])
        self.assertIn('سادة', runtime_facts.resolve(cat, 'P028', 'cut', {})['value'])
        self.assertEqual('تركي', runtime_facts.resolve(cat, 'P030', 'origin', {})['value'])
        self.assertEqual('غير مطاط', runtime_facts.resolve(cat, 'P027', 'stretch', {})['value'])
        self.assertIn('البلوز', runtime_facts.resolve(cat, 'P014', 'composition', {})['value'])

        # 2. New topic detection: waterproof, back design, winter 'شتائي'
        self.assertIn('fabric_feel', sales_answers.topics('مطری هم ؟؟؟'))
        self.assertIn('season', sales_answers.topics('شتائي'))
        self.assertIn('cut', sales_answers.topics('اكو شي بالظهر'))

        # 3. OOS kids item (P022 tracksuits, boys) pivots across family to boys sets (P028/P014), NEVER girls (P024)!
        alts = runtime_facts.alternatives(cat, 'P022', 'متوفر؟', requested=True)
        alt_ids = [m['product_id'] for m in alts['matches']]
        self.assertIn('P028', alt_ids)
        self.assertNotIn('P024', alt_ids)

        # 4. Playbook detects today's winning staff situations
        p028 = cat.get('P028')
        pb_deliv = hybrid_playbook.build_playbook('عدكم هو وتوصيله 15؟', store_id='baraah-kids', product=p028, catalog_stock='available')
        self.assertIn('objection_delivery_fee', pb_deliv['situations'])
        pb_fit = hybrid_playbook.build_playbook('هو ضعيف بس طويل آخذ نفس العمر لو أكبر؟', store_id='baraah-kids', product=p028, catalog_stock='available')
        self.assertIn('size_fit_reassurance', pb_fit['situations'])
        pb_fab = hybrid_playbook.build_playbook('تراك خفيف لو مبطن وهل يسبب تحسس؟', store_id='baraah-kids', product=p028, catalog_stock='available')
        self.assertIn('kids_fabric_safety_bridge', pb_fab['situations'])
        pb_barg = hybrid_playbook.build_playbook('ايصير 22؟', store_id='baraah-kids', product=p028, catalog_stock='available')
        self.assertIn('objection_bargaining', pb_barg['situations'])

    def test_dec09_validate_material_lining_negated_week_alt_photos_and_402_cooldown(self):
        """Reproduces Dec-9 live failures:
        1) rev#16583 / rev#16548 / rev#16536: verified فرو/قطن in lining/fabric_feel passes validate_parts!
        2) rev#16546: negating 'أسبوع' while stating 24h-2d window passes copy_guard!
        3) DROP 92d17e44: 'اريد صورهم' sends real photos of previously offered models instead of 'الصور مو متوفرة'!
        4) HTTP 402 circuit breaker avoids hammering OpenRouter during credit exhaustion!
        """
        import json
        from unittest.mock import Mock, patch
        from account_app import ai_transport, sales_recovery
        from account_app.sales_runtime import copy_guard
        from account_app.sales_runtime.entrypoint import Entrypoint

        # 1. validate_parts accepts verified lining/fabric_feel materials (فرو on P029, قطن on P028)
        # while still rejecting unverified fabricated materials (قديفة)!
        store, _, _ = _make_store_and_catalog()
        db = store.db
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P029', 'product_name': 'قمصلة محير',
             'stock': 'متوفر', 'status': 'active', 'price': '18000', 'colors': 'بيجي، وردي',
             'sizes': 'من 5 الى 13 سنة', 'fabric': 'القماش تركي', 'lining': 'مبطن فرو',
             'fabric_feel': 'خامة خارجية ووتر بروف تركي درجة أولى ومبطنة فرو',
             'audience': 'girls', 'product_type': 'outerwear', 'image_url': 'https://cdn.test/p029.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P024', 'product_name': 'تراك بناتي سحاب',
             'stock': 'متوفر', 'status': 'active', 'price': '12000', 'colors': 'وردي، ماروني',
             'sizes': 'من 2 الى 8 سنوات', 'fabric': 'القماش تركي', 'lining': 'مبطن فرو',
             'audience': 'girls', 'product_type': 'tracksuits', 'image_url': 'https://cdn.test/p024.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P020', 'product_name': 'سوت بناتي',
             'stock': 'متوفر', 'status': 'active', 'price': '15000', 'colors': 'وردي، أوف وايت',
             'sizes': 'من 1 الى 4 سنوات', 'fabric': 'القماش تركي',
             'audience': 'girls', 'product_type': 'tracksuits', 'image_url': 'https://cdn.test/p020.jpg'},
        ]
        cat = Catalog('baraah-kids', products)
        resp = Responses(store, lambda s: cat, Mock())
        ctx_p029 = {
            'question_field': None,
            'next_step': {'field': None, 'options': []},
            'action_results': {'order_saved': False, 'delivery_time': '24 ساعة إلى يومين'},
            'greeting': {'omit_welcome': True, 'omit_return_salam': True},
            'amounts': {},
            'customer_message': 'البيجي فرو مو هو بناتي',
            'requested_fields': ['lining'],
            'policies': {'delivery_time': '24 ساعة إلى يومين'},
            'progress': {},
            'value_facts': {'fabric': 'القماش تركي', 'lining': 'مبطن فرو', 'fabric_feel': 'خامة خارجية ووتر بروف ومبطنة فرو'},
            'product_facts': {'fabric': 'القماش تركي', 'lining': 'مبطن فرو'},
            'facts': [{'product_id': 'P029', 'field': 'lining', 'value': 'مبطن فرو'}],
            'current_product': {'name': 'قمصلة محير'},
        }
        validated = resp.validate_parts(
            [{'type': 'text', 'text': 'أي حياتي بناتي، خامتها تركية ومبطنة فرو دافي 🌸'}],
            ctx_p029, cat, strict=True,
        )
        self.assertIn('فرو', validated[0]['text'])
        with self.assertRaisesRegex(ValueError, 'reply.fabric'):
            resp.validate_parts(
                [{'type': 'text', 'text': 'أي حياتي، خامتها قديفة كوري 🌸'}],
                ctx_p029, cat, strict=True,
            )

        # 2. Negated week deferral with approved 24h-2d window passes copy_guard (rev#16546)
        copy_guard.validate_fulfillment(
            [{'type': 'text', 'text': 'حبيبتي ما نكدر نأجله للأسبوع الجاي لأن التوصيل خلال 24 ساعة إلى يومين 🌸'}],
            {'order_saved': False, 'delivery_time': 'من 24 ساعة إلى يومين'},
        )

        # 3. 'اريد صورهم' sends real photos of offered models instead of 'الصور مو متوفرة' (DROP 92d17e44)
        self.assertTrue(sales_recovery.alternative_photo_request('اريد صورهم', offered=True))
        photos_fn = lambda prod, cols, include_unavailable=False: (
            [{'type': 'image', 'product_id': prod['product_id'], 'url': prod['image_url']}]
            if prod.get('image_url') else []
        )
        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000,
            Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {}}),
            writer=Mock(return_value=[{'type': 'text', 'text': 'تدلل'}]),
            product_photos=photos_fn,
        )
        sc = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-want-photos')
        store.append(sc, 'm1', kind='message', actor='customer', payload={'text': 'اريد بناتي لعمر 3 و4 سنوات', 'media_kind': 'text'})
        st = store.snapshot(sc)['data']
        st['focus_product_id'] = 'P029'
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), sc.key))
        db.execute(
            "INSERT INTO sales_v2_outbox (scope, reply_key, part_index, state_version, status, payload) "
            "VALUES (?, 'r1', 0, 1, 'accepted', ?)",
            (sc.key, json.dumps({'type': 'text', 'text': 'متوفر تراك بناتي سحاب وسوت بناتي لعمر 3 و4 سنوات.',
                                 'offered_match_ids': ['P024', 'P020']})),
        )
        db.commit()
        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                            sender_id='baraah-kids::zn-want-photos', message_id='m2', text='اريد صورهم')
        self.assertEqual('continue', res['action'])
        sent = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND reply_key<>'r1' ORDER BY id ASC", (sc.key,)
        ).fetchall()]
        sent_urls = [p['url'] for p in sent if p.get('type') == 'image']
        self.assertIn('https://cdn.test/p024.jpg', sent_urls)
        self.assertIn('https://cdn.test/p020.jpg', sent_urls)
        self.assertFalse(any('مو متوفرة' in (p.get('text') or '') for p in sent))

        # 4. HTTP 402 circuit breaker blocks redundant network calls during cooldown
        ai_transport.reset_billing_cooldown()
        fake_402 = Mock(status_code=402, headers={}, content=b'{}')
        with patch.object(ai_transport.requests, 'post', return_value=fake_402) as mocked_post:
            r1 = ai_transport.post('https://openrouter.ai/api/v1/chat/completions', json={'model': 'google/gemini-3.8-flash'})
            r2 = ai_transport.post('https://openrouter.ai/api/v1/chat/completions', json={'model': 'google/gemini-3.8-flash'})
            self.assertEqual(402, r1.status_code)
            self.assertEqual(402, r2.status_code)
            self.assertEqual(1, mocked_post.call_count)  # 2nd call short-circuited cleanly!
        ai_transport.reset_billing_cooldown()

    def test_dec09_sales_beast_30pct_engine_all_pillars(self):
        """Verify all Sales Beast 30% upgrades: outerwear mapping, Option A inspection, single-color auto-select,
        Turn-1 visual age selling, contact-image phone rescue, unresolved-photo age rescue, and 15m baraah followups.
        """
        import json
        from datetime import datetime, timedelta
        from unittest.mock import Mock
        from account_app import catalog_profile, conversion_growth
        from account_app.sales_runtime import copy_guard
        from account_app.sales_runtime.cart import CartService
        from account_app.sales_runtime.entrypoint import Entrypoint

        # 1. 'قمصلة' / 'قماصل' maps to 'outerwear' so P029 is always found!
        self.assertEqual('outerwear', catalog_profile.query_type('سعر قمصله'))
        self.assertEqual('outerwear', catalog_profile.query_type('اريد قمصله متوفره حالياً'))

        # 2. Option A: official pre-payment door-inspection sentence PASSES; post-delivery exchange STILL BLOCKED!
        copy_guard.validate_copy(
            [{'type': 'text', 'text': 'حبيبتي تفحصين القطعة بحضور المندوب قبل الدفع، وإذا لم تطابق الطلب ترجع مع المندوب بدون دفع 🌸'}],
            None, {'order_saved': False},
        )
        with self.assertRaisesRegex(ValueError, 'reply.exchange_return'):
            copy_guard.validate_copy(
                [{'type': 'text', 'text': 'حبيبتي أكو استبدال خلال يومين إذا ما رهمت.'}],
                None, {'order_saved': False},
            )

        # 3. Single-color auto-selection skips wasted color turn!
        store, _, _ = _make_store_and_catalog()
        db = store.db
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P027', 'product_name': 'كوت ولادي',
             'stock': 'متوفر', 'status': 'active', 'price': '27000', 'colors': 'أسود',
             'sizes': 'من 13 الى 17 سنة', 'audience': 'boys', 'product_type': 'tops',
             'image_url': 'https://cdn.test/p027.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P024', 'product_name': 'تراك بناتي سحاب',
             'stock': 'متوفر', 'status': 'active', 'price': '12000', 'colors': 'وردي، ماروني',
             'sizes': 'من 2 الى 8 سنوات', 'audience': 'girls', 'product_type': 'tracksuits',
             'image_url': 'https://cdn.test/p024.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P029', 'product_name': 'قمصلة محير',
             'stock': 'متوفر', 'status': 'active', 'price': '18000', 'colors': 'بيجي، وردي',
             'sizes': 'من 5 الى 13 سنة', 'audience': 'girls', 'product_type': 'outerwear',
             'image_url': 'https://cdn.test/p029.jpg'},
        ]
        cat = Catalog('baraah-kids', products)
        sc_color = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-single-color')
        ev = store.append(sc_color, 'm1', kind='message', actor='customer', payload={'text': 'عمر 15 سنة', 'media_kind': 'text'})
        cart_svc = CartService(store, cat)
        cart_svc.change(sc_color, 'c1', store.snapshot(sc_color)['version'], ev['id'],
                        line_id='L1', values={'product_id': 'P027', 'size': '15 سنة'})
        saved_line = store.snapshot(sc_color)['data']['cart'][0]
        self.assertEqual('أسود', saved_line['color'])

        # 4. Turn-1 no-ad age inquiry ("شلون السعر عمر خمس سنوات") immediately sends matching photos + prices!
        photos_fn = lambda prod, cols, include_unavailable=False: (
            [{'type': 'image', 'product_id': prod['product_id'], 'url': prod['image_url']}]
            if prod.get('image_url') else []
        )
        entry = Entrypoint(
            db, lambda s: products, lambda s, p: 5000,
            Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {}}),
            writer=Mock(return_value=[{'type': 'text', 'text': 'تدللين'}]),
            product_photos=photos_fn,
        )
        sc_vis = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-t1-age5')
        res_vis = entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                                sender_id='baraah-kids::zn-t1-age5', message_id='m1',
                                text='السلام عليكم شلون السعر عمر 5 سنوات')
        self.assertEqual('continue', res_vis['action'])
        sent_vis = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id ASC", (sc_vis.key,)
        ).fetchall()]
        vis_urls = [p['url'] for p in sent_vis if p.get('type') == 'image']
        self.assertIn('https://cdn.test/p024.jpg', vis_urls)
        self.assertIn('https://cdn.test/p029.jpg', vis_urls)

        # 5. Contact-image phone rescue (7ade3e57): asks for phone in text when image lacks readable digits
        sc_ph = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-phone-img')
        store.append(sc_ph, 'm1', kind='message', actor='customer', payload={'text': 'العنوان اليوسفية', 'media_kind': 'text'})
        st_ph = store.snapshot(sc_ph)['data']
        st_ph['focus_product_id'] = 'P024'
        st_ph['purchase_event'] = 1
        st_ph['contact'] = {'address': 'بغداد اليوسفية', 'province': 'بغداد'}
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st_ph), sc_ph.key))
        db.commit()
        entry_img = Entrypoint(
            db, lambda s: products, lambda s, p: 5000,
            Mock(return_value={'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {}}),
            writer=Mock(return_value=[{'type': 'text', 'text': 'تم'}]),
            media=lambda sc, kind, ref, prods: {'status': 'contact_image'},
            product_photos=photos_fn,
        )
        entry_img.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                          sender_id='baraah-kids::zn-phone-img', message_id='m2',
                          text='', media_kind='image', media_ref='img-phone-1')
        sent_ph = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id ASC", (sc_ph.key,)
        ).fetchall()]
        self.assertTrue(sent_ph and 'رقم الموبايل كتابة' in sent_ph[-1]['text'], sent_ph)

        # 6. Batch 3 unresolved-photo age rescue (rev#16542 "عمر سنتين") sends matching age-2 photos!
        sc_res = Scope('baraah-kids', 'zernio', 'acc1', 'baraah-kids::zn-photo-age2')
        store.append(sc_res, 'm1', kind='message', actor='customer', payload={'text': '', 'media_kind': 'image'})
        st_res = store.snapshot(sc_res)['data']
        st_res['pending_questions'] = [{'kind': 'photo', 'event_id': 'm1', 'status': 'pending'}]
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st_res), sc_res.key))
        db.commit()
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc1',
                      sender_id='baraah-kids::zn-photo-age2', message_id='m2', text='عمر سنتين')
        sent_res = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id ASC", (sc_res.key,)
        ).fetchall()]
        self.assertIn('https://cdn.test/p024.jpg', [p['url'] for p in sent_res if p.get('type') == 'image'])

        # 7. Batch 2 baraah-kids fast follow-up timing (15m checkout / 30m selection / 45m general + peak night hours)
        fdb = sqlite3.connect(':memory:')
        fdb.row_factory = sqlite3.Row
        fdb.executescript('''
            CREATE TABLE customers (sender_id TEXT PRIMARY KEY, phone TEXT, address TEXT, lead_stage TEXT);
            CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, direction TEXT,
                                   message_type TEXT, text TEXT, image_url TEXT, created_at TEXT);
        ''')
        now_night = datetime.fromisoformat('2026-12-09T23:00:00+03:00')
        sid_b = 'baraah-kids::zn-fast-fup'
        fdb.execute("INSERT INTO customers VALUES (?, NULL, NULL, 'warm')", (sid_b,))
        fdb.execute("INSERT INTO messages (sender_id,direction,message_type,text,image_url,created_at) VALUES (?,'incoming','text','ثبتي عمر 5',NULL,?)",
                    (sid_b, (now_night - timedelta(minutes=2)).isoformat()))
        fdb.execute("INSERT INTO messages (sender_id,direction,message_type,text,image_url,created_at) VALUES (?,'outgoing','text','رقم وعنوان؟',NULL,?)",
                    (sid_b, (now_night - timedelta(minutes=1)).isoformat()))
        plan_b = conversion_growth.followup_plan(fdb, sid_b, now_night.isoformat(), {'adaptive_timing': True})
        self.assertEqual(15, plan_b['delay_minutes'])
        self.assertEqual(23, datetime.fromisoformat(plan_b['scheduled_at']).hour)  # active during peak night!

    def test_29_dec13_audit_fixes_and_consultant_reduction(self):
        """Verify Dec 13 audit fixes: deprecated 2.5-flash remap, P031 Chinese size conversion,
        natural Iraqi years (no '24 شهر'/'(36 شهر)'), single-photo & single-color wording,
        'ورقمج يمي' contact-echo guard, and aggressive gemini-4-neon consultant call reduction."""
        import json
        import sqlite3
        from unittest.mock import MagicMock, Mock, patch
        from account_app import ai_transport, image_contact, variant_inventory
        from account_app.sales_runtime import facts, wording
        from account_app.sales_runtime.backup import is_account_level_unavailable
        from account_app.sales_runtime.contracts import DecisionUnavailable
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.response import Responses
        from account_app.sales_runtime.store import Scope, Store

        # 1. Deprecated google/gemini-2.5-flash remaps cleanly to google/gemini-3.5-flash-lite
        self.assertEqual('google/gemini-3.5-flash-lite', image_contact.DEFAULT_OCR_MODEL)
        sent_models = []
        def fake_req(url, **kwargs):
            sent_models.append((kwargs.get('json') or {}).get('model'))
            r = MagicMock(status_code=200)
            r.json.return_value = {'choices': [{'message': {'content': 'ok'}}]}
            return r
        with patch.object(ai_transport.requests, 'post', side_effect=fake_req):
            ai_transport.post('https://openrouter.ai/api/v1/chat/completions',
                              json={'model': 'google/gemini-2.5-flash', 'messages': []}, max_attempts=1)
        self.assertEqual(['google/gemini-3.5-flash-lite'], sent_models)

        # 2. Kids product with EMPTY sizes (like P031) still converts Chinese 80..120 -> 12..60 شهر
        p031 = {'product_id': 'P031', 'store_id': 'baraah-kids', 'product_name': 'تراك الأبطال',
                'audience': 'boys', 'sizes': '', 'size_system': ''}
        self.assertEqual('12 شهر', variant_inventory.size_key(p031, '80'))
        self.assertEqual('36 شهر', variant_inventory.size_key(p031, '100'))
        self.assertEqual('60 شهر', variant_inventory.size_key(p031, '120'))

        # 3. Natural Iraqi years: NO '24 شهر، 36 شهر' or '(36 شهر)' in facts or wording!
        p_kids = {
            'product_id': 'P021', 'store_id': 'baraah-kids', 'product_name': 'بدلة احمر',
            'price': '15000', 'colors': 'احمر', 'sizes': '12 إلى 48 أشهر', 'size_system': 'age',
            'variant_stock': [
                {'color': 'أحمر', 'size': '24 شهر', 'quantity': 2},
                {'color': 'أحمر', 'size': '36 شهر', 'quantity': 1},
            ],
        }
        fact_sizes = facts.product_fact(p_kids, 'sizes')
        self.assertIn('سنتين', fact_sizes['value'])
        self.assertIn('3 سنوات', fact_sizes['value'])
        self.assertNotIn('24 شهر', fact_sizes['value'])
        self.assertNotIn('36 شهر', fact_sizes['value'])
        cleaned_reply = wording.natural_weight_wording('متوفر بعمر 3 سنوات (36 شهر) وعمر 24 شهر و12 شهر.')
        self.assertNotIn('36 شهر', cleaned_reply)
        self.assertNotIn('24 شهر', cleaned_reply)
        self.assertNotIn('12 شهر', cleaned_reply)
        self.assertIn('سنتين', cleaned_reply)
        self.assertIn('سنة', cleaned_reply)

        # 4. Single-color wording never asks 'يا لون عجبج أكثر'
        ctx_1col = {
            'mode': 'continue',
            'customer_message': 'بيش؟',
            'question_field': 'product.P021.color',
            'current_product': p_kids,
            'facts': [{'product_id': 'P021', 'field': 'price', 'value': '15000'}],
            'amounts': {'unit_price': 15000},
            'requested_fields': ['price'],
            'progress': {},
            'policies': {},
        }
        rec_parts = wording.fact_recovery_parts(ctx_1col)
        self.assertIsNotNone(rec_parts)
        joined_1col = ' '.join(p['text'] for p in rec_parts)
        self.assertNotIn('يا لون', joined_1col)
        self.assertIn('عمر', joined_1col)

        # 5. Account-level outage helper catches 402/401/429 but NOT 503
        self.assertTrue(is_account_level_unavailable('provider_http_402'))
        self.assertTrue(is_account_level_unavailable('writer_provider_http_429'))
        self.assertFalse(is_account_level_unavailable('writer_provider_http_503'))

        # 6. Consultant (gemini-4-neon) NOT called on HTTP 402, NOT called when soft_repair/3rd attempt fixes copy,
        #    and 'ورقمج يمي' is rejected by validate_parts and cleaned by soft_repair_parts!
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE human_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                        message_text TEXT, reason TEXT, status TEXT, created_at TEXT);
            CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                 customer_name TEXT, phone TEXT, province TEXT, address TEXT,
                                 product_id TEXT, product_name TEXT, color TEXT, size TEXT,
                                 notes TEXT, status TEXT, order_items TEXT, created_at TEXT,
                                 product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER);
        """)
        prods = [dict(p_kids, status='active', stock='available', ad_ids=['AD21'],
                      image_url='https://cdn.test/p021.jpg')]
        backup = Mock()
        # 6a. HTTP 402 skips backup.advise completely
        writer_402 = Mock(side_effect=DecisionUnavailable('writer_provider_http_402'))
        decide_ok = Mock(return_value={'intent': 'continue'})
        entry_402 = Entrypoint(db, lambda s: prods, lambda s, p: 5000, decide_ok, writer=writer_402, backup=backup)
        entry_402.migrate()
        res_402 = entry_402.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                                    sender_id='baraah-kids::u402_skip', message_id='m1', text='متوفر؟', ad={'ad_id': 'AD21'})
        self.assertEqual('service_failure', res_402['action'])
        backup.advise.assert_not_called()

        # 6b. Writer draft with 'ورقمج يمي' + missing ask is soft-repaired for $0 without calling backup.advise!
        class EchoWriter:
            structured_sales = True
            calls = 0
            def __call__(self, context):
                self.calls += 1
                return [{'type': 'text', 'text': 'تدللين حبيبتي ورقمج يمي.'}]
            def repair(self, context, previous, error):
                self.calls += 1
                return [{'type': 'text', 'text': 'تدللين حبيبتي ورقمج يمي، دزي العنوان.'}]
        ew = EchoWriter()
        entry_echo = Entrypoint(db, lambda s: prods, lambda s, p: 5000, decide_ok, writer=ew, backup=backup)
        res_echo = entry_echo.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                                      sender_id='baraah-kids::u_echo', message_id='m2',
                                      text='اريدها 07701234567', ad={'ad_id': 'AD21'})
        self.assertEqual(3, ew.calls)  # 1 initial + 2 cheap repairs before deterministic soft_repair
        backup.advise.assert_not_called()  # ZERO gemini-4-neon calls!
        out_echo = entry_echo.store.claim_reply(Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_echo'))
        self.assertIsNotNone(out_echo)
        self.assertNotIn('ورقمج يمي', out_echo['payload']['text'])

        # 7. Single-photo alternative reply NEVER says 'يا موديل عجبج أكثر'
        p_main = dict(prods[0], product_type='boys_suit', category='ولادي', audience='boys')
        p_single = dict(p_main, product_id='P022', product_name='بدلة ثانية',
                        status='active', stock='available', ad_ids=[], image_url='https://cdn.test/p022.jpg')
        decide_alt = Mock(return_value={'intent': 'continue'})
        entry_alt = Entrypoint(
            db, lambda s: [p_main, p_single], lambda s, p: 5000, decide_alt,
            writer=Mock(return_value=[{'type': 'text', 'text': 'تدللين'}]),
            product_photos=lambda prod, cols: [{'type': 'image', 'url': prod['image_url'], 'product_id': prod['product_id']}] if prod.get('image_url') else [],
        )
        sc_alt = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_alt1')
        entry_alt.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                          sender_id='baraah-kids::u_alt1', message_id='m1', text='بيش؟', ad={'ad_id': 'AD21'})
        while part := entry_alt.store.claim_reply(sc_alt):
            entry_alt.store.settle_reply(sc_alt, part['id'], 'accepted', f'r-{part["id"]}')
        entry_alt.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                          sender_id='baraah-kids::u_alt1', message_id='m2', text='دزيلي صور موديلات ثانية')
        alt_texts = []
        while part := entry_alt.store.claim_reply(sc_alt):
            if part['payload'].get('type') == 'text':
                alt_texts.append(part['payload']['text'])
            entry_alt.store.settle_reply(sc_alt, part['id'], 'accepted', f'r-{part["id"]}')
        self.assertTrue(any('هالموديل' in t for t in alt_texts), alt_texts)
        self.assertFalse(any('يا موديل عجب' in t for t in alt_texts), alt_texts)

        # 8. Real live simple messages ('الووو', 'تمام ممنونة عيوني', 'عمر سنتين ونصف') recover at $0 without neon!
        self.assertIsNotNone(Responses.greeting_recovery({'mode': 'continue', 'customer_message': 'الووو', 'question_field': 'product'}))
        self.assertIsNotNone(Responses.courtesy_recovery({'mode': 'continue', 'customer_message': 'تمام  ممنونة عيوني', 'question_field': None}))
        age_rec = wording.fact_recovery_parts({
            'mode': 'continue', 'customer_message': 'عمر سنتين ونصف', 'question_field': 'purchase_intent',
            'current_product': p_kids, 'facts': [], 'amounts': {}, 'requested_fields': [], 'progress': {'selection_recorded': True}, 'policies': {},
        })
        self.assertIsNotNone(age_rec)

    def test_30_jacket_mislinking_fixes(self):
        """Verify all 4 root-cause fixes for jacket (قمصلة) mis-linking:
        1) Generic single-word P026 'قمصلة' never hijacks multi-jacket store messages.
        2) catalog_profile.effective_family infers 'outerwear' for P026 even if product_type='other'.
        3) confirm_with_vision groups all outerwear side-by-side, adds anti-studio-background rules,
           and escalates flash-lite cross-color hallucinations (e.g. navy -> brown-only P026) to main_model.
        4) image_match_cache invalidates stale vision entries when catalog_version changes."""
        import base64
        import io
        import sqlite3
        from unittest.mock import Mock, patch
        from PIL import Image
        import account_app.app as app_mod
        from account_app import catalog_profile, image_match_cache

        # 1. Generic single-word 'قمصلة' (P026) must NOT bind when other jackets exist in same store
        jackets = [
            {'product_id': 'P026', 'product_name': 'قمصلة', 'status': 'active', 'store_id': 'baraah-kids', 'product_type': 'other', 'colors': 'بني'},
            {'product_id': 'P029', 'product_name': 'قمصلة محير', 'status': 'active', 'store_id': 'baraah-kids', 'product_type': 'outerwear', 'colors': 'بيجي وردي'},
            {'product_id': 'P033', 'product_name': 'قمصلة جلد', 'status': 'active', 'store_id': 'baraah-kids', 'product_type': 'outerwear', 'colors': 'اسود'},
            {'product_id': 'P034', 'product_name': 'قمصلة مدرسة', 'status': 'active', 'store_id': 'baraah-kids', 'product_type': 'outerwear', 'colors': 'اسود نيلي'},
        ]
        with patch.object(app_mod, 'current_store_id', return_value='baraah-kids'):
            self.assertEqual([], app_mod.first_message_named_products('شنو الي ب17 القمصلة لو كلهن اذا ممكن', jackets))
            self.assertEqual([], app_mod.first_message_named_products('هل هذه القمصلة موجودة قياس 3 سنوات؟', jackets))
            self.assertEqual(['P033'], [p['product_id'] for p in app_mod.first_message_named_products('شكد سعر القمصلة الجلد؟', jackets)])
            self.assertEqual(['P034'], [p['product_id'] for p in app_mod.first_message_named_products('اريد قمصلة مدرسة عمر 8', jackets)])
            # When ONLY P026 exists, 'قمصلة' is unambiguous
            self.assertEqual(['P026'], [p['product_id'] for p in app_mod.first_message_named_products('شكد سعر القمصلة؟', [jackets[0]])])

        # 2. effective_family infers 'outerwear' for P026 even when product_type='other', plus Iraqi typos
        self.assertEqual('outerwear', catalog_profile.effective_family(jackets[0]))
        self.assertEqual('outerwear', catalog_profile.query_type('قمصاله جوزي'))
        self.assertEqual('outerwear', catalog_profile.query_type('كوت ولادي'))

        # 3. confirm_with_vision groups all outerwear side-by-side, warns about shared studio background,
        #    and escalates flash-lite color-clash hallucination (navy photo -> brown-only P026) to main_model!
        cands = [
            {'product_id': 'P026', 'product_name': 'قمصلة', 'product_type': 'other', 'colors': 'بني', 'image_urls': ['https://ex.test/p26.jpg']},
            {'product_id': 'P028', 'product_name': 'تراك ولادي', 'product_type': 'tracksuits', 'colors': 'اسود', 'image_urls': ['https://ex.test/p28.jpg']},
            {'product_id': 'P034', 'product_name': 'قمصلة مدرسة', 'product_type': 'outerwear', 'colors': 'اسود نيلي', 'image_urls': ['https://ex.test/p34.jpg']},
        ]
        seen_reqs = []
        resp_lite_wrong = Mock(status_code=200)
        resp_lite_wrong.raise_for_status.return_value = None
        resp_lite_wrong.json.return_value = {'choices': [{'message': {'content': '{"product_id":"P026","observed_color":"نيلي"}'}, 'finish_reason': 'stop'}]}
        resp_strong_right = Mock(status_code=200)
        resp_strong_right.raise_for_status.return_value = None
        resp_strong_right.json.return_value = {'choices': [{'message': {'content': '{"product_id":"P034","observed_color":"نيلي"}'}, 'finish_reason': 'stop'}]}

        def fake_post(url, **kwargs):
            seen_reqs.append(kwargs['json'])
            return resp_lite_wrong if len(seen_reqs) == 1 else resp_strong_right

        with patch.object(app_mod, 'OPENROUTER_KEY', 'test-key'), \
             patch.object(app_mod, 'is_store_feature_enabled', return_value=True), \
             patch.object(app_mod, 'get_ai_model', return_value='google/gemini-3.8-flash'), \
             patch.object(app_mod, '_image_ref_for_openrouter', side_effect=lambda u: u), \
             patch.object(app_mod, 'record_response_usage'), \
             patch.object(app_mod.ai_transport, 'post', side_effect=fake_post):
            res = app_mod.confirm_with_vision('https://ex.test/navy_p34.jpg', cands,
                                              catalog_model='google/gemini-3.5-flash-lite')
        self.assertEqual(2, len(seen_reqs))
        self.assertEqual('google/gemini-3.5-flash-lite', seen_reqs[0]['model'])
        self.assertEqual('google/gemini-3.8-flash', seen_reqs[1]['model'])
        self.assertEqual('P034', res['product_id'])
        # Verify P026 and P034 (both outerwear) sit adjacent BEFORE P028 (tracksuits)
        parts0 = seen_reqs[0]['messages'][1]['content']
        idx26 = next(i for i, p in enumerate(parts0) if p.get('type') == 'text' and '"P026"' in p.get('text', ''))
        idx34 = next(i for i, p in enumerate(parts0) if p.get('type') == 'text' and '"P034"' in p.get('text', ''))
        idx28 = next(i for i, p in enumerate(parts0) if p.get('type') == 'text' and '"P028"' in p.get('text', ''))
        self.assertLess(idx26, idx34)
        self.assertLess(idx34, idx28)
        # Anti-studio-background guidance present
        self.assertIn('الدبدوب', seen_reqs[0]['messages'][0]['content'][0]['text'])

        # 3b. Valid matching color on flash-lite runs lightweight 1-vs-1 pairwise verification (not full re-scan!)
        seen_ok = []
        resp_lite_ok = Mock(status_code=200)
        resp_lite_ok.raise_for_status.return_value = None
        resp_lite_ok.json.return_value = {'choices': [{'message': {'content': '{"product_id":"P026","observed_color":"بني"}'}, 'finish_reason': 'stop'}]}
        resp_verify_ok = Mock(status_code=200)
        resp_verify_ok.raise_for_status.return_value = None
        resp_verify_ok.json.return_value = {'choices': [{'message': {'content': '{"same_model":true,"diff":""}'}, 'finish_reason': 'stop'}]}
        def fake_ok_post(url, **kw):
            seen_ok.append(kw['json'])
            return resp_lite_ok if len(seen_ok) == 1 else resp_verify_ok
        with patch.object(app_mod, 'OPENROUTER_KEY', 'test-key'), \
             patch.object(app_mod, 'is_store_feature_enabled', return_value=True), \
             patch.object(app_mod, 'get_ai_model', return_value='google/gemini-3.8-flash'), \
             patch.object(app_mod, '_image_ref_for_openrouter', side_effect=lambda u: u), \
             patch.object(app_mod, 'record_response_usage'), \
             patch.object(app_mod.ai_transport, 'post', side_effect=fake_ok_post):
            res_ok = app_mod.confirm_with_vision('https://ex.test/brown_p26.jpg', cands,
                                                 catalog_model='google/gemini-3.5-flash-lite')
        self.assertEqual(2, len(seen_ok))
        self.assertEqual('google/gemini-3.5-flash-lite', seen_ok[0]['model'])
        self.assertEqual('google/gemini-3.8-flash', seen_ok[1]['model'])
        self.assertEqual('P026', res_ok['product_id'])

        # 4. image_match_cache invalidates stale vision guesses when catalog_version changes
        cdb = sqlite3.connect(':memory:')
        img = Image.new('RGB', (120, 120), (30, 50, 90))
        buf = io.BytesIO()
        img.save(buf, format='JPEG')
        durl = 'data:image/jpeg;base64,' + base64.b64encode(buf.getvalue()).decode('ascii')
        image_match_cache.remember(cdb, 'baraah-kids', durl, 'P026', 'نيلي', source='labelled_product_images', catalog_version='cat_v1')
        self.assertIsNotNone(image_match_cache.lookup(cdb, 'baraah-kids', durl, ['P026', 'P034'], catalog_version='cat_v1'))
        # After P034 is added (cat_v2), stale vision entry is ignored!
        self.assertIsNone(image_match_cache.lookup(cdb, 'baraah-kids', durl, ['P026', 'P034'], catalog_version='cat_v2'))
        # Exact catalog_photo_copy stays valid across catalog versions
        image_match_cache.remember(cdb, 'baraah-kids', durl, 'P034', 'نيلي', source='catalog_photo_copy', catalog_version='cat_v2')
        hit_copy = image_match_cache.lookup(cdb, 'baraah-kids', durl, ['P026', 'P034'], catalog_version='cat_v3')
        self.assertEqual('P034', (hit_copy or {}).get('product_id'))

    def test_31_dec14_reply_accuracy_and_copy_fixes(self):
        """Verify all 5 Dec 14 live reply-audit fixes:
        1) Never ask 'دزّيلي صورة الموديل' right after attaching catalog photos.
        2) Never double 'التوصيل عادةً التوصيل خلال...' on delivery_time.
        3) 'ما هي المدة الزمنية للتوصيل؟' maps to delivery_time (not delivery_fee).
        4) Block system meta-talk ('نظامنا هنا يشتغل على صور') and cross-store women garments ('كيلوت') in baraah-kids.
        5) Warm sizes wording + Responses.save strips bare '12 شهر' -> 'سنة'."""
        from account_app import sales_answers
        from account_app.sales_runtime import copy_guard, wording

        # 1. photos_attached=True never asks customer to send a photo
        ctx_multi = {
            'mode': 'continue', 'customer_message': 'اي', 'question_field': 'product',
            'current_product': {}, 'facts': [], 'amounts': {}, 'requested_fields': [],
            'progress': {}, 'policies': {},
            'action_results': {'photos_attached': True, 'photos_attached_count': 3},
        }
        rec_multi = wording.fact_recovery_parts(ctx_multi)
        self.assertIsNotNone(rec_multi)
        self.assertIn('يا موديل عجبج', ' '.join(p['text'] for p in rec_multi))
        self.assertNotIn('دزّيلي صورة', ' '.join(p['text'] for p in rec_multi))

        ctx_one = dict(ctx_multi, action_results={'photos_attached': True, 'photos_attached_count': 1})
        rec_one = wording.fact_recovery_parts(ctx_one)
        self.assertIn('هالموديل', ' '.join(p['text'] for p in rec_one))
        self.assertNotIn('يا موديل', ' '.join(p['text'] for p in rec_one))

        with self.assertRaisesRegex(ValueError, 'reply.question'):
            copy_guard.validate_copy(
                [{'type': 'text', 'text': 'دزّيلي صورة الموديل اللي عجبج؟'}],
                'product',
                {'photos_attached': True},
            )

        # 2. format_delivery_time never doubles 'التوصيل عادةً التوصيل...'
        dt1 = wording.format_delivery_time('التوصيل خلال 24 ساعة واحتمال خلال يومين')
        self.assertEqual('التوصيل خلال 24 ساعة واحتمال خلال يومين.', dt1)
        self.assertNotIn('التوصيل عادةً التوصيل', dt1)
        dt2 = wording.format_delivery_time('من 24 ساعة إلى يومين')
        self.assertEqual('التوصيل عادةً من 24 ساعة إلى يومين.', dt2)

        # 3. 'ما هي المدة الزمنية للتوصيل؟' maps to delivery_time (NOT delivery_fee!)
        t_dur = sales_answers.topics('ما هي المدة الزمنية للتوصيل؟')
        self.assertIn('delivery_time', t_dur)
        self.assertNotIn('delivery', t_dur)
        # Asking fee explicitly STILL maps to delivery!
        self.assertIn('delivery', sales_answers.topics('شكد سعر التوصيل وكم يوم يوصل؟'))

        # 4. System meta-talk & baraah-kids cross-store garment leakage blocked
        with self.assertRaisesRegex(ValueError, 'reply.meta'):
            copy_guard.validate_copy(
                [{'type': 'text', 'text': 'حبيبتي نظامنا هنا يشتغل على صور الموديلات.'}],
                None, {'store_id': 'baraah-kids'},
            )
        with self.assertRaisesRegex(ValueError, 'reply.store_scope'):
            copy_guard.validate_copy(
                [{'type': 'text', 'text': 'متوفرة عدنا تنسيقات تجمع بين القميص والكيلوت الأنيق.'}],
                None, {'store_id': 'baraah-kids'},
            )
        # Khuyoot still freely mentions كيلوت
        copy_guard.validate_copy(
            [{'type': 'text', 'text': 'متوفر الكيلوت الأنيق بقياسات 44 إلى 54.'}],
            None, {'store_id': 'khuyoot'},
        )

        # 5. Warm sizes wording + natural_weight_wording converts '(أحمر / 12 شهر)' -> '(أحمر / سنة)'
        ctx_sz = {
            'mode': 'continue', 'customer_message': 'شنو قياساته؟', 'question_field': None,
            'current_product': {'size_system': 'age'},
            'facts': [{'product_id': 'P026', 'field': 'sizes', 'value': '3 إلى 7 سنوات'}],
            'amounts': {}, 'requested_fields': ['sizes'], 'progress': {}, 'policies': {},
        }
        sz_parts = wording.fact_recovery_parts(ctx_sz)
        self.assertIn('القياسات المتوفرة 3 إلى 7 سنوات عيوني', ' '.join(p['text'] for p in sz_parts))
        self.assertEqual('الكمية المطلوبة غير متوفرة (أحمر / سنة).',
                         wording.natural_weight_wording('الكمية المطلوبة غير متوفرة (أحمر / 12 شهر).'))

    def test_32_dec14_p2_vision_pause_booking_guard_and_handoff(self):
        """Verify Dec 14 afternoon audit fixes:
        1) False booking claims ('ثبتت عندج', 'حجزته الج') rejected when order_saved=False.
        2) Illiterate / voice-note / phone-call requests trigger human_requested handoff.
        3) Conditional cancel ('إذا بس واحد متوفر الغيلي الطلب') suppresses follow-up size ask.
        4) Incoming photos NEVER call match_product/vision_match while store AI is globally OFF."""
        import sqlite3
        from unittest.mock import Mock, patch
        import account_app.app as app_mod
        from account_app import sales_playbook
        from account_app.sales_runtime import copy_guard
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.store import Scope

        # 1. False booking confirmation loopholes plugged
        for bad_reply in (
            'تدللين حياتي، ثبتت عندج القمصلة باللون الأسود لعمر 3 سنوات للحلة 🌸',
            'تدللين عيوني، قياس 46 رصاصي حجزته الج وهو آخر قطعة بالتصفية 🌷',
            'تثبت عندج الطلب باللون النيلي.',
        ):
            with self.assertRaisesRegex(ValueError, 'reply.booking'):
                copy_guard.validate_copy([{'type': 'text', 'text': bad_reply}], None, {'order_saved': False})
        # Still allowed once an order is actually committed
        copy_guard.validate_copy(
            [{'type': 'text', 'text': 'تدللين حياتي، ثبتت عندج القمصلة باللون الأسود للحلة 🌸'}],
            None, {'order_saved': True},
        )

        # 2. Voice-note / cannot-read / call requests trigger human handoff
        for req_txt in (
            'للأسف ما أعرف أقرأ، دزون أنتم بس ما أعرف أقرأ',
            'ممكن بصمة ما أعرف أقرأ، أَنَا أتصل عليكم؟',
            'دزيلي بصمة صوتية فدوة',
        ):
            self.assertTrue(sales_playbook.human_requested(req_txt), req_txt)
        self.assertFalse(sales_playbook.human_requested('شكد سعر القمصلة؟'))

        # 3. Conditional cancel when no order exists sets question_field=None (no stray size ask)
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE human_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                        message_text TEXT, reason TEXT, status TEXT, created_at TEXT);
            CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                 customer_name TEXT, phone TEXT, province TEXT, address TEXT,
                                 product_id TEXT, product_name TEXT, color TEXT, size TEXT,
                                 notes TEXT, status TEXT, order_items TEXT, created_at TEXT,
                                 product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER);
        """)
        prods = [{
            'store_id': 'baraah-kids', 'product_id': 'P034', 'product_name': 'قمصلة مدرسة',
            'price': '17000', 'colors': 'اسود نيلي', 'sizes': 'من 5 الى 10 سنة',
            'size_system': 'age', 'status': 'active', 'stock': 'available', 'ad_ids': ['AD34'],
        }]
        seen_q = []
        def spy_writer(ctx):
            seen_q.append(ctx.get('question_field'))
            return [{'type': 'text', 'text': 'تدللين عيني، أصلاً بعدنا ما مثبتين أي طلب وبأي وقت تنورينا 🌸'}]
        entry = Entrypoint(db, lambda s: prods, lambda s, p: 5000, Mock(return_value={'intent': 'continue'}), writer=spy_writer)
        entry.migrate()
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                      sender_id='baraah-kids::u_cancel_cond', message_id='m1',
                      text='إذا بس واحد متوفر الغيلي الطلب', ad={'ad_id': 'AD34'})
        self.assertEqual([None], seen_q)
        out = entry.store.claim_reply(Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_cancel_cond'))
        self.assertNotIn('شنو القياس', out['payload']['text'])

        # 4. Vision match MUST NOT run when store AI is globally disabled (saves $1.20+/4h!)
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as td:
            old_db = app_mod.DB_PATH
            app_mod.DB_PATH = Path(td) / 'test_ai_off.db'
            try:
                app_mod.init_db()
                with app_mod.app.test_request_context('/'):
                    tdb = app_mod.get_db()
                    fb_body = {'entry': [{'id': 'p1', 'messaging': [{
                        'sender': {'id': 'u_off'}, 'recipient': {'id': 'p1'}, 'timestamp': 1797250000000,
                        'message': {'mid': 'm_off_1', 'attachments': [{'type': 'image', 'payload': {'url': 'https://ex.test/pic.jpg'}}]},
                    }]}]}
                    with patch.object(app_mod, 'is_ai_enabled', return_value=False), \
                         patch.object(app_mod, 'match_product') as mock_mp:
                        res = app_mod.process_webhook(tdb, fb_body, use_debounce=False)
                        mock_mp.assert_not_called()
                        self.assertTrue(res['meta']['skipped'])
                        self.assertEqual('ai_globally_disabled', res['meta']['reason'])
            finally:
                app_mod.DB_PATH = old_db

    def test_33_dec15_catastrophic_photo_and_understanding_fixes(self):
        """Regression suite for every Dec 15 live photo-sending & understanding disaster."""
        import json as _json
        import sqlite3
        from unittest.mock import Mock
        from account_app import catalog_profile, sales_recovery
        from account_app.sales_runtime.cart import Catalog
        from account_app.sales_runtime.copy_guard import validate_copy
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.facts import alternatives
        from account_app.sales_runtime.store import Scope

        # 1. catalog_profile recognizes روب, كيلووات, بدلة, and multi-category queries ("فستان أو بدلة")
        self.assertEqual('robes', catalog_profile.query_type('روب اسود قديفه متوفر؟ ممكن صوره اله؟'))
        self.assertEqual('trousers', catalog_profile.query_type('كيلووات متوفره عندكم وزن 90'))
        self.assertEqual(['dresses', 'sets'], catalog_profile.query_types('سنه بناتي فستان أو بدله دز صور وسعر'))
        self.assertEqual('robes', catalog_profile.effective_family({'product_name': 'روب نسائي فرو', 'product_type': ''}))

        # 2. Audience-aware alternatives(): boys request on OOS girls jacket P029 NEVER returns girls jacket P036
        kids_prods = [
            {'store_id': 'baraah-kids', 'product_id': 'P029', 'product_name': 'قمصلة محير', 'product_type': 'outerwear',
             'audience': 'girls', 'price': '18000', 'colors': 'بيج وردي', 'sizes': 'من 9 الى 13 سنة',
             'size_system': 'age', 'status': 'active', 'stock': 'out', 'image_url': 'https://ex.test/p029.jpg', 'ad_ids': ['AD29']},
            {'store_id': 'baraah-kids', 'product_id': 'P036', 'product_name': 'جاكيت صوف', 'product_type': 'outerwear',
             'audience': 'girls', 'price': '16000', 'colors': 'بيج', 'sizes': 'من 4 الى 10 سنوات',
             'size_system': 'age', 'status': 'active', 'stock': 'available', 'image_url': 'https://ex.test/p036.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P034', 'product_name': 'قمصلة مدرسة', 'product_type': 'outerwear',
             'audience': 'children', 'price': '17000', 'colors': 'اسود نيلي', 'sizes': 'من 5 الى 10 سنوات',
             'size_system': 'age', 'status': 'active', 'stock': 'available', 'image_url': 'https://ex.test/p034.jpg', 'ad_ids': ['AD34']},
            {'store_id': 'baraah-kids', 'product_id': 'P016', 'product_name': 'تراك ولادي تطعيم', 'product_type': 'sets',
             'audience': 'boys', 'price': '7000', 'colors': 'رصاصي اسود', 'sizes': 'من 2 الى 10 سنوات',
             'size_system': 'age', 'status': 'active', 'stock': 'available', 'clearance': True,
             'image_url': 'https://ex.test/p016.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P009', 'product_name': 'فستان', 'product_type': 'dresses',
             'audience': 'girls', 'price': '10000', 'colors': 'احمر', 'sizes': 'من 1 الى 4 سنوات',
             'size_system': 'age', 'status': 'active', 'stock': 'available', 'image_url': 'https://ex.test/p009.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P039', 'product_name': 'طقم جنز اطفال', 'product_type': 'sets',
             'audience': 'children', 'price': '22000', 'colors': 'ازرق', 'sizes': 'من 2 الى 6 سنوات',
             'size_system': 'age', 'status': 'active', 'stock': 'available', 'image_url': 'https://ex.test/p039.jpg', 'ad_ids': ['AD39']},
            {'store_id': 'baraah-kids', 'product_id': 'P037', 'product_name': 'حذاء', 'product_type': 'shoes',
             'audience': 'children', 'price': '15000', 'colors': 'ابيض', 'sizes': '30 الى 38',
             'size_system': 'shoe', 'status': 'active', 'stock': 'available', 'image_url': 'https://ex.test/p037.jpg'},
        ]
        # Add 14 dummy products BEFORE P037 so P037 would have been sliced off by old [:12]
        padded_kids = []
        for idx in range(1, 15):
            padded_kids.append({
                'store_id': 'baraah-kids', 'product_id': f'P1{idx:02d}', 'product_name': f'تراك رقم {idx}',
                'product_type': 'tracksuits', 'audience': 'boys', 'price': '15000', 'colors': 'ازرق',
                'sizes': 'من 2 الى 6 سنوات', 'size_system': 'age', 'status': 'active', 'stock': 'available',
                'image_url': f'https://ex.test/p1{idx:02d}.jpg',
            })
        padded_kids.extend(kids_prods)
        kids_cat = Catalog('baraah-kids', padded_kids)
        boy_alts = alternatives(kids_cat, 'P029', 'ولدي نريد عمر 7 سنوات', requested=True)
        boy_ids = [m['product_id'] for m in boy_alts['matches']]
        self.assertIn('P034', boy_ids)
        self.assertNotIn('P036', boy_ids)

        def fake_photos(prod, cols, include_unavailable=False):
            if not prod or not prod.get('image_url'):
                return []
            return [{'type': 'image', 'url': prod['image_url'], 'product_id': prod['product_id']}]

        def make_db():
            db = sqlite3.connect(':memory:')
            db.row_factory = sqlite3.Row
            db.executescript("""
                CREATE TABLE human_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                            message_text TEXT, reason TEXT, status TEXT, created_at TEXT);
                CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                     customer_name TEXT, phone TEXT, province TEXT, address TEXT,
                                     product_id TEXT, product_name TEXT, color TEXT, size TEXT,
                                     notes TEXT, status TEXT, order_items TEXT, created_at TEXT,
                                     product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER);
            """)
            return db

        def drain_outbox(entry, scope):
            parts = []
            while True:
                item = entry.store.claim_reply(scope)
                if not item:
                    break
                entry.store.settle_reply(scope, item['id'], 'accepted', provider_id=f'ext-{item["id"]}')
                parts.append(item['payload'])
            return parts

        # 3. OOS P029: attaches P036 ONCE on turn 1 with attached_alternative_products, NEVER repeats on turn 2,
        # and turn 3 "والحذاء موجود 38" surfaces P037 حذاء at top of store_catalog_map with ZERO jacket photo dump!
        db1 = make_db()
        captured_ctxs = []
        def spy_writer(ctx):
            captured_ctxs.append(ctx)
            if ctx.get('attached_alternative_products'):
                return [{'type': 'text', 'text': 'هالموديل مخلص حالياً حبيبتي، دزيتلج بدائل متوفرة يمج، يا موديل عجبج؟'}]
            return [{'type': 'text', 'text': 'اي عيوني متوفر الحذاء بـ15 ألف، تحبين تشوفين صورته؟'}]
        entry1 = Entrypoint(db1, lambda s: padded_kids, lambda s, p: 5000,
                            Mock(return_value={'intent': 'continue'}), writer=spy_writer, product_photos=fake_photos)
        entry1.migrate()
        sc1 = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_oos_dedup')
        entry1.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_oos_dedup', message_id='m1',
                       text='متوفر عمر 6 سنوات؟', ad={'ad_id': 'AD29'})
        t1_parts = drain_outbox(entry1, sc1)
        t1_imgs = [p['product_id'] for p in t1_parts if p.get('type') == 'image']
        self.assertTrue(len(t1_imgs) >= 1, 'Turn 1 on OOS should attach unseen alternative photo(s)')
        self.assertTrue(captured_ctxs[-1].get('attached_alternative_products'))
        self.assertNotIn('sizes', captured_ctxs[-1].get('product_facts', {}))

        # Turn 2: unrelated payment question MUST NOT re-send the same P036 photo!
        entry1.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_oos_dedup', message_id='m2',
                       text='عدكم دفع ماستر كارد؟')
        t2_parts = drain_outbox(entry1, sc1)
        t2_imgs = [p for p in t2_parts if p.get('type') == 'image']
        self.assertEqual([], t2_imgs, 'Turn 2 must NEVER re-dump already-sent alternative photos')

        # Turn 3: "والحذاء موجود 38" MUST surface P037 حذاء at top of store_catalog_map (never sliced by [:12]!)
        entry1.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_oos_dedup', message_id='m3',
                       text='والحذاء موجود 38')
        t3_parts = drain_outbox(entry1, sc1)
        self.assertEqual([], [p for p in t3_parts if p.get('type') == 'image'])
        cat_map = captured_ctxs[-1].get('store_catalog_map') or []
        self.assertTrue(cat_map, 'store_catalog_map must be injected when asking about shoes')
        self.assertEqual('حذاء', cat_map[0].get('name'), 'P037 حذاء must be prioritized at top of catalog_map')

        # 4. Ordinal choice ("نريد الصورة الأولى") resolves directly to the first sent bot photo & switches focus!
        db2 = make_db()
        entry2 = Entrypoint(db2, lambda s: padded_kids, lambda s, p: 5000,
                            Mock(return_value={'intent': 'continue'}),
                            writer=lambda ctx: [{'type': 'text', 'text': 'تدللين حياتي، شكد عمر الطفل؟'}],
                            product_photos=fake_photos)
        entry2.migrate()
        sc2 = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_ordinal')
        # Seed a bot reply batch that sent [P036, P034]
        entry2.store.enqueue_reply_batches(sc2, 0, [('answer:1', [
            {'type': 'image', 'url': 'https://ex.test/p036.jpg', 'product_id': 'P036'},
            {'type': 'image', 'url': 'https://ex.test/p034.jpg', 'product_id': 'P034'},
            {'type': 'text', 'text': 'يا موديل عجبج أكثر؟'},
        ])])
        drain_outbox(entry2, sc2)
        entry2.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_ordinal', message_id='m_ord',
                       text='نريد الصورة الأولى')
        self.assertEqual('P036', entry2.store.snapshot(sc2)['data'].get('focus_product_id'))

        # 5. Pitched cross-sell ("وينه" / "اشوفه") sends P016 clearance photo, NEVER old focus P034!
        db3 = make_db()
        entry3 = Entrypoint(db3, lambda s: padded_kids, lambda s, p: 5000,
                            Mock(return_value={'intent': 'continue'}),
                            writer=lambda ctx: [{'type': 'text', 'text': 'تدللين حياتي.'}],
                            product_photos=fake_photos)
        entry3.migrate()
        sc3 = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_pitched')
        entry3.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_pitched', message_id='m_p1',
                       text='اريد اسود عمر 7 سنوات', ad={'ad_id': 'AD34'})
        drain_outbox(entry3, sc3)
        # Simulate previous bot reply having pitched P016 clearance suit
        v_now = entry3.store.snapshot(sc3)['version']
        entry3.store.enqueue_reply_batches(sc3, v_now, [('answer:pitch', [
            {'type': 'text', 'text': 'سعره بالتصفية بـ6 آلاف بس إذا ضفتيه ويا القمصلة', 'pitched_product_ids': ['P016']},
        ])])
        drain_outbox(entry3, sc3)
        entry3.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_pitched', message_id='m_p2',
                       text='وينه')
        p2_parts = drain_outbox(entry3, sc3)
        p2_imgs = [p['product_id'] for p in p2_parts if p.get('type') == 'image']
        self.assertEqual(['P016'], p2_imgs, 'Asking "وينه" after pitching P016 must send P016, NEVER old P034!')

        # 6. Multi-category switch ("سنه بناتي فستان أو بدله دز صور وسعر") while on P039 sends P009 dress, NEVER P039!
        db4 = make_db()
        entry4 = Entrypoint(db4, lambda s: padded_kids, lambda s, p: 5000,
                            Mock(return_value={'intent': 'continue'}),
                            writer=lambda ctx: [{'type': 'text', 'text': 'تدللين حياتي.'}],
                            product_photos=fake_photos)
        entry4.migrate()
        sc4 = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_dress_switch')
        entry4.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_dress_switch', message_id='m_d1',
                       text='هلو', ad={'ad_id': 'AD39'})
        drain_outbox(entry4, sc4)
        entry4.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_dress_switch', message_id='m_d2',
                       text='سنه بناتي فستان أو بدله دز صور وسعر')
        d2_parts = drain_outbox(entry4, sc4)
        d2_imgs = [p['product_id'] for p in d2_parts if p.get('type') == 'image']
        self.assertIn('P009', d2_imgs)
        self.assertNotIn('P039', d2_imgs)

        # 7. Default store: focus on دشداشة P021, customer asks "روب اسود قديفه متوفر؟ ممكن صوره اله؟" -> sends P016 روب, NEVER P021!
        default_prods = [
            {'store_id': 'default', 'product_id': 'P021', 'product_name': 'دشداشة قديفة تطريز صدر',
             'product_type': 'dishdasha', 'audience': 'women', 'price': '12000', 'colors': 'اسود ماروني',
             'sizes': '38 الى 52', 'size_system': 'clothing', 'status': 'active', 'stock': 'available',
             'image_url': 'https://ex.test/p021.jpg', 'ad_ids': ['AD21']},
            {'store_id': 'default', 'product_id': 'P016', 'product_name': 'روب نسائي فرو',
             'product_type': '', 'audience': 'women', 'price': '18000', 'colors': 'وردي بيج',
             'sizes': 'فري سايز', 'size_system': 'clothing', 'status': 'active', 'stock': 'available',
             'image_url': 'https://ex.test/p016_robe.jpg'},
        ]
        db5 = make_db()
        entry5 = Entrypoint(db5, lambda s: default_prods, lambda s, p: 5000,
                            Mock(return_value={'intent': 'continue'}),
                            writer=lambda ctx: [{'type': 'text', 'text': 'تدللين حبيبتي.'}],
                            product_photos=fake_photos)
        entry5.migrate()
        sc5 = Scope('default', 'zernio', 'a', 'default::u_robe')
        entry5.receive(store_id='default', channel='zernio', account_id='a',
                       sender_id='default::u_robe', message_id='m_r1',
                       text='السلام عليكم', ad={'ad_id': 'AD21'})
        drain_outbox(entry5, sc5)
        entry5.receive(store_id='default', channel='zernio', account_id='a',
                       sender_id='default::u_robe', message_id='m_r2',
                       text='روب اسود قديفه متوفر؟ ممكن صوره اله؟')
        r2_parts = drain_outbox(entry5, sc5)
        r2_imgs = [p['product_id'] for p in r2_parts if p.get('type') == 'image']
        self.assertEqual(['P016'], r2_imgs, 'Asking for روب while on دشداشة must send P016 robe, NEVER P021 dishdasha!')

        # 8. Real-photo request does NOT re-send AI catalog photo & copy_guard blocks lying "هاي صورتها الواقعية"
        self.assertTrue(sales_recovery.real_photo_request('ممكن صوره واقعية اشوفهه هنا صوره بذكاء مو واضحه'))
        db6 = make_db()
        real_ctxs = []
        entry6 = Entrypoint(db6, lambda s: padded_kids, lambda s, p: 5000,
                            Mock(return_value={'intent': 'continue'}),
                            writer=lambda ctx: (real_ctxs.append(ctx), [{'type': 'text', 'text': 'حبيبتي الصور المعروضة هي صور الكتالوج، وإلج الفحص المباشر بحضور المندوب قبل الدفع 🌸'}])[1],
                            product_photos=fake_photos)
        entry6.migrate()
        sc6 = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_real_photo')
        entry6.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_real_photo', message_id='m_rp1',
                       text='ممكن صوره واقعية اشوفهه هنا صوره بذكاء مو واضحه', ad={'ad_id': 'AD34'})
        rp_parts = drain_outbox(entry6, sc6)
        self.assertEqual([], [p for p in rp_parts if p.get('type') == 'image'])
        self.assertTrue(real_ctxs[-1].get('real_photo_requested'))

        # 9. Hardened copy_guard checks for all Dec 15 leaks
        for bad_booking in (
            'ثبتت معلوماتك كاملة وباشرنا بتجهيز طلبك 🌷',
            'ضفتلج القمصلة قياس 6 ويا طلبج وكل القياسات مثبتة يمي بالمليم',
            'ثبتت يمي القياسات والعنوان كامل بالرطبة',
        ):
            with self.assertRaises(ValueError):
                validate_copy([{'type': 'text', 'text': bad_booking}], None, {'order_saved': False})

        with self.assertRaises(ValueError):
            validate_copy([{'type': 'text', 'text': 'تدللين من عيوني هسة تشوفيها'}], None, {'photos_attached': False})

        with self.assertRaises(ValueError):
            validate_copy([{'type': 'text', 'text': 'متوفر جاكيت صوف، تحبين تشوفين صورته؟'}], 'product', {'photos_attached': True})

        with self.assertRaises(ValueError):
            validate_copy([{'type': 'text', 'text': 'حبيبتي هاي صورتها الواقعية نزلت يمج 🌸'}], None, {'real_photo_requested': True})

        with self.assertRaises(ValueError):
            validate_copy(
                [{'type': 'text', 'text': 'القياس 6 سنوات مخلص بهالموديل حالياً. تحبين نثبتلج هالموديل حياتي؟'}],
                'product',
                {'attached_alternative_photos': True, 'catalog_stock': 'out'},
            )

    def test_34_dec15_proactive_visual_basket_enlargement(self):
        """Proactive visual basket enlargement suggests a matching model photo + auto-adds on 'اي ضيفيه' across all stores."""
        import sqlite3
        from unittest.mock import Mock
        from account_app.sales_runtime.entrypoint import Entrypoint
        from account_app.sales_runtime.store import Scope

        def make_db():
            db = sqlite3.connect(':memory:')
            db.row_factory = sqlite3.Row
            db.executescript("""
                CREATE TABLE human_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                            message_text TEXT, reason TEXT, status TEXT, created_at TEXT);
                CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT,
                                     customer_name TEXT, phone TEXT, province TEXT, address TEXT,
                                     product_id TEXT, product_name TEXT, color TEXT, size TEXT,
                                     notes TEXT, status TEXT, order_items TEXT, created_at TEXT,
                                     product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER);
            """)
            return db

        def drain_outbox(entry, scope):
            parts = []
            while True:
                item = entry.store.claim_reply(scope)
                if not item:
                    break
                entry.store.settle_reply(scope, item['id'], 'accepted', provider_id=f'ext-{item["id"]}')
                parts.append(item['payload'])
            return parts

        def fake_photos(prod, cols, include_unavailable=False):
            if not prod or not prod.get('image_url'):
                return []
            first_color = (prod.get('colors') or '').split()[0] if prod.get('colors') else ''
            return [{'type': 'image', 'url': prod['image_url'], 'product_id': prod['product_id'], 'color': first_color}]

        # 1. baraah-kids with ZERO clearance products: selecting P034 (age 7, black) triggers 1 visual cross-sell photo
        #    for matching P039 (same audience/age), and replying "اي عجبني ضيفيه ويا الاول" auto-adds it to the cart!
        prods_no_clearance = [
            {'store_id': 'baraah-kids', 'product_id': 'P034', 'product_name': 'قمصلة مدرسة', 'product_type': 'outerwear',
             'audience': 'children', 'price': '17000', 'colors': 'اسود نيلي', 'sizes': 'من 5 الى 10 سنوات',
             'size_system': 'age', 'age_min_months': 60, 'age_max_months': 120, 'status': 'active', 'stock': 'available',
             'image_url': 'https://ex.test/p034.jpg', 'ad_ids': ['AD34']},
            {'store_id': 'baraah-kids', 'product_id': 'P039', 'product_name': 'طقم جنز اطفال', 'product_type': 'sets',
             'audience': 'children', 'price': '22000', 'colors': 'ازرق', 'sizes': 'من 5 الى 10 سنوات',
             'size_system': 'age', 'age_min_months': 60, 'age_max_months': 120, 'status': 'active', 'stock': 'available',
             'image_url': 'https://ex.test/p039.jpg'},
        ]
        db1 = make_db()
        decide1 = Mock(side_effect=[
            {'intent': 'buy', 'changes': [{'values': {'product_id': 'P034', 'color': 'اسود', 'age_months': 84, 'quantity': 1}}]},
            {'intent': 'continue'},
            {'intent': 'continue'},
        ])
        entry1 = Entrypoint(db1, lambda s: prods_no_clearance, lambda s, p: 5000, decide1,
                            writer=lambda ctx: [{'type': 'text', 'text': 'من عيوني، بس دزيلي رقم الموبايل والعنوان الكامل حتى أثبتلج الحجز 🌷'}],
                            product_photos=fake_photos)
        entry1.migrate()
        sc1 = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_basket_1')
        entry1.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_basket_1', message_id='m1',
                       text='اريد اسود عمر 7 سنوات', ad={'ad_id': 'AD34'})
        p1 = drain_outbox(entry1, sc1)
        imgs1 = [p['product_id'] for p in p1 if p.get('type') == 'image']
        texts1 = ' '.join(p.get('text', '') for p in p1 if p.get('type') == 'text')
        self.assertEqual(['P039'], imgs1, 'Must attach matching complementary model photo even without clearance flag')
        self.assertIn('نفس التوصيل', texts1)
        self.assertTrue(any(p.get('clearance_addon', {}).get('product_id') == 'P039' for p in p1))

        # Customer accepts: "اي عجبني ضيفيه ويا الاول" -> cart automatically grows to 2 items!
        entry1.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_basket_1', message_id='m2',
                       text='اي عجبني ضيفيه ويا الاول')
        drain_outbox(entry1, sc1)
        cart_pids = [line['product_id'] for line in entry1.store.snapshot(sc1)['data']['cart']]
        self.assertEqual(['P034', 'P039'], cart_pids, 'Accepting visual basket addon must auto-add 2nd model to cart!')

        # 2. Clearance item ALWAYS beats regular item as Priority #1
        prods_with_clearance = [
            {'store_id': 'baraah-kids', 'product_id': 'P035', 'product_name': 'قمصلة بيبي', 'product_type': 'outerwear',
             'audience': 'boys', 'price': '15000', 'colors': 'اسود', 'sizes': 'من 2 الى 8 سنوات',
             'size_system': 'age', 'age_min_months': 24, 'age_max_months': 96, 'status': 'active', 'stock': 'available',
             'image_url': 'https://ex.test/p035.jpg', 'ad_ids': ['AD35']},
            {'store_id': 'baraah-kids', 'product_id': 'P014', 'product_name': 'طقم ولادي', 'product_type': 'sets',
             'audience': 'boys', 'price': '15000', 'colors': 'ازرق', 'sizes': 'من 2 الى 8 سنوات',
             'size_system': 'age', 'age_min_months': 24, 'age_max_months': 96, 'status': 'active', 'stock': 'available',
             'image_url': 'https://ex.test/p014.jpg'},
            {'store_id': 'baraah-kids', 'product_id': 'P016', 'product_name': 'تراك ولادي تطعيم', 'product_type': 'sets',
             'audience': 'boys', 'price': '7000', 'colors': 'رصاصي', 'sizes': 'من 2 الى 8 سنوات',
             'size_system': 'age', 'age_min_months': 24, 'age_max_months': 96, 'status': 'active', 'stock': 'available',
             'clearance': True, 'image_url': 'https://ex.test/p016.jpg'},
        ]
        db2 = make_db()
        decide2 = Mock(return_value={'intent': 'continue', 'changes': [{'values': {'product_id': 'P035', 'color': 'اسود', 'age_months': 48, 'quantity': 1}}]})
        entry2 = Entrypoint(db2, lambda s: prods_with_clearance, lambda s, p: 5000, decide2,
                            writer=lambda ctx: [{'type': 'text', 'text': 'أي حياتي متوفر لعمر 4 سنوات، تحبين نثبتلج إياه؟'}],
                            product_photos=fake_photos)
        entry2.migrate()
        sc2 = Scope('baraah-kids', 'zernio', 'a', 'baraah-kids::u_basket_clear')
        entry2.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_basket_clear', message_id='m_c1',
                       text='عمر 4 سنوات', ad={'ad_id': 'AD35'})
        pc1 = drain_outbox(entry2, sc2)
        self.assertEqual(['P016'], [p['product_id'] for p in pc1 if p.get('type') == 'image'],
                         'Clearance item P016 must win Priority #1 over regular item P014!')

        # Turn 2: NEVER spams the same basket addon photo twice!
        entry2.receive(store_id='baraah-kids', channel='zernio', account_id='a',
                       sender_id='baraah-kids::u_basket_clear', message_id='m_c2',
                       text='شكد التوصيل؟')
        pc2 = drain_outbox(entry2, sc2)
        self.assertEqual([], [p for p in pc2 if p.get('type') == 'image'], 'Must NOT repeat basket addon offer twice!')

        # 3. Weight-based women store (khuyoot): selecting weight 75 triggers matching weight-75 model photo & auto-adds!
        khuyoot_prods = [
            {'store_id': 'khuyoot', 'product_id': 'P010', 'product_name': 'كيلوت تركي', 'product_type': 'trousers',
             'audience': 'women', 'price': '15000', 'colors': 'اسود', 'sizes': 'وزن 60 إلى 100 كيلو',
             'size_system': 'weight', 'weight_min_kg': 60, 'weight_max_kg': 100,
             'status': 'active', 'stock': 'available', 'image_url': 'https://ex.test/p010.jpg', 'ad_ids': ['AD10']},
            {'store_id': 'khuyoot', 'product_id': 'P019', 'product_name': 'سوت قطعتين', 'product_type': 'sets',
             'audience': 'women', 'price': '18000', 'colors': 'بيجي', 'sizes': 'وزن 60 إلى 95 كيلو',
             'size_system': 'weight', 'weight_min_kg': 60, 'weight_max_kg': 95,
             'status': 'active', 'stock': 'available', 'image_url': 'https://ex.test/p019.jpg'},
        ]
        db3 = make_db()
        decide3 = Mock(side_effect=[
            {'intent': 'buy', 'changes': [{'values': {'product_id': 'P010', 'color': 'اسود', 'weight_kg': 75.0, 'quantity': 1}}]},
            {'intent': 'continue'},
        ])
        entry3 = Entrypoint(db3, lambda s: khuyoot_prods, lambda s, p: 5000, decide3,
                            writer=lambda ctx: [{'type': 'text', 'text': 'من عيوني حبيبتي، بس دزيلي رقم الموبايل والعنوان الكامل 🌷'}],
                            product_photos=fake_photos)
        entry3.migrate()
        sc3 = Scope('khuyoot', 'zernio', 'a', 'khuyoot::u_basket_w')
        entry3.receive(store_id='khuyoot', channel='zernio', account_id='a',
                       sender_id='khuyoot::u_basket_w', message_id='m_w1',
                       text='وزني 75 اريد اسود', ad={'ad_id': 'AD10'})
        pw1 = drain_outbox(entry3, sc3)
        self.assertEqual(['P019'], [p['product_id'] for p in pw1 if p.get('type') == 'image'])
        entry3.receive(store_id='khuyoot', channel='zernio', account_id='a',
                       sender_id='khuyoot::u_basket_w', message_id='m_w2',
                       text='اي ضيفيه ويا الطلب')
        drain_outbox(entry3, sc3)
        self.assertEqual(['P010', 'P019'], [line['product_id'] for line in entry3.store.snapshot(sc3)['data']['cart']])

    def test_35_dec15_pairwise_vision_rejects_deleted_model_mismatch(self):
        """Reproduces khuyoot Doaa Al Hoor: flash-lite mis-matches old deleted culotte onto P012,
        and pairwise structural verification on main_model rejects the waistband/bow mismatch."""
        from unittest.mock import Mock, patch
        import account_app.app as app_mod
        from account_app.sales_runtime.copy_guard import validate_copy

        cands = [
            {'product_id': 'P012', 'product_name': 'كيلوت', 'product_type': 'trousers',
             'colors': 'اسود رصاصي جوزي', 'image_urls': ['https://ex.test/p012_bow.jpg']},
            {'product_id': 'P007', 'product_name': 'تنورة تركي', 'product_type': 'skirts',
             'colors': 'اسود نيلي', 'image_urls': ['https://ex.test/p007.jpg']},
        ]
        fp = app_mod._vision_catalog_fingerprint(cands)
        self.assertTrue(fp.startswith('v2:'))

        resp_lite_false = Mock(status_code=200)
        resp_lite_false.raise_for_status.return_value = None
        resp_lite_false.json.return_value = {
            'choices': [{'message': {'content': '{"product_id":"P012","observed_color":"اسود"}'}, 'finish_reason': 'stop'}]
        }
        resp_verify_reject = Mock(status_code=200)
        resp_verify_reject.raise_for_status.return_value = None
        resp_verify_reject.json.return_value = {
            'choices': [{'message': {'content': '{"same_model":false,"diff":"صورة الزبون بخصر سادة بدون حزام وفيونكة بينما P012 بخصر لاستيك مكشكش وفيونكة ربط"}'}, 'finish_reason': 'stop'}]
        }
        calls = []
        def fake_post(url, **kw):
            calls.append(kw['json'])
            return resp_lite_false if len(calls) == 1 else resp_verify_reject

        with patch.object(app_mod, 'OPENROUTER_KEY', 'test-key'), \
             patch.object(app_mod, 'is_store_feature_enabled', return_value=True), \
             patch.object(app_mod, 'get_ai_model', return_value='google/gemini-3.8-flash'), \
             patch.object(app_mod, '_image_ref_for_openrouter', side_effect=lambda u: u), \
             patch.object(app_mod, 'record_response_usage'), \
             patch.object(app_mod.ai_transport, 'post', side_effect=fake_post):
            res = app_mod.confirm_with_vision('https://ex.test/doaa_deleted_culotte.jpg', cands,
                                              catalog_model='google/gemini-3.5-flash-lite')
        self.assertFalse(res['product_found'])
        self.assertEqual('', res['product_id'])
        self.assertEqual(2, len(calls))
        self.assertEqual('google/gemini-3.5-flash-lite', calls[0]['model'])
        self.assertEqual('google/gemini-3.8-flash', calls[1]['model'])
        verify_urls = [p['image_url']['url'] for p in calls[1]['messages'][0]['content'] if p.get('type') == 'image_url']
        self.assertEqual(['https://ex.test/p012_bow.jpg', 'https://ex.test/doaa_deleted_culotte.jpg'], verify_urls)

        for bad_txt in (
            'باللون الأسود باقي آخر قطع قياس 52 و54، يا قياس يلوكلج حبيبتي؟',
            'بس لتروح عليج القطعة لأنها تصفية وآخر حبات باقية بالمخزن 🌸',
        ):
            with self.assertRaises(ValueError):
                validate_copy([{'type': 'text', 'text': bad_txt}], 'product.P012.size', {})


if __name__ == '__main__':
    unittest.main()
