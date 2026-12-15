"""End-to-end regressions & Iraqi buyer simulations for Ultimate Sales System v3 (Dec 15 Blueprint)."""
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import account_app.app as m
from account_app.sales_runtime import Scope, contact, copy_guard, facts, hybrid_playbook, intent, negotiation
from account_app.sales_runtime.cart import Catalog
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.response import Responses
from account_app.sales_runtime.runtime import Runtime
from account_app.sales_runtime.store import Store


class ConversionV3BlueprintTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY, sender_id TEXT, store_id TEXT, customer_name TEXT,
                phone TEXT, province TEXT, address TEXT, product_id TEXT, product_name TEXT,
                color TEXT, size TEXT, notes TEXT, status TEXT, order_items TEXT,
                created_at TEXT, product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER
            );
            CREATE TABLE human_reviews (
                id INTEGER PRIMARY KEY, sender_id TEXT, store_id TEXT, message_text TEXT,
                reason TEXT, status TEXT, created_at TEXT
            );
            CREATE TABLE product_questions (
                id INTEGER PRIMARY KEY, store_id TEXT, product_id TEXT, product_name TEXT,
                topic TEXT, question TEXT, question_key TEXT, answer TEXT, guidance TEXT,
                status TEXT DEFAULT 'pending', sender_id TEXT, review_id INTEGER,
                created_at TEXT, updated_at TEXT,
                UNIQUE(store_id, product_id, topic, question_key)
            );
        ''')
        self.store = Store(self.db)
        self.store.migrate()
        from account_app.sales_runtime.orders import migrate_tasks
        migrate_tasks(self.db)
        self.products_baraah = [
            {
                'product_id': 'P034', 'store_id': 'baraah-kids', 'product_name': 'قمصلة مدرسة',
                'price': '17000', 'stock': 'متوفر', 'status': 'active',
                'sizes': 'من 5 الى 10 سنة', 'colors': 'اسود نيلي', 'audience': 'children',
                'fabric': 'تركي', 'lining': 'فرو', 'offer': 'عرض خاص الكمية محدودة',
                'ad_id': '120252420612220095', 'ad_ids': ['120252420612220095'],
                'product_family': 'outerwear', 'product_type': 'outerwear',
                'image_url': 'https://cdn.example/p034.jpg',
            },
            {
                'product_id': 'P038', 'store_id': 'baraah-kids', 'product_name': 'فستان كروهات',
                'price': '12000', 'stock': 'متوفر', 'status': 'active',
                'sizes': 'من 2 الى 6 سنوات', 'colors': 'اسود', 'audience': 'girls',
                'fabric': 'تركي شتوي', 'offer': 'عرض خاص الكمية محدودة',
                'ad_id': '120252428559860095', 'ad_ids': ['120252428559860095'],
                'product_family': 'dresses', 'product_type': 'dresses',
                'image_url': 'https://cdn.example/p038.jpg',
            },
            {
                'product_id': 'P035', 'store_id': 'baraah-kids', 'product_name': 'قمصلة بيبي',
                'price': '15000 قطعتين ب 25 الف', 'stock': 'متوفر', 'status': 'active',
                'sizes': 'من 1 الى 4 سنوات', 'colors': 'اسود نيلي', 'audience': 'boys',
                'fabric': 'تركي', 'lining': 'فرو', 'offer': 'عرض خاص سعر القطعة ب 15 الف',
                'ad_id': '120252420651730095', 'ad_ids': ['120252420651730095'],
                'product_family': 'outerwear', 'product_type': 'outerwear',
                'image_url': 'https://cdn.example/p035.jpg',
            },
            {
                'product_id': 'P039', 'store_id': 'baraah-kids', 'product_name': 'طقم جنز اطفال',
                'price': '22000', 'stock': 'متوفر', 'status': 'active',
                'sizes': 'من 5 الى 12 سنة', 'colors': 'ازرق', 'audience': 'children',
                'fabric': 'جنز', 'offer': 'عرض خاص الكمية محدودة',
                'ad_id': '120252432114570095', 'ad_ids': ['120252432114570095'],
                'product_family': 'sets', 'product_type': 'sets',
                'image_url': 'https://cdn.example/p039.jpg',
            },
        ]
        self.products_khuyoot = [
            {
                'product_id': 'K01', 'store_id': 'khuyoot', 'product_name': 'كيلوت قديم',
                'price': '15000', 'stock': 'نفذ', 'status': 'active',
                'sizes': 'من 44 الى 54', 'colors': 'اسود', 'audience': 'women',
                'product_family': 'trousers', 'product_type': 'trousers',
                'image_url': 'https://cdn.example/k01.jpg',
            },
            {
                'product_id': 'K02', 'store_id': 'khuyoot', 'product_name': 'كيلوت شتوي',
                'price': '15000', 'stock': 'متوفر', 'status': 'active',
                'sizes': 'من 44 الى 54', 'colors': 'اسود جوزي', 'audience': 'women',
                'fabric': 'دبل ايطالي ثخين', 'product_family': 'trousers', 'product_type': 'trousers',
                'image_url': 'https://cdn.example/k02.jpg',
            },
        ]

    def tearDown(self):
        self.db.close()

    def _loader(self, store_id):
        if store_id == 'khuyoot':
            return Catalog('khuyoot', self.products_khuyoot)
        return Catalog('baraah-kids', self.products_baraah)

    @staticmethod
    def _photos(product, colors=None, include_unavailable=False):
        url = (product or {}).get('image_url')
        return [dict(type='image', url=url)] if url else []

    # ── 1. Ghost Booking & Checkout Drop-off Killers ──────────────────────
    def test_1a_fallujah_contact_with_imta_eta_is_contact_only_and_commits_order(self):
        """Replay of 07716111632: address+phone + 'امتى يوصل بدون زحمه' must commit real order!"""
        msg = 'العنوان انبار فلوجه حي الضباط الثانيه قرب جامع المدلل الرقم 07716111632\nامتى يوصل بدون زحمه'
        self.assertTrue(contact.contact_only(msg))
        self.assertEqual('الأنبار', contact.declarations(msg, {}).get('province'))

        plan = Mock(return_value=dict(intent='continue', changes=[dict(values=dict(product_id='P039', size='8 سنوات'))]))
        entry = Entrypoint(self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan)
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='s1',
                      message_id='m1', text='اريد عمر 8 سنوات',
                      media_kind='image', media_ref='img1') if False else None
        # Focus P039 via text turn then send Fallujah address+phone+ETA
        res1 = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='s1',
                             message_id='m1', text='عمر 8 سنوات', ad={'ad_id': '120252432114570095'})
        # Explicitly put P039 into cart via decide mock on m1 (P039 is single-color ازرق auto-filled)
        plan.return_value = dict(intent='continue', changes=[])
        res2 = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='s1',
                             message_id='m2', text=msg)
        self.assertEqual('booked', res2['action'], res2)
        orders = self.db.execute('SELECT phone, province, total_amount FROM orders').fetchall()
        self.assertEqual(1, len(orders))
        self.assertEqual(('07716111632', 'الأنبار', 27000), tuple(orders[0]))

    def test_1b_hilla_address_before_color_then_color_reply_commits_order(self):
        """Replay of 07726701340: address+phone sent FIRST while color pending, then 'اسود' -> real order!"""
        plan = Mock(side_effect=[
            dict(intent='continue', changes=[dict(values=dict(product_id='P035', size='3 سنوات'))]),
            dict(intent='continue', changes=[]),
        ])
        writer = Mock(return_value=[dict(type='text', text='بس اختاريلي يا لون، الأسود لو النيلي؟')])
        entry = Entrypoint(self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'a', 'hilla1')
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='hilla1',
                      message_id='m1', text='مرحبا عمر 3 سنوات متوفر؟', ad={'ad_id': '120252420651730095'})
        # Settle Turn 1 color question so Turn 2 waits for explicit color
        p1 = entry.store.claim_reply(scope)
        if p1:
            entry.store.settle_reply(scope, p1['id'], 'accepted', 'r1')
        res2 = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='hilla1',
                             message_id='m2', text='العنوان / الحله/ حي السجاد/ قرب محطه ابو عجاج 07726701340')
        self.assertEqual('continue', res2['action'], res2)
        p2 = entry.store.claim_reply(scope)
        if p2:
            entry.store.settle_reply(scope, p2['id'], 'accepted', 'r2')
        res3 = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='hilla1',
                             message_id='m3', text='اسود')
        self.assertEqual('booked', res3['action'], res3)
        orders = self.db.execute('SELECT phone, province, color FROM orders').fetchall()
        self.assertEqual(1, len(orders))
        self.assertEqual(('07726701340', 'بابل', 'أسود'), tuple(orders[0]))

    def test_1c_multiline_gratitude_with_thabiti_settles_quoted_price(self):
        """Replay of khuyoot 07817339460: 'عاشت ايدج...\nتمام ثبتيلي\nشكرا' clears price.accept!"""
        state = {
            'price_request': {'amount': 28000, 'basis': 'total', 'text': 'خصم'},
            'conditions': [{'kind': 'price', 'status': 'pending', 'text': 'خصم'}],
            'contact': {'phone': '07817339460', 'province': 'بغداد', 'address': 'الغزالية'},
        }
        quote = {'items': [{'product_id': 'K02', 'quantity': 2}], 'base_product_total': 30000,
                 'product_total': 29000, 'discount': 1000, 'delivery_fee': 5000, 'total': 34000,
                 'request_satisfied': False}
        recent_replies = [{'question_field': 'price.accept', 'quote_total': 34000,
                           'quote_key': negotiation.offer_signature(quote)}]
        negotiation.settle(state, quote, recent_replies, 'عاشت ايدج حبيبتي تسلمين والله\nتمام ثبتيلي\nشكرا', 99)
        self.assertTrue(quote['request_satisfied'])
        self.assertEqual([], state['conditions'])

    def test_1d_copy_guard_blocks_ghost_booking_and_truncation_and_allows_owner_door_inspection(self):
        # Ghost booking variants blocked when order_saved=False
        for bad in (
            'تدللين من عيوني حبيبتي، تم تثبيت طلبج للقطعتين بكل تفاصيلهن 🌷',
            'وتلبسيهن بألف عافية يا رب',
            'عاشت إيدج حياتي، بس ي',
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                copy_guard.validate_copy([dict(type='text', text=bad)], None, dict(order_saved=False))
        # Owner Decision 1=(أ) pre-payment door inspection (0 IQD including delivery on refusal) allowed!
        good_inspect = (
            'حبيبتي شرط الفحص المباشر كدام المندوب قبل الدفع؛ '
            'وإذا ما عجبتج القطعة أو ما ناسب القياس ترجع ويه المندوب بدون ما تدفعين ولا دينار حتى التوصيل 🌸'
        )
        copy_guard.validate_copy([dict(type='text', text=good_inspect)], None, dict(order_saved=False))
        # Post-delivery exchange/return MUST stay strictly blocked!
        with self.assertRaisesRegex(ValueError, 'reply.exchange_return'):
            copy_guard.validate_copy([dict(type='text', text='أكيد عيوني اكو استبدال بعد الاستلام')], None, dict(order_saved=False))

    # ── 2. False Pauses & Soft Deadlines & Unresolved Photo Rescue ────────
    def test_2a_hypothetical_eta_question_does_not_create_delivery_deadline_pause(self):
        self.assertIsNone(intent.constraint('اذا اطلبه اليوم يوصل باجر'))
        self.assertIsNone(intent.constraint('اذا اوصي القمصلة توصلني باجر ؟'))
        # Hard ultimatum MUST still trigger delivery_deadline!
        self.assertEqual('delivery_deadline', intent.constraint('اريده باجر الصبح ضروري')['kind'])
        self.assertEqual('delivery_deadline', intent.constraint('اذا يوصل اليوم حجزيلي')['kind'])

    def test_2b_soft_occasion_deadline_replies_honestly_without_freezing_customer(self):
        """Replay of HOT DROP #42: 'عندي مناسبه يوم الاربعاء واني اريده باجر' keeps AI alive & blocks premature booking!"""
        plan = Mock(return_value=dict(intent='continue', changes=[dict(values=dict(product_id='P034', size='6 سنوات'))]))
        captured = {}
        def writer(ctx):
            captured.update(ctx)
            return [dict(type='text', text='التوصيل خلال 24 ساعة إلى يومين وما نكدر نضمن باجر بالضبط، إذا يناسبج هالوقت تحبين نثبته إلج؟')]
        entry = Entrypoint(self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan, writer=writer)
        out = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='occ1',
                            message_id='m1', text='عندي مناسبه يوم الاربعاء واني اريده باجر',
                            ad={'ad_id': '120252420612220095'})
        self.assertEqual('continue', out['action'])
        self.assertEqual('delivery_deadline.accept', captured['question_field'])
        self.assertIn('soft_delivery_deadline', captured['hybrid_sales_playbook']['situations'])
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def test_2c_first_unknown_single_photo_with_age_sends_matching_photos_instead_of_pausing(self):
        """Replay of 82 unresolved single-photo leads: attach matching age photos instead of silence!"""
        plan = Mock(return_value=dict(intent='continue'))
        writer = Mock(return_value=[dict(type='text', text='دزيلي اسم الموديل')])
        entry = Entrypoint(
            self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan, writer=writer,
            media=lambda *args: dict(status='unknown', product_ids=[]),
            product_photos=self._photos,
        )
        scope = Scope('baraah-kids', 'zernio', 'a', 'img_rescue')
        res = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='img_rescue',
                            message_id='m1', text='عمر 4 سنوات متوفر؟', media_kind='image', media_ref='unknown-img-1')
        self.assertEqual('media_unresolved', res['action'])
        self.assertEqual('active', entry.store.snapshot(scope)['data']['control_mode'])
        outbox = self.db.execute('SELECT payload FROM sales_v2_outbox WHERE scope=?', (scope.key,)).fetchall()
        types = [json.loads(r[0])['type'] for r in outbox]
        self.assertIn('image', types)

    # ── 3. Zero Dead-Ends, Ad-Click Hook, Anti-Cliché & Instant OOS Photos ─
    def test_3a_single_size_availability_on_single_and_multi_color_never_dead_ends(self):
        # Single-color P038 ("موجود عمر 5") -> purchase_intent (NOT None!)
        plan1 = Mock(return_value=dict(intent='continue', changes=[dict(values=dict(product_id='P038', size='5 سنوات'))]))
        cap1 = {}
        def w1(ctx):
            cap1.update(ctx)
            return [dict(type='text', text='أي متوفر عمر 5 سنوات باللون الأسود. تحبين أثبته إلج؟')]
        entry1 = Entrypoint(self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan1, writer=w1)
        entry1.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='p38',
                       message_id='m1', text='موجود عمر 5', ad={'ad_id': '120252428559860095'})
        self.assertEqual('purchase_intent', cap1['question_field'])

        # Multi-color P034 ("اكو قياس 6 سنة") -> color question (NOT None!)
        plan2 = Mock(return_value=dict(intent='continue', changes=[dict(values=dict(product_id='P034', size='6 سنوات'))]))
        cap2 = {}
        def w2(ctx):
            cap2.update(ctx)
            return [dict(type='text', text='أي متوفر 6 سنوات، يا لون يعجبج الأسود لو النيلي؟')]
        entry2 = Entrypoint(self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan2, writer=w2)
        entry2.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='p34',
                       message_id='m1', text='اكو قياس 6 سنة', ad={'ad_id': '120252420612220095'})
        self.assertTrue((cap2['question_field'] or '').endswith('.color'), cap2.get('question_field'))

    def test_3b_checkout_bridge_keeps_contact_cta_alive_on_eta_side_question(self):
        """Replay of HOT DROP #50: after contact.details asked, customer asks 'يمته توصل' -> keep contact CTA!"""
        plan = Mock(side_effect=[
            dict(intent='buy', changes=[dict(values=dict(product_id='P038', size='4 سنوات'))]),
            dict(intent='continue', changes=[]),
        ])
        seen_questions = []
        def writer(ctx):
            seen_questions.append(ctx['question_field'])
            return [dict(type='text', text='التوصيل خلال 24 ساعة ليومين، دزيلي الرقم والعنوان حتى أثبتلج الحجز؟')]
        entry = Entrypoint(self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan, writer=writer)
        scope = Scope('baraah-kids', 'zernio', 'a', 'eta_bridge')
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='eta_bridge',
                      message_id='m1', text='اريد عمر 4 سنوات', ad={'ad_id': '120252428559860095'})
        p = entry.store.claim_reply(scope)
        entry.store.settle_reply(scope, p['id'], 'accepted', 'r1')
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='eta_bridge',
                      message_id='m2', text='يمته توصل')
        self.assertEqual(['contact.details', 'contact.details'], seen_questions)

    def test_3c_facebook_ad_payment_button_injects_unit_price_and_value_hook(self):
        """Replay of 0/15 payment_method ad clicks: inject unit_price + ad_click_value_hook!"""
        plan = Mock(return_value=dict(intent='continue', changes=[]))
        captured = {}
        def writer(ctx):
            captured.update(ctx)
            return [dict(type='text', text='الدفع عند الاستلام بعد الفحص، سعر القمصلة {{unit_price}}. شكد عمر الطفل؟')]
        entry = Entrypoint(self.db, lambda s: self.products_baraah, lambda s, p: 5000, plan, writer=writer)
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a', sender_id='ad_pay',
                      message_id='m1', text='كيفية الدفع؟', ad={'ad_id': '120252420612220095'})
        self.assertEqual(17000, captured['amounts'].get('unit_price'))
        self.assertIn('ad_click_value_hook', captured['hybrid_sales_playbook']['situations'])

    def test_3d_generic_offer_cliche_suppressed_while_real_bundle_kept(self):
        # P034 has boilerplate 'عرض خاص الكمية محدودة' -> MUST return None (stop robotic Turn-1 spam!)
        self.assertIsNone(hybrid_playbook.extract_product_promotions(self.products_baraah[0]))
        # P035 has real '15000 قطعتين ب 25 الف' -> MUST stay active!
        promos = hybrid_playbook.extract_product_promotions(self.products_baraah[2])
        self.assertIsNotNone(promos)
        self.assertTrue(promos['offer'])

    def test_3e_instant_oos_alternative_photos_work_for_khuyoot_and_choice_alts_include_children(self):
        # khuyoot OOS K01 -> instantly attaches K02 photo!
        plan = Mock(return_value=dict(intent='continue', changes=[]))
        writer = Mock(return_value=[dict(type='text', text='هالموديل مخلص بس شوفي البديل المتوفر بالصورة، يعجبج؟')])
        entry = Entrypoint(self.db, lambda s: self.products_khuyoot, lambda s, p: 5000, plan, writer=writer,
                           product_photos=self._photos,
                           media=lambda *args: dict(status='matched', product_ids=['K01']))
        scope = Scope('khuyoot', 'chatwoot', 'a', 'oos_k')
        entry.receive(store_id='khuyoot', channel='chatwoot', account_id='a', sender_id='oos_k',
                      message_id='m1', text='متوفر قياس 50؟', media_kind='image', media_ref='k01-img')
        outbox = [json.loads(r[0]) for r in self.db.execute('SELECT payload FROM sales_v2_outbox WHERE scope=?', (scope.key,)).fetchall()]
        self.assertTrue(any(p.get('type') == 'image' and p.get('url') == 'https://cdn.example/k02.jpg' for p in outbox), outbox)

        # choice_alternatives from boys P035 (1-4y) when customer asks 7 years -> MUST include children P034!
        cat = self._loader('baraah-kids')
        alts = facts.choice_alternatives(cat, dict(product_id='P035', field='size', requested='7 سنوات'))
        alt_ids = {item['product_id'] for item in alts['matches']}
        self.assertIn('P034', alt_ids)
        # And if customer asks 11 years (outside P034 5-10y) -> cross-type fallback includes children P039 (5-12y)!
        alts_11 = facts.choice_alternatives(cat, dict(product_id='P035', field='size', requested='11 سنوات'))
        self.assertIn('P039', {item['product_id'] for item in alts_11['matches']})

    # ── 4. Smart Follow-Up Engine v2 ─────────────────────────────────────
    def test_4a_door_inspection_followup_is_not_self_cancelled_while_exchange_is_blocked(self):
        temp = tempfile.TemporaryDirectory()
        old_path = m.DB_PATH
        try:
            m.DB_PATH = str(Path(temp.name) / 'fu.db')
            m.init_db()
            with m.app.app_context():
                tok = m._current_store_id.set('default')
                try:
                    db = m.get_db()
                    now = datetime.now(m.BAGHDAD_TZ).replace(hour=14, minute=0, second=0, microsecond=0)
                    sid = 'default::fu_test'
                    db.execute("INSERT INTO customers(sender_id,store_id,lead_score) VALUES(?,'default',80)", (sid,))
                    m.set_store_setting(db, 'followup_enabled', '1')
                    db.execute("INSERT INTO messages(sender_id,store_id,direction,message_type,text,created_at) VALUES(?,'default','incoming','text','شكد السعر',?)",
                               (sid, (now - timedelta(minutes=30)).isoformat()))
                    db.execute("INSERT INTO messages(sender_id,store_id,direction,message_type,text,created_at) VALUES(?,'default','outgoing','text','15 ألف، شنو قياسج؟',?)",
                               (sid, (now - timedelta(minutes=29)).isoformat()))
                    db.commit()
                    with patch.object(m, 'now_baghdad_iso', return_value=now.isoformat()):
                        fid = m.schedule_followup_if_needed(db, sid, 'selection')
                        db.execute('UPDATE followups SET scheduled_at=? WHERE id=?', (now.isoformat(), fid))
                        db.commit()
                        approved_fu = 'حبيبتي شرط الفحص كدام المندوب قبل الدفع وإذا ما ناسب يرجع مع المندوب بدون دفع، شنو قياسج؟'
                        with patch.object(m, 'build_followup_message', return_value=approved_fu), \
                             patch.object(m, 'send_reply_via_manychat', return_value=True) as send:
                            res = m.send_due_followups(db)
                        self.assertEqual(1, res['sent'])
                        send.assert_called_once()
                finally:
                    m._current_store_id.reset(tok)
        finally:
            m.DB_PATH = old_path
            temp.cleanup()


if __name__ == '__main__':
    unittest.main()
