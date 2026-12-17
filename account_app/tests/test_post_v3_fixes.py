"""Regression tests for all Dec 15 post-v3 production audit fixes."""
import json
import sqlite3
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
from zoneinfo import ZoneInfo

from account_app import ai_efficiency, ai_transport, variant_inventory
from account_app.sales_runtime import copy_guard, facts, intent, wording
from account_app.sales_runtime.cart import Catalog
from account_app.sales_runtime.entrypoint import Entrypoint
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
        address TEXT, lead_score INTEGER, lead_stage TEXT
    )''')
    variant_inventory.init(db)
    return db


def _sample_baraah_products():
    items = [
        dict(
            product_id='P038', product_name='فستان كروهات', price=12000, colors='اسود',
            sizes='من 2 الى 6 سنوات', selection_mode='age', size_system='age',
            age_min_months=24, age_max_months=72, audience='women',  # intentionally mirrors live DB quirk!
            product_type='dresses', product_family='dresses', fabric='تركي شتوي',
            ad_ids=['120252428559860095'], stock='available', status='active',
            image_url='https://cdn.example/p038.jpg',
        ),
        dict(
            product_id='P034', product_name='قمصلة مدرسة', price=17000, colors='اسود نيلي',
            sizes='من 5 الى 10 سنة', selection_mode='age', size_system='age',
            age_min_months=60, age_max_months=120, audience='children',
            product_type='outerwear', product_family='outerwear', fabric='تركي مبطن فرو',
            ad_ids=['120252420612220095'], stock='available', status='active',
            image_url='https://cdn.example/p034.jpg',
        ),
        dict(
            product_id='P035', product_name='قمصلة ولادي', price=15000, colors='اسود نيلي',
            sizes='من 1 الى 4 سنوات', selection_mode='age', size_system='age',
            age_min_months=12, age_max_months=48, audience='boys',
            product_type='outerwear', product_family='outerwear', fabric='تركي مبطن',
            stock='available', status='active',
            image_url='https://cdn.example/p035.jpg',
        ),
        dict(
            product_id='P032', product_name='تراك احمر', price=15000, colors='احمر',
            sizes='من 3 الى 9 سنوات', selection_mode='age', size_system='age',
            age_min_months=36, age_max_months=108, audience='children',
            product_type='tracksuits', product_family='tracksuits', fabric='قطن مبطن دافي',
            stock='available', status='active',
            image_url='https://cdn.example/p032.jpg',
        ),
        dict(
            product_id='P024', product_name='تراك بناتي وردي', price=12000, colors='وردي بنفسجي',
            sizes='من 2 الى 8 سنوات', selection_mode='age', size_system='age',
            age_min_months=24, age_max_months=96, audience='girls',
            product_type='tracksuits', product_family='tracksuits', fabric='قطن شتوي',
            stock='available', status='active',
            image_url='https://cdn.example/p024.jpg',
        ),
        dict(
            product_id='P039', product_name='طقم جنز', price=22000, colors='ازرق',
            sizes='من 5 الى 12 سنة', selection_mode='age', size_system='age',
            age_min_months=60, age_max_months=144, audience='children',
            product_type='sets', product_family='sets', fabric='جنز مبطن فرو',
            lining='مبطن فرو بالكامل',
            ad_ids=['120252432114570095'], stock='available', status='active',
            image_url='https://cdn.example/p039.jpg',
        ),
        dict(
            product_id='P028', product_name='تراك ولادي بناتي', price=12000, colors='رصاصي فستقي',
            sizes='من 5 الى 13 سنة', selection_mode='age', size_system='age',
            age_min_months=60, age_max_months=156, audience='boys',
            product_type='tracksuits', product_family='tracksuits', fabric='قطن تركي ثقيل',
            stock='available', status='active',
            image_url='https://cdn.example/p028.jpg',
        ),
        dict(
            product_id='P036', product_name='قمصلة بناتي فرو', price=16000, colors='رصاصي نيلي ابيض',
            sizes='من 6 الى 12 سنة', selection_mode='age', size_system='age',
            age_min_months=72, age_max_months=144, audience='girls',
            product_type='outerwear', product_family='outerwear', fabric='قطن مبطن فرو',
            stock='available', status='active',
            image_url='https://cdn.example/p036.jpg',
        ),
    ]
    return [dict(item, store_id='baraah-kids') for item in items]


def _photos_fn(prod, colors=(), **_):
    if not prod or not prod.get('image_url'):
        return []
    return [dict(type='image', url=prod['image_url'], product_id=prod['product_id'], color=(colors[0] if colors else ''))]


class FakeWriter:
    def __init__(self, reply_fn=None):
        self.reply_fn = reply_fn

    def __call__(self, context):
        if self.reply_fn:
            return self.reply_fn(context)
        return [dict(type='text', text='أهلاً عيوني، متوفر وحاضرين 🌷')]


class PostV3FixesTests(unittest.TestCase):
    def test_01_double_alf_normalization_and_copy_guard_bilafiya(self):
        # CONV #14 & #47: "{{unit_price}} ألف" must NEVER render "17 ألف ألف"
        parts = wording.render_amounts([dict(type='text', text='سعر القمصلة {{unit_price}} ألف')], {'unit_price': 17000})
        self.assertEqual(parts[0]['text'], 'سعر القمصلة 17 ألف')
        self.assertNotIn('ألف ألف', parts[0]['text'])

        # CONV #26: "وتلبسها بالعافية" without order_saved MUST be blocked by copy_guard
        with self.assertRaisesRegex(ValueError, 'reply.action'):
            copy_guard.validate_copy(
                [dict(type='text', text='تدلل أخي، قياس 3 سنوات متوفر وتلبسها بالعافية.')],
                None,
                {'order_saved': False},
            )

    def test_02_conv29_kids_dress_tagged_women_finds_kids_alternatives(self):
        # P038 has selection_mode='age' and audience='women' in live DB -> must find girls/children alternatives for age 7!
        cat = Catalog('baraah-kids', _sample_baraah_products())
        alts = facts.choice_alternatives(cat, dict(product_id='P038', field='age_months', requested=84))
        ids = {m['product_id'] for m in alts['matches']}
        self.assertTrue(ids & {'P034', 'P032', 'P024', 'P039', 'P036'}, f'Expected kids alternatives, got {ids}')

    def test_03_conv28_and_conv9_visual_age_browse_respects_category_and_color(self):
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field='product')),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()

        # CONV #28: "متوفره قمصله عمر ٥" -> MUST send ONLY jackets (P034), NEVER tracksuits/dresses!
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv28',
            message_id='m1', text='متوفره قمصله عمر ٥',
        )
        self.assertEqual(res['action'], 'continue')
        out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id",
            (Scope('baraah-kids', 'zernio', 'acc', 's-conv28').key,),
        ).fetchall()]
        img_pids = [p['product_id'] for p in out if p.get('type') == 'image']
        self.assertEqual(img_pids, ['P034'], f'Expected ONLY age-5 jacket P034, got {img_pids}')

        # CONV #9: "أريد اثنين تراكات عمر ثلاث سنوات لون وردي" -> MUST send ONLY tracksuits, pink P024 FIRST!
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv9',
            message_id='m1', text='أريد اثنين تراكات عمر ثلاث سنوات لون وردي',
        )
        self.assertEqual(res2['action'], 'continue')
        out2 = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id",
            (Scope('baraah-kids', 'zernio', 'acc', 's-conv9').key,),
        ).fetchall()]
        img_pids2 = [p['product_id'] for p in out2 if p.get('type') == 'image']
        self.assertTrue(img_pids2, 'Must attach tracksuit photos')
        self.assertEqual(img_pids2[0], 'P024', f'Expected pink tracksuit P024 first, got {img_pids2}')
        self.assertNotIn('P038', img_pids2, 'Must NOT send dresses for tracksuit request')

    def test_04_conv26_one_message_kirkuk_booking_commits_real_order(self):
        db = _make_db()
        prods = _sample_baraah_products()
        # Even if DecisionGateway forgets to emit changes on Turn 2, deterministic age + purchase_selected MUST book!
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        # Turn 1: Ad click on P038
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv26',
            message_id='m1', text='شكد سعره', ad={'ad_id': '120252428559860095'},
        )
        # Turn 2: Age + Address + Phone in ONE message ("دزلي نفس هاي عمرها 3 سنوات عنوان كركوك شورجه 07734888585")
        self.assertTrue(intent.purchase_selected('اخي دزلي نفس هاي عمرها 3 سنوات عنوان كركوك شورجه \n07734888585'))
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv26',
            message_id='m2', text='اخي دزلي نفس هاي عمرها 3 سنوات عنوان كركوك شورجه \n07734888585',
        )
        self.assertEqual(res['action'], 'booked', f'Expected real booking, got {res}')
        orders = db.execute('SELECT product_id, color, size, province, phone, total_amount FROM orders').fetchall()
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0]['product_id'], 'P038')
        self.assertEqual(orders[0]['color'], 'أسود')
        self.assertEqual(orders[0]['province'], 'كركوك')
        self.assertEqual(orders[0]['phone'], '07734888585')
        self.assertEqual(orders[0]['total_amount'], 17000)

    def test_05_conv39_post_booking_upsell_acceptance_does_not_crash_or_pause(self):
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='buy', changes=[dict(values=dict(product_id='P034', color='اسود', age_months=72))],
                                    contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        # Book P034 (outerwear, age 6, black) -> triggers post-booking cross-category upsell!
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv39',
            message_id='m1', text='احجزلي قمصلة عمر 6 اسود كركوك حي النصر 07711223344',
            ad={'ad_id': '120252420612220095'},
        )
        self.assertEqual(res['action'], 'booked')
        # Mark outbox accepted so post_booking_upsell is visible to next turn
        sk39 = Scope('baraah-kids', 'zernio', 'acc', 's-conv39').key
        db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE scope=?", (sk39,))
        db.commit()
        # Customer replies "عمر 6" to our upsell!
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv39',
            message_id='m2', text='عمر 6',
        )
        self.assertEqual(res2['action'], 'continue', f'Upsell acceptance must NOT crash/pause! got {res2}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv39'))
        self.assertEqual(snap['data']['control_mode'], 'active')
        out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id DESC LIMIT 1",
            (sk39,),
        ).fetchall()]
        self.assertIn('نفس التوصيل', out[0]['text'])

    def test_06_conv40_iraqi_affirmative_sends_alternative_photos(self):
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        scope_key = Scope('baraah-kids', 'zernio', 'acc', 's-conv40').key
        # Turn 1: Ad click P038 + ask age 9
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv40',
            message_id='m1', text='عمرها 9 سنوات عيني', ad={'ad_id': '120252428559860095'},
        )
        # Simulate the assistant's 2-bubble offer (matching CONV #40!)
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
            history_loader=lambda sc, eid: [
                dict(actor='customer', text='عمرها 9 سنوات عيني'),
                dict(actor='assistant', text='عندي موديلات ثانية تخبل ترهم لعمر 9 سنوات مثل طقم الجنز أو تراك احمر'),
                dict(actor='assistant', text='تحبين تشوفيهن عيوني؟'),
            ],
        )
        db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE scope=?", (scope_key,))
        db.commit()
        # Turn 2: Customer replies "اي گلبي عادي"
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv40',
            message_id='m2', text='اي گلبي عادي',
        )
        self.assertEqual(res2['action'], 'continue')
        new_out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='queued' ORDER BY id", (scope_key,)
        ).fetchall()]
        img_parts = [p for p in new_out if p.get('type') == 'image']
        self.assertTrue(img_parts, f'Expected real photos after "اي گلبي عادي", got {new_out}')

    def test_07_conv42_asking_about_jacket_lining_on_denim_set_does_not_dump_coats(self):
        db = _make_db()
        prods = _sample_baraah_products()
        called_decision = {'n': 0}

        def decide(ctx):
            called_decision['n'] += 1
            return dict(intent='continue', changes=[], contact={},
                        answer=dict(facts=[dict(product_id='P039', field='lining')], question_field=None))

        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000, decide=decide,
            writer=FakeWriter(lambda ctx: [dict(type='text', text='أي حياتي الجاكيت مبطن فرو بالكامل ودافي كلش 🌷')]),
            product_photos=_photos_fn,
        )
        entry.migrate()
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv42',
            message_id='m1', text='شكد سعره', ad={'ad_id': '120252432114570095'},
        )
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv42',
            message_id='m2', text='زين هو الجاكيت كلة فرو بلازحمة، واكدر اشوف البطانة مالتة',
        )
        self.assertEqual(res2['action'], 'continue')
        self.assertFalse(res2.get('browsing_photos'), 'Must NOT switch focus and dump coats!')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv42'))
        self.assertEqual(snap['data']['focus_product_id'], 'P039')

    def test_08_conv5_meta_prepurchase_return_faq_answers_without_pausing(self):
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv5',
            message_id='m1', text='هل يمكنني إرجاع المنتج؟\nكيفية الدفع؟', ad={'ad_id': '120252428559860095'},
        )
        self.assertEqual(res['action'], 'continue', f'Meta FAQ button must NOT pause! got {res}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv5'))
        self.assertEqual(snap['data']['control_mode'], 'active')
        out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id",
            (Scope('baraah-kids', 'zernio', 'acc', 's-conv5').key,),
        ).fetchall()]
        joined = ' '.join(p.get('text', '') for p in out)
        self.assertIn('ماكو استبدال أو إرجاع بعد الاستلام', joined)
        self.assertIn('كدام المندوب قبل الدفع', joined)
        # Ensure copy_guard approves this reply!
        copy_guard.validate_copy(out, 'product.P038.size')

    def test_09_conv25_comparison_question_after_two_photos_does_not_pause(self):
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
            media=lambda scope, kind, ref, cat: dict(status='ambiguous', product_ids=['P028', 'P036']),
        )
        entry.migrate()
        # Turn 1: Customer sends 2 photos -> ambiguous with 2 matched product_ids
        res1 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv25',
            message_id='m1', media_kind='image', media_ref=['https://img/1.jpg', 'https://img/2.jpg'],
        )
        self.assertEqual(res1['action'], 'media_unresolved')
        sk25 = Scope('baraah-kids', 'zernio', 'acc', 's-conv25').key
        db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE scope=?", (sk25,))
        db.commit()
        # Turn 2: Customer asks "أي موديل أحسن برأيج؟ / أي واحد قماشه أحسن وأنوعيته أجود؟"
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv25',
            message_id='m2', text='أي موديل أحسن برأيج؟\nأي واحد قماشه أحسن وأنوعيته أجود؟',
        )
        self.assertEqual(res2['action'], 'continue', f'Comparison question must NOT pause! got {res2}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv25'))
        self.assertEqual(snap['data']['control_mode'], 'active')
        out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='queued' ORDER BY id",
            (sk25,),
        ).fetchall()]
        self.assertEqual(3, len(out))
        self.assertIn('تراك ولادي بناتي', out[0]['text'])
        self.assertIn('قمصلة بناتي فرو', out[1]['text'])
        self.assertEqual('photo-compare', out[-1]['question_stage'])

    def test_10_vision_choice_prose_wrapped_json_and_transport_fallback_chain(self):
        # Prose-wrapped JSON must parse cleanly instead of invalid_vision_response!
        payload = {'choices': [{'finish_reason': 'stop', 'message': {
            'content': 'المنتج المطابق هو: {"product_id": "P034", "observed_color": "اسود"}'
        }}]}
        res = ai_efficiency.vision_choice(payload, [{'product_id': 'P034'}])
        self.assertTrue(res['product_found'])
        self.assertEqual(res['product_id'], 'P034')
        self.assertEqual(res['observed_color'], 'أسود')

        # Transport multi-model fallback chain: 3.8-flash 429 -> 3.5-flash-lite 502 -> openai/gpt-4o-mini 200!
        calls = []

        class FakeResp:
            def __init__(self, code):
                self.status_code = code
                self.headers = {}
                self.content = b'{}'

            def close(self):
                pass

        def fake_post(url, **kwargs):
            m = kwargs['json']['model']
            calls.append(m)
            if m == 'google/gemini-3.8-flash':
                return FakeResp(429)
            if m == 'google/gemini-3.5-flash-lite':
                return FakeResp(502)
            return FakeResp(200)

        ai_transport.reset_billing_cooldown()
        with patch.object(ai_transport.requests, 'post', side_effect=fake_post), \
             patch.object(ai_transport.time, 'sleep', return_value=None):
            resp = ai_transport.post('https://openrouter.ai/api/v1/chat/completions',
                                     json={'model': 'google/gemini-3.8-flash', 'messages': []},
                                     max_attempts=1, budget_seconds=30)
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(calls, ['google/gemini-3.8-flash', 'google/gemini-3.5-flash-lite', 'openai/gpt-4o-mini'])

    def test_11_elite_age_out_of_range_attaches_real_alternative_photos_immediately(self):
        # CONV #2 / #29: asking age 7 on P038 (2-6y) even WITHOUT cart BusinessChoice feedback
        # MUST immediately attach real in-stock age-7 alternative photos instead of dead-ending!
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(lambda ctx: [dict(type='text', text='حياتي هذا الموديل من سنتين لـ6 سنوات، شوفي هالموديلات المتوفرة لعمر 7 سنوات 🌷 ياهو عجبج؟')]),
            product_photos=_photos_fn,
        )
        entry.migrate()
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-elite-age',
            message_id='m1', text='متوفر عمر 7 سنوات؟', ad={'ad_id': '120252428559860095'},
        )
        self.assertEqual(res['action'], 'continue')
        out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id",
            (Scope('baraah-kids', 'zernio', 'acc', 's-elite-age').key,),
        ).fetchall()]
        img_pids = [p['product_id'] for p in out if p.get('type') == 'image']
        self.assertTrue(len(img_pids) >= 2, f'Expected instant age-7 alternative photos, got {img_pids}')
        self.assertNotIn('P038', img_pids)

    def test_12_elite_objection_bridge_never_dead_ends_on_delivery_or_lining_questions(self):
        # CONV #47 ("توصيل مجاني") & CONV #42 ("هو الجاكيت كلة فرو والبطانة مالتة"):
        # Even after age was asked on Turn 1, answering an objection/lining question MUST keep a closing CTA!
        db = _make_db()
        prods = _sample_baraah_products()
        captured_ctx = {}

        def writer_fn(ctx):
            captured_ctx.update(ctx)
            q = ctx.get('question_field')
            if q:
                return [dict(type='text', text='حياتي الجاكيت مبطن فرو بالكامل ودافي كلش 🌸 شكد عمر الطفل حتى أشوفلج القياس المضبوط؟')]
            return [dict(type='text', text='حياتي الجاكيت مبطن فرو بالكامل ودافي كلش 🌸')]

        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={},
                                    answer=dict(facts=[dict(product_id='P039', field='lining')], question_field=None)),
            writer=FakeWriter(writer_fn), product_photos=_photos_fn,
        )
        entry.migrate()
        # Turn 1 asks age
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-elite-obj',
            message_id='m1', text='شكد سعره', ad={'ad_id': '120252432114570095'},
        )
        db.execute("UPDATE sales_v2_outbox SET status='accepted'")
        db.commit()
        # Turn 2 asks about jacket lining + real photo -> MUST keep question_field alive (NOT None)!
        captured_ctx.clear()
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-elite-obj',
            message_id='m2', text='زين هو الجاكيت كلة فرو بلازحمة، واكدر اشوف البطانة مالتة',
        )
        self.assertEqual(res2['action'], 'continue')
        self.assertEqual(captured_ctx.get('question_field'), 'product.P039.size',
                         f'Expected active closing question on lining/photo objection, got {captured_ctx.get("question_field")}')


if __name__ == '__main__':
    unittest.main()
