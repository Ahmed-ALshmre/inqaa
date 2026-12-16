"""Exhaustive Dec 16 regression & edge-case suite for all 8 killer bugs from the 15-hour live audit."""
import json
import unittest

from account_app import variant_inventory
from account_app.sales_runtime import copy_guard, facts, intent
from account_app.sales_runtime.cart import Catalog
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.store import Scope
from account_app.tests.test_post_v3_fixes import FakeWriter, _make_db, _photos_fn, _sample_baraah_products


class StrictFailingWriter:
    """Mimics structured_sales=True WriterGateway to exercise EVERY copy_guard/validate_parts rule."""
    structured_sales = True

    def __init__(self, reply_fn):
        self.reply_fn = reply_fn
        self.calls = 0

    def __call__(self, context):
        self.calls += 1
        return self.reply_fn(context)

    def repair(self, context, previous, error):
        self.calls += 1
        return self.reply_fn(context)


class Dec16KillerFixesTests(unittest.TestCase):
    def test_01_variant_inventory_availability_error_converts_years_to_months_and_allows_alternatives(self):
        # Live warehouse stock rows use 'شهر' keys (e.g. P016 has 36 شهر=1, 60 شهر=1, 48 شهر=0)
        ctx = {
            'color': '',
            'size': '48 شهر',
            'available': [
                {'color': 'أخضر', 'size': '36 شهر', 'quantity': 1},
                {'color': 'أخضر', 'size': '60 شهر', 'quantity': 1},
            ],
        }
        # In-stock age written in years ("5 سنوات" == "60 شهر") MUST pass!
        self.assertFalse(variant_inventory.availability_error('متوفر عمر 5 سنوات باللون الأخضر.', ctx))
        # OOS age written in years ("4 سنوات" == "48 شهر") MUST still be caught for the focus product!
        self.assertTrue(variant_inventory.availability_error('أي متوفر عمر 4 سنوات باللون الأخضر.', ctx))
        # Clause describing OTHER attached alternative models MUST NOT be falsely flagged against focus stock!
        self.assertFalse(variant_inventory.availability_error(
            'عمر 4 سنوات مخلص بهالموديل، بس أرفقتلج هالموديلات المتوفرة لعمر 4 سنوات 🌷', ctx
        ))

    def test_02_conv48_attached_alt_products_with_price_question_never_trips_raw_money_or_crashes(self):
        # CONV #48: "السلام عليكم ممكن اعرف السعر عمر ٨ سنوات" on P035 (1-4y)
        # Attaches age-8 alternative photos + Writer mentions real alt prices -> MUST succeed without crashing!
        db = _make_db()
        prods = _sample_baraah_products()
        for p in prods:
            if p['product_id'] == 'P035':
                p['ad_ids'] = ['120252420651730095']
        w = StrictFailingWriter(lambda ctx: [dict(
            type='text',
            text='وعليكم السلام عيوني، هالموديل من سنة لـ4 سنوات بس أرفقتلج موديلات متوفرة لعمر 8 سنوات بـ17 ألف و15 ألف 🌷 يا موديل عجبج أكثر؟',
        )])
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=w, product_photos=_photos_fn,
        )
        entry.migrate()
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv48',
            message_id='m1', text='السلام عليكم ممكن اعرف السعر عمر ٨ سنوات', ad={'ad_id': '120252420651730095'},
        )
        self.assertEqual(res['action'], 'continue', f'Must NOT crash with primary_reply_failed! got {res}')
        out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id",
            (Scope('baraah-kids', 'zernio', 'acc', 's-conv48').key,),
        ).fetchall()]
        imgs = [p['product_id'] for p in out if p.get('type') == 'image']
        self.assertTrue(len(imgs) >= 1 and 'P035' not in imgs)

    def test_03_attached_alt_products_bulletproof_recovery_when_writer_draft_is_invalid(self):
        # Even if the LLM writer outputs broken copy 3 times on an OOS age-mismatch turn,
        # recover_wording MUST recover deterministically using attached_alt_products (ZERO pause!)
        db = _make_db()
        prods = _sample_baraah_products()
        for p in prods:
            if p['product_id'] == 'P035':
                p['ad_ids'] = ['120252420651730095']
        # Bad writer that always breaks copy_guard (promises booking on OOS item)
        w = StrictFailingWriter(lambda ctx: [dict(type='text', text='مخلص حالياً تحبين نثبتلج هالموديل؟')])
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=w, product_photos=_photos_fn,
        )
        entry.migrate()
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-rec-alt',
            message_id='m1', text='عمره ست سنوات', ad={'ad_id': '120252420651730095'},
        )
        self.assertEqual(res['action'], 'continue', f'Deterministic alt recovery must prevent crash! got {res}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-rec-alt'))
        self.assertEqual(snap['data']['control_mode'], 'active')

    def test_04_conv43_bare_thumbs_up_emoji_recovers_without_crashing(self):
        # CONV #43: Customer sends bare "👍" -> MUST NEVER crash or pause!
        db = _make_db()
        prods = _sample_baraah_products()
        w = StrictFailingWriter(lambda ctx: [dict(type='text', text='???')])  # force recovery
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field='product')),
            writer=w, product_photos=_photos_fn,
        )
        entry.migrate()
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv43',
            message_id='m1', text='👍',
        )
        self.assertEqual(res['action'], 'continue', f'Bare emoji must recover cleanly! got {res}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv43'))
        self.assertEqual(snap['data']['control_mode'], 'active')

    def test_05_conv81_and_conv82_iraqi_typos_never_resend_old_focus_jacket_photos(self):
        # CONV #81: Focus is P034 (jacket 5-10y). Customer asked for age-2 tracksuits, then says
        # "ممكن صؤرهم" / "الاتراكات" / "ؤينهم" -> MUST send age-2 tracksuits, NEVER P034 again!
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
            history_loader=lambda sc, eid: [
                dict(actor='customer', text='اكو عدكم بلوزات عمر سنتين'),
                dict(actor='assistant', text='بلوزات مفردة ما متوفرة حياتي، بس عندي تراكات وأطقم شتوية كاملة تخبل لعمر سنتين'),
            ],
        )
        entry.migrate()
        # Focus P034 first
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv81',
            message_id='m1', text='شكد سعره', ad={'ad_id': '120252420612220095'},
        )
        sk = Scope('baraah-kids', 'zernio', 'acc', 's-conv81').key
        db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE scope=?", (sk,))
        db.commit()
        # Customer asks "ممكن صؤرهم" (Iraqi ؤ typo!)
        res2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv81',
            message_id='m2', text='ممكن صؤرهم',
        )
        self.assertEqual(res2['action'], 'continue')
        out2 = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='queued' ORDER BY id", (sk,)
        ).fetchall()]
        imgs2 = [p['product_id'] for p in out2 if p.get('type') == 'image']
        self.assertTrue(imgs2, f'Expected age-2 tracksuit photos, got {out2}')
        self.assertNotIn('P034', imgs2, f'MUST NEVER re-send old P034 jacket photos! got {imgs2}')

        # Also test "الاتراكات" typo directly switches away from P034!
        db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE scope=?", (sk,))
        db.commit()
        res3 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv81',
            message_id='m3', text='الاتراكات',
        )
        self.assertEqual(res3['action'], 'continue')
        out3 = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='queued' ORDER BY id", (sk,)
        ).fetchall()]
        imgs3 = [p['product_id'] for p in out3 if p.get('type') == 'image']
        self.assertNotIn('P034', imgs3)

    def test_06_conv21_23_25_47_fabric_feel_and_lining_resolve_without_false_pause(self):
        # Product with fabric='جنز مبطن فرو' (no separate fabric_feel or lining field) MUST resolve both!
        cat = Catalog('baraah-kids', [dict(
            store_id='baraah-kids', product_id='P039', product_name='طقم جنز',
            price=22000, colors='ازرق', sizes='من 5 الى 12 سنة',
            selection_mode='age', size_system='age', fabric='جنز شتوي مبطن فرو',
            stock='available', status='active',
        ), dict(
            store_id='baraah-kids', product_id='P_EMPTY', product_name='موديل فارغ',
            price=10000, colors='اسود', sizes='L', fabric='', stock='available', status='active',
        )])
        ff = facts.resolve(cat, 'P039', 'fabric_feel', {})
        ln = facts.resolve(cat, 'P039', 'lining', {})
        self.assertIsNotNone(ff)
        self.assertIsNotNone(ln)
        self.assertIn('مبطن فرو', ln['value'])
        # Empty card MUST still return None for missing fabric/lining
        self.assertIsNone(facts.resolve(cat, 'P_EMPTY', 'fabric', {}))
        self.assertIsNone(facts.resolve(cat, 'P_EMPTY', 'lining', {}))

    def test_07_conv22_door_refusal_with_courier_answers_policy_without_pausing(self):
        # CONV #22: "اكو ترجيع بيد مندوب في حال اكو اشكال" (no existing order) -> answer Owner Decision 1-أ!
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        res = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv22',
            message_id='m1', text='اكو ترجيع بيد مندوب في حال اكو اشكال', ad={'ad_id': '120252420612220095'},
        )
        self.assertEqual(res['action'], 'continue', f'Pre-delivery courier refusal Q must NOT pause! got {res}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv22'))
        self.assertEqual(snap['data']['control_mode'], 'active')
        out = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id",
            (Scope('baraah-kids', 'zernio', 'acc', 's-conv22').key,),
        ).fetchall()]
        copy_guard.validate_copy(out, 'product.P034.size')

        # Meanwhile real exchange/return request MUST STILL pause!
        res_ex = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv22-ex',
            message_id='m1', text='اكو استبدال اذا ما عجبني؟', ad={'ad_id': '120252420612220095'},
        )
        self.assertEqual(res_ex['action'], 'human')

    def test_08_conv8_post_booking_upsell_survives_oos_age_then_books_valid_age(self):
        # CONV #8: Book P039 -> upsell offers P034 (5-10y) -> buyer asks "اريدها عمر 4 سنوات" (OOS!)
        # -> upsell stays OPEN -> buyer says "5 سنوات" then "دزلي اخي وي الطلب" -> records add-on WITHOUT crash!
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='buy', changes=[dict(values=dict(product_id='P039', color='أزرق', age_months=72))],
                                    contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        sk = Scope('baraah-kids', 'zernio', 'acc', 's-conv8').key
        r1 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv8',
            message_id='m1', text='احجزلي طقم جنز عمر 6 كركوك حريه 07721291481',
            ad={'ad_id': '120252432114570095'},
        )
        self.assertEqual(r1['action'], 'booked')
        # Force upsell to be P034 (5-10y)
        db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE scope=?", (sk,))
        # Insert explicit upsell marker matching live CONV #8 (P034 offered on order #1)
        up_payload = json.dumps(dict(
            type='text', text='تحب نضيف قمصلة مدرسة؟',
            post_booking_upsell=dict(order_id=1, product_id='P034', price_iqd=17000),
        ), ensure_ascii=False)
        db.execute(
            "INSERT INTO sales_v2_outbox(scope,reply_key,part_index,payload,status,state_version) VALUES(?,?,?,?,?,?)",
            (sk, 'upsell-test', 0, up_payload, 'accepted', 1),
        )
        db.commit()
        # Turn 2: buyer asks age 4 (OOS on P034 5-10y) -> MUST keep upsell open!
        r2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv8',
            message_id='m2', text='اريدها عمر 4 سنوات',
        )
        self.assertEqual(r2['action'], 'continue')
        db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE scope=?", (sk,))
        db.commit()
        # Turn 3: buyer asks "دزلي اخي وي الطلب عمر 5 سنوات اسود" -> MUST record add-on WITHOUT booked_cart crash!
        r3 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv8',
            message_id='m3', text='دزلي اخي وي الطلب عمر 5 سنوات اسود',
        )
        self.assertEqual(r3['action'], 'continue', f'Upsell follow-up must NOT crash! got {r3}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv8'))
        self.assertEqual(snap['data']['control_mode'], 'active')

    def test_09_conv33_bare_thninhum_resolves_two_photo_pair_without_pause(self):
        # CONV #33: Customer sent 2 photos (P036 + P039), bot matched both, customer replies "ثنينهم"
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(
                intent='continue',
                changes=[
                    dict(new_line=True, values=dict(product_id='P036', age_months=84)),
                    dict(new_line=True, values=dict(product_id='P039', age_months=84)),
                ],
                contact={}, answer=dict(facts=[], question_field=None),
            ),
            writer=FakeWriter(), product_photos=_photos_fn,
            media=lambda scope, kind, ref, cat: dict(status='ambiguous', product_ids=['P036', 'P039'], verified_pair=True),
        )
        entry.migrate()
        r1 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv33',
            message_id='m1', media_kind='image', media_ref=['https://img/a.jpg', 'https://img/b.jpg'],
            text='7 سنه متوفر',
        )
        self.assertEqual(r1['action'], 'media_unresolved')
        r2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv33',
            message_id='m2', text='ثنينهم',
        )
        self.assertEqual(r2['action'], 'continue', f'Bare "ثنينهم" must NOT pause! got {r2}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv33'))
        self.assertEqual(snap['data']['control_mode'], 'active')

    def test_10_conv3_pending_photo_trust_question_reassures_instead_of_pausing(self):
        # CONV #3: Unresolved image + follow-up "نفس الصورة والموديل لو بيها اختلاف" -> reassure with door inspection!
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
            media=lambda scope, kind, ref, cat: dict(status='unknown', product_ids=[]),
        )
        entry.migrate()
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv3',
            message_id='m1', media_kind='image', media_ref=['https://img/unknown.jpg'], text='متوفر؟',
        )
        db.execute("UPDATE sales_v2_outbox SET status='accepted'")
        db.commit()
        r2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv3',
            message_id='m2', text='نفس الصورة والموديل لو بيها اختلاف\nلئن اذا يختلف ماستلم طلب ولاادفع توصيل',
        )
        self.assertEqual(r2['action'], 'continue', f'Photo trust Q must NOT pause! got {r2}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv3'))
        self.assertEqual(snap['data']['control_mode'], 'active')

    def test_11_conv10_confirming_named_model_binds_focus_and_stops_photo_loop(self):
        # CONV #10: Bot asked "قصدج تراك احمر للقطعتين؟" -> customer says "اي نعم" -> focus MUST bind to P032!
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
            history_loader=lambda sc, eid: [
                dict(actor='customer', text='اريد احمر عمر 5 و6'),
                dict(actor='assistant', text='فدوة لعمرهن 🌸 قصدج تراك احمر للقطعتين حتى أجهزهن الج؟'),
            ],
        )
        entry.migrate()
        r = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-conv10',
            message_id='m1', text='اي نعم',
        )
        self.assertEqual(r['action'], 'continue')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-conv10'))
        self.assertEqual(snap['data'].get('focus_product_id'), 'P032')

    def test_12_iraqi_and_kurdish_age_typos_parse_accurately_never_misread_as_one_year(self):
        from account_app import product_variants as pv
        self.assertEqual(pv.child_age('٤سوات'), 4.0)
        self.assertEqual(pv.child_age('سحرقیاس 13 ساڵ'), 13.0)
        self.assertEqual(pv.child_age('هەیە لەمە بۆ ٣سال'), 3.0)
        self.assertEqual(pv.child_ages('بنيه ٥سنوات ناعمه ولدي ٣سنوان'), [5.0, 3.0])
        # "متوفر قياس 7ال8 سنه" is a 7-to-8 year range — MUST NEVER mis-parse as 1 year old!
        self.assertIsNone(pv.child_age('متوفر قياس 7ال8 سنه'))

    def test_13_warehouse_linked_kids_product_both_oos_and_instock_turns_pass_strict_writer(self):
        # End-to-end warehouse-linked P016 (36 شهر=1, 60 شهر=1, 48 شهر=0) under StrictFailingWriter!
        db = _make_db()
        prods = _sample_baraah_products()
        prods.append(dict(
            store_id='baraah-kids', product_id='P016', product_name='تراك شتوي مبطن',
            price=15000, colors='أخضر، أسود', sizes='من 3 الى 5 سنوات',
            selection_mode='age', size_system='age', age_min_months=36, age_max_months=60, audience='children',
            product_type='tracksuits', product_family='tracksuits',
            fabric='قطن شتوي مبطن', stock='available', status='active',
            image_url='https://cdn.example/p016.jpg', ad_ids=['120252269227120095'],
            variant_stock=[
                {'color': 'أخضر', 'size': '36 شهر', 'quantity': 1},
                {'color': 'أخضر', 'size': '60 شهر', 'quantity': 1},
            ],
        ))
        # Turn A: OOS age "٤سوات" (48 شهر = 0 in warehouse!) -> attaches age-4 alternatives, ZERO crash!
        w_oos = StrictFailingWriter(lambda ctx: [dict(
            type='text',
            text='حبيبتي عمر 4 سنوات مخلص بهالموديل، بس أرفقتلج موديلات متوفرة لعمر 4 سنوات 🌷 يا موديل عجبج أكثر؟',
        )])
        entry_oos = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=w_oos, product_photos=_photos_fn,
        )
        entry_oos.migrate()
        r_oos = entry_oos.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-wh-oos',
            message_id='m1', text='٤سوات', ad={'ad_id': '120252269227120095'},
        )
        self.assertEqual(r_oos['action'], 'continue', f'Warehouse OOS age must NOT crash! got {r_oos}')

        # Turn B: IN-STOCK age "5 سنوات اخضر" (60 شهر = 1 in warehouse!) -> writer mentions "عمر 5 سنوات" -> PASSES!
        w_ok = StrictFailingWriter(lambda ctx: [dict(
            type='text',
            text='تدللين حبيبتي، متوفر عمر 5 سنوات باللون الأخضر بـ{{unit_price}} 🌷 تحبين نثبتلج الحجز هسه؟',
        )])
        entry_ok = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(
                intent='continue',
                changes=[dict(values=dict(product_id='P016', color='أخضر', age_months=60))],
                contact={}, answer=dict(facts=[dict(product_id='P016', field='price')], question_field=None),
            ),
            writer=w_ok, product_photos=_photos_fn,
        )
        r_ok = entry_ok.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-wh-ok',
            message_id='m1', text='متوفر 5 سنوات اخضر وشكد سعره', ad={'ad_id': '120252269227120095'},
        )
        self.assertEqual(r_ok['action'], 'continue', f'Warehouse IN-STOCK 5y must NOT crash! got {r_ok}')

    def test_14_conv22_ready_buyer_checkout_rescue_never_pauses_on_writer_failure(self):
        # Buyer literally says "تمام اريد احجزها" with color + age settled -> even if writer outputs bad draft,
        # deterministic checkout rescue MUST ask for phone & address instead of killing the sale!
        db = _make_db()
        prods = _sample_baraah_products()
        w_bad = StrictFailingWriter(lambda ctx: [dict(type='text', text='???')])
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(
                intent='buy',
                changes=[dict(values=dict(product_id='P034', color='أسود', age_months=84))],
                contact={}, answer=dict(facts=[], question_field=None),
            ),
            writer=w_bad, product_photos=_photos_fn,
        )
        entry.migrate()
        r = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-ready-buy',
            message_id='m1', text='تمام اريد احجزها اسود عمر ٧ سنوات', ad={'ad_id': '120252420612220095'},
        )
        self.assertEqual(r['action'], 'continue', f'Ready buyer must NEVER be killed! got {r}')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-ready-buy'))
        self.assertEqual(snap['data']['control_mode'], 'active')
        out = [json.loads(row[0]) for row in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id",
            (Scope('baraah-kids', 'zernio', 'acc', 's-ready-buy').key,),
        ).fetchall()]
        self.assertTrue(any('العنوان' in p.get('text', '') and 'الموبايل' in p.get('text', '') for p in out))

    def test_15_copy_guard_allows_bot_saying_dazetlaj_sura_when_photos_attached(self):
        # Live bug caught on S01: bot naturally wrote "دزيتلج بالصورة قمصلة ثانية..." with photos_attached=True
        # and copy_guard's `دز\w*` regex falsely rejected it as asking the customer for a photo!
        copy_guard.validate_copy(
            [dict(type='text', text='دزيتلج بالصورة قمصلة ثانية ترهم لعمر 8 سنوات وسعرها 17 ألف، عجبج هالموديل؟')],
            'product',
            dict(photos_attached=True, attached_alternative_photos=True),
        )
        # Asking the customer to send a photo when photos are already attached MUST STILL raise!
        with self.assertRaises(ValueError):
            copy_guard.validate_copy(
                [dict(type='text', text='دزيلي صورة الموديل اللي عجبج؟')],
                'product',
                dict(photos_attached=True),
            )


if __name__ == '__main__':
    unittest.main()
