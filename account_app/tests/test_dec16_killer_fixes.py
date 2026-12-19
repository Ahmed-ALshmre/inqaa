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

    def test_16_multiphoto_batch_of_4_clears_pending_when_customer_picks_by_name(self):
        # SIM 4 fix: 4 photos sent together (P034, P039, P036, UNKNOWN) -> T2 names P039 + P036 ->
        # MUST clear pending_photo and add BOTH to cart instead of dumping random age-10 photos!
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(
                intent='buy',
                changes=[
                    dict(new_line=True, values=dict(product_id='P039', color='أزرق', age_months=120)),
                    dict(new_line=True, values=dict(product_id='P036', color='رصاصي', age_months=120)),
                ],
                contact={}, answer=dict(facts=[], question_field=None),
            ),
            writer=FakeWriter(), product_photos=_photos_fn,
            media=lambda scope, kind, ref, cat: dict(status='ambiguous', product_ids=['P034', 'P039', 'P036'], unmatched_count=1),
        )
        entry.migrate()
        r1 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-sim4',
            message_id='m1', media_kind='image', media_ref=['https://i/1', 'https://i/2', 'https://i/3', 'https://i/4'],
            text='السلام عليكم ذني الاربع موديلات متوفرات عمر 10 سنوات وبشكد كل واحد؟',
        )
        self.assertEqual(r1['action'], 'media_unresolved')
        r2 = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-sim4',
            message_id='m2', text='اريد طقم الجنز عمر 10 سنوات والجاكيت الصوف رصاصي عمر 10 سنوات',
        )
        self.assertEqual(r2['action'], 'continue')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-sim4'))
        cart_pids = {line['product_id'] for line in snap['data']['cart']}
        self.assertEqual(cart_pids, {'P039', 'P036'}, f'Both picked models must enter cart! got {snap["data"]["cart"]}')

    def test_17_multi_product_two_ages_message_never_triggers_false_oos_on_baby_item(self):
        # SIM 2 T06 fix: "اريد قمصلة المدرسة السودة عمر 6 سنوات وقمصلة البيبي النيلي عمر 3 سنوات ونص"
        # MUST NOT falsely test 6y against P035 (1-4y) and reject the booking!
        db = _make_db()
        prods = _sample_baraah_products()
        for p in prods:
            if p['product_id'] == 'P035':
                p['ad_ids'] = ['120252420651730095']
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(
                intent='buy',
                changes=[
                    dict(new_line=True, values=dict(product_id='P034', color='أسود', age_months=72)),
                    dict(new_line=True, values=dict(product_id='P035', color='نيلي', age_months=42)),
                ],
                contact={}, answer=dict(facts=[], question_field=None),
            ),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        r = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-sim2-multi',
            message_id='m1',
            text='اريد قمصلة المدرسة السودة عمر 6 سنوات وقمصلة البيبي النيلي عمر 3 سنوات ونص\nكربلاء حي الحسين 07801112233',
            ad={'ad_id': '120252420651730095'},
        )
        self.assertEqual(r['action'], 'booked', f'Multi-age 2-item booking MUST commit cleanly! got {r}')

    def test_18_single_cart_line_color_saved_even_after_focus_moved_to_another_photo(self):
        # SIM 1 T07 fix: P028 in cart (no color), focus moved to P032 (red only) ->
        # customer says "القطعه الرصاصي 8-9" -> P028 in cart MUST receive color='رصاصي'!
        db = _make_db()
        prods = _sample_baraah_products()
        for p in prods:
            if p['product_id'] == 'P028':
                p['colors'] = 'رصاصي، فستقي'
        calls = {'n': 0}
        def dec(ctx):
            calls['n'] += 1
            if calls['n'] == 1:
                return dict(intent='continue', changes=[dict(values=dict(product_id='P028', age_months=102))],
                            contact={}, answer=dict(facts=[], question_field=None))
            return dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None))
        media_seq = iter([
            dict(status='matched', product_id='P028', product_ids=['P028']),
            dict(status='matched', product_id='P032', product_ids=['P032']),
        ])
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=dec, writer=FakeWriter(), product_photos=_photos_fn,
            media=lambda sc, k, r, c: next(media_seq),
        )
        entry.migrate()
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-sim1-col',
                      message_id='m1', media_kind='image', media_ref='https://i/p28', text='عمر 8-9')
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-sim1-col',
                      message_id='m2', media_kind='image', media_ref='https://i/p32', text='شكد سعره')
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-sim1-col',
                      message_id='m3', text='القطعه الرصاصي 8-9')
        snap = entry.store.snapshot(Scope('baraah-kids', 'zernio', 'acc', 's-sim1-col'))
        self.assertEqual(snap['data']['cart'][0].get('color'), 'رصاصي')

    def test_19_live_r3_return_without_delivery_fee_answers_policy_without_pausing(self):
        # Live R#3: "اذا ماعجبني لو ماصار عادي ارجعه او بدون مادفع توصيل" (no explicit "مندوب", no order yet)
        db = _make_db()
        prods = _sample_baraah_products()
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[], question_field=None)),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        r = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-live-r3',
            message_id='m1', text='اذا ماعجبني لو ماصار عادي ارجعه او بدون مادفع توصيل',
            ad={'ad_id': '120252420612220095'},
        )
        self.assertEqual(r['action'], 'continue', f'Pre-purchase return-without-delivery-fee Q must NOT pause! got {r}')

    def test_20_live_r6_meta_quick_reply_no_focus_recovers_instead_of_crashing(self):
        # Live R#6: Meta quick-reply "هل يمكنني الحصول على جاكيت بحجم أكبر؟\nكم تبلغ تكلفة التوصيل إلى محافظتي؟"
        db = _make_db()
        prods = _sample_baraah_products()
        w_bad = StrictFailingWriter(lambda ctx: [dict(type='text', text='???')])
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(intent='continue', changes=[], contact={}, answer=dict(facts=[dict(product_id='@store', field='delivery_fee')], question_field='product')),
            writer=w_bad, product_photos=_photos_fn,
        )
        entry.migrate()
        r = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-live-r6',
            message_id='m1', text='هل يمكنني الحصول على جاكيت بحجم أكبر؟\nكم تبلغ تكلفة التوصيل إلى محافظتي؟',
        )
        self.assertEqual(r['action'], 'continue', f'Meta quick-reply must recover cleanly! got {r}')

    def test_21_warehouse_kids_letter_and_year_sizes_map_to_arabic_months_never_xxxl(self):
        from account_app import warehouse_sync
        # P035 (1-4y) with L/XL/XXL -> 24/36/48 شهر
        p035 = dict(store_id='baraah-kids', product_id='P035', sizes='من 1 الى 4 سنوات',
                    selection_mode='age', size_system='age', colors='اخضر، رصاصي، نيلي')
        norm35 = warehouse_sync.normalize_variants_for_product(p035, [
            {'color': 'اخضر', 'size': 'L', 'quantity': 0},
            {'color': 'اخضر', 'size': 'XL', 'quantity': 2},
            {'color': 'نيلي', 'size': 'XXL', 'quantity': 1},
        ])
        sz35 = {r['size'] for r in norm35}
        self.assertEqual(sz35, {'24 شهر', '36 شهر', '48 شهر'})
        # P026 (2-7y) with S..XXXL -> 24..84 شهر
        p026 = dict(store_id='baraah-kids', product_id='P026', sizes='من 2 الى 7 سنوات',
                    selection_mode='age', size_system='age', colors='بيج')
        norm26 = warehouse_sync.normalize_variants_for_product(p026, [
            {'color': 'بيجي', 'size': 'S', 'quantity': 0},
            {'color': 'بيجي', 'size': 'M', 'quantity': 1},
            {'color': 'بيجي', 'size': 'L', 'quantity': 1},
            {'color': 'بيجي', 'size': 'XL', 'quantity': 0},
            {'color': 'بيجي', 'size': 'XXL', 'quantity': 0},
            {'color': 'بيجي', 'size': 'XXXL', 'quantity': 2},
        ])
        by_sz26 = {r['size']: r['quantity'] for r in norm26}
        self.assertEqual(by_sz26['36 شهر'], 1)
        self.assertEqual(by_sz26['48 شهر'], 1)
        self.assertEqual(by_sz26['84 شهر'], 2)
        # P036 (6-12y) with plain years '6','8','10','12' -> 72..144 شهر
        p036 = dict(store_id='baraah-kids', product_id='P036', sizes='من 6 الى 12 سنة',
                    selection_mode='age', size_system='age', colors='ابيض')
        norm36 = warehouse_sync.normalize_variants_for_product(p036, [
            {'color': 'ابيض', 'size': '6', 'quantity': 1},
            {'color': 'ابيض', 'size': '10', 'quantity': 1},
        ])
        self.assertEqual({r['size'] for r in norm36}, {'72 شهر', '120 شهر'})

    def test_22_post_booking_upsell_checks_live_warehouse_stock_and_formats_1000_cleanly(self):
        # Live R#8 fix: Order for age 8 (size='8 سنوات', age_months=None!) MUST NOT offer P024
        # when P024's live warehouse variant_stock only has 60 شهر (5y) and 72 شهر (6y)!
        db = _make_db()
        prods = _sample_baraah_products()
        for p in prods:
            if p['product_id'] == 'P034':
                p['size_system'] = 'legacy'
            if p['product_id'] == 'P024':
                p['clearance'] = True
                p['_warehouse_live'] = {'enabled': True}
                p['variant_stock'] = [
                    {'color': 'وردي', 'size': '60 شهر', 'quantity': 1},
                    {'color': 'بنفسجي', 'size': '72 شهر', 'quantity': 3},
                ]
        entry = Entrypoint(
            db, lambda s: prods, lambda s, p: 5000,
            decide=lambda ctx: dict(
                intent='buy',
                changes=[dict(values=dict(product_id='P034', color='أسود', size='8 سنوات'))],
                contact={}, answer=dict(facts=[], question_field=None),
            ),
            writer=FakeWriter(), product_photos=_photos_fn,
        )
        entry.migrate()
        r = entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc', sender_id='s-upsell-age8',
            message_id='m1', text='احجزلي قمصلة مدرسة اسود عمر 8 سنوات بغداد المنصور 07711223344',
            ad={'ad_id': '120252420612220095'},
        )
        self.assertEqual(r['action'], 'booked')
        sk = Scope('baraah-kids', 'zernio', 'acc', 's-upsell-age8').key
        out = [json.loads(row[0]) for row in db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? ORDER BY id", (sk,)
        ).fetchall()]
        upsell_pids = [p.get('post_booking_upsell', {}).get('product_id') for p in out if p.get('post_booking_upsell')]
        self.assertNotIn('P024', upsell_pids, f'OOS age-8 warehouse item P024 must NOT be offered as upsell! got {out}')
        self.assertFalse(any('1 ألف' in p.get('text', '') for p in out), 'Discount must never print "1 ألف"!')

    def test_23_ghost_booking_guard_and_baghdad_street_province_inference(self):
        from account_app import checkout
        # Ghost bookings MUST be rejected by copy_guard before order_saved=True!
        with self.assertRaises(ValueError):
            copy_guard.validate_copy(
                [dict(type='text', text='تدللين من عيوني، سجلت يمي قياس 10 سنوات باللون الأسود 🌸')],
                None, dict(order_saved=False, store_id='baraah-kids'),
            )
        with self.assertRaises(ValueError):
            copy_guard.validate_copy(
                [dict(type='text', text='تدلل أخي، اعتمدتلك اللون الأبيض للقطعتين وراح نجهزهن إلك 🌷')],
                None, dict(order_saved=False, store_id='baraah-kids'),
            )
        # Raw adult XXXL on baraah-kids MUST be rejected by copy_guard!
        with self.assertRaises(ValueError):
            copy_guard.validate_copy(
                [dict(type='text', text='القياسات المتوفرة XL، XXL عيوني 🌷')],
                None, dict(order_saved=False, store_id='baraah-kids'),
            )
        # Famous Baghdad landmarks MUST infer province='بغداد' automatically!
        parsed = checkout.contact_fields('شارع فلسطين ساحة بيروت 07732744467', {})
        self.assertEqual(parsed.get('province'), 'بغداد')

    def test_24_male_gender_correction_overrides_stale_female_and_alawan_typo_detected(self):
        from account_app import owner_sales, sales_answers
        g = owner_sales.address_gender(
            'حساب عام', explicit='female',
            text='شكد سعره',
            history=[{'role': 'user', 'text': 'اني رجال مو مره وكل شويه كتولي حبيبتي'}],
            store_id='baraah-kids',
        )
        self.assertEqual(g, 'male')
        self.assertIn('colors', sales_answers.topics('هذا بعد بي الاوان'))

    def test_25_iraqi_bargain_and_thnihum_typo_resolves_pending_multiphoto(self):
        from account_app.sales_runtime.runtime import Runtime
        cat = Catalog('baraah-kids', _sample_baraah_products())
        picks1 = Runtime.resolved_multi_photo_picks(cat, ['P034', 'P039'], 'ثنينات هم ب ٣٠ يصير', has_contact=True)
        self.assertEqual(set(picks1), {'P034', 'P039'})
        picks2 = Runtime.resolved_multi_photo_picks(cat, ['P034', 'P039'], 'اي هسه ثنيهم سعرهم كم حتى احجز')
        self.assertEqual(set(picks2), {'P034', 'P039'})

    def test_26_dec19_kurdish_sorani_address_age_and_phone_followup(self):
        from account_app import checkout, product_variants
        # Hemn Mohamad Sharif: Kurdish Sorani age, confirmation, and Sulaymaniyah/Tasluja address
        self.assertEqual(product_variants.child_age('4 سنە'), 4.0)
        self.assertTrue(checkout.is_confirmation('زۆر باشە ئەمە وێت'))
        self.assertTrue(checkout.explicit_purchase('زۆر باشە ئەمە وێت'))
        for raw, expected_prov in (
            ('سڵێمانی طاسلوجە', 'السليمانية'),
            ('هەولێر عەنکاوە', 'أربيل'),
            ('دهۆک سێمێل', 'دهوك'),
            ('کەرکوک رەحیماوا', 'كركوك'),
            ('زاخۆ بازار', 'دهوك'),
            ('ڕانیە ناوبازار', 'السليمانية'),
        ):
            parsed = checkout.contact_fields(raw, {'phone': '07708271113'})
            self.assertEqual(parsed.get('province'), expected_prov, raw)
            self.assertEqual(parsed.get('address'), raw, raw)

    def test_27_dec19_item_plus_delivery_total_question_computes_17k(self):
        from account_app import sales_answers
        from account_app.sales_runtime import hybrid_playbook
        from account_app.sales_runtime.response import Responses
        from account_app.sales_runtime.store import Store

        for phrase in ('هيه وتوصيل شكد', 'هي والتوصيل شكد', 'هو وتوصيله شكد', 'بيش ويا التوصيل', 'الفستان والتوصيل شكد'):
            t = sales_answers.topics(phrase)
            self.assertIn('price', t, phrase)
            self.assertIn('delivery', t, phrase)
            self.assertTrue(hybrid_playbook.is_total_with_delivery_question(phrase), phrase)

        # End-to-end Responses.prepare on P038 (12k) + 5k flat delivery -> amounts must contain total=17000!
        db = _make_db()
        prods = _sample_baraah_products()
        cat = Catalog('baraah-kids', prods)
        store = Store(db)
        store.migrate()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'u-yahussein')
        ev = store.append(scope, 'm1', kind='message', actor='customer', payload={'text': 'هيه وتوصيل شكد', 'media_kind': 'text'})
        snap = store.snapshot(scope)
        st = snap['data']
        st['focus_product_id'] = 'P038'
        st['focus_source'] = 'image'
        st['cart'] = [{'line_id': 'L1', 'product_id': 'P038', 'color': 'أسود', 'size': None, 'age_months': 60, 'size_system': 'age', 'quantity': 1}]
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st, ensure_ascii=False), scope.key))
        db.commit()

        captured_ctx = {}

        class CaptureWriter:
            def __call__(self, context):
                captured_ctx.update(context)
                return [dict(type='text', text='سعره {{unit_price}} والتوصيل {{delivery_fee}}، يعني المجموع {{total}} واصل. تحبين نثبتلج الحجز؟')]

        policy = {'delivery_fee': {'بغداد': 5000, 'البصرة': 5000}, 'delivery_time': '24 ساعة إلى يومين'}
        responses = Responses(store, lambda s: cat, CaptureWriter(), lambda s: policy)
        outcome = {
            'action': 'continue', 'state_version': snap['version'],
            'readiness': {'ready': False, 'missing_fields': ['contact.phone', 'contact.address', 'contact.province', 'purchase_intent'], 'conditions': []},
            'answer_plan': {'facts': [{'product_id': 'P038', 'field': 'price'}, {'product_id': '@store', 'field': 'delivery_fee'}], 'question_field': 'purchase_intent'},
        }
        responses.prepare(scope, ev['id'], outcome)
        self.assertEqual(captured_ctx.get('amounts', {}).get('delivery_fee'), 5000)
        self.assertEqual(captured_ctx.get('amounts', {}).get('total'), 17000)

    def test_28_dec19_older_kids_chinese_cm_120_to_170_covers_age_12_and_13(self):
        from account_app import warehouse_sync
        # Awtar Al-Farah: P028 (5-13y) has warehouse cm sizes 120..170; 160 & 170 MUST cover 11-13y (incl. age 12)!
        p028 = {
            'product_id': 'P028', 'store_id': 'baraah-kids', 'product_name': 'تراك ولادي بناتي',
            'sizes': 'من 5 الى 13 سنة', 'colors': 'رصاص فستقي', 'price': '12000',
            'stock': 'متوفر', 'status': 'active', 'size_system': 'age', 'selection_mode': 'age',
        }
        link = {
            'enabled': True, 'warehouse_item_id': 'wh-p028', 'warehouse_item_name': 'تراك', 'warehouse_sku': '28',
            'last_quantity': 15,
            'last_variants': [
                {'color': 'رصاصي', 'size': '130', 'quantity': 2},
                {'color': 'رصاصي', 'size': '140', 'quantity': 1},
                {'color': 'رصاصي', 'size': '150', 'quantity': 1},
                {'color': 'رصاصي', 'size': '160', 'quantity': 0},
                {'color': 'رصاصي', 'size': '170', 'quantity': 2},
                {'color': 'فستقي', 'size': '120', 'quantity': 0},
                {'color': 'فستقي', 'size': '140', 'quantity': 1},
                {'color': 'فستقي', 'size': '150', 'quantity': 1},
                {'color': 'فستقي', 'size': '160', 'quantity': 3},
                {'color': 'فستقي', 'size': '170', 'quantity': 4},
            ],
        }
        ov = warehouse_sync.overlay_product(p028, link)
        self.assertIn('13 سنة', ov['sizes'])
        self.assertGreaterEqual(ov['age_max_months'], 156)
        # Age 12 (144 months) MUST be available in both رصاصي & فستقي (mapped to 170 = 156 شهر)
        ch12 = variant_inventory.choices(ov, size='144 شهر')
        self.assertEqual({r['color'] for r in ch12}, {'رصاصي', 'فستقي'})
        # Age 5 (120 = qty 0) MUST remain OOS, and Age 14 (168 months) MUST remain OOS
        self.assertEqual(variant_inventory.choices(ov, size='60 شهر'), [])
        self.assertEqual(variant_inventory.choices(ov, size='168 شهر'), [])

    def test_29_dec19_compact_total_with_delivery_and_post_booking_addon_offers(self):
        from account_app import sales_answers
        from account_app.sales_runtime import hybrid_playbook
        # Ahmad Kareem: "يعني 20مع توصيل" (no space between 20 and مع) MUST detect both price & total_with_delivery!
        for phrase in ('يعني 20مع توصيل', '20ويا التوصيل', 'يعني 17 مع توصيل'):
            self.assertIn('price', sales_answers.topics(phrase), phrase)
            self.assertTrue(hybrid_playbook.is_total_with_delivery_question(phrase), phrase)

    def test_30_dec19_pending_photo_with_ad_provisional_product_and_age_confirms_instead_of_pausing(self):
        from account_app.sales_runtime.response import Responses
        from account_app.sales_runtime.store import Store

        db = _make_db()
        prods = _sample_baraah_products()
        cat = Catalog('baraah-kids', prods)
        store = Store(db)
        store.migrate()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'u-umm-mohammed')
        ev = store.append(scope, 'm3', kind='message', actor='customer', payload={'text': '٣سنه', 'media_kind': 'text'})
        snap = store.snapshot(scope)
        policy = {'delivery_fee': {'بغداد': 5000}, 'delivery_time': '24 ساعة إلى يومين'}
        writer = FakeWriter(lambda ctx: [dict(type='text', text='تقصدين هذا الموديل عيوني؟')])
        responses = Responses(store, lambda s: cat, writer, lambda s: policy, product_photos=_photos_fn)
        outcome = {
            'action': 'continue', 'state_version': snap['version'],
            'photo_pending': 2, 'provisional_product': 'P038', 'pending_matched_ids': [],
        }
        res = responses.prepare(scope, ev['id'], outcome)
        self.assertEqual(res['action'], 'queued')
        out = [json.loads(r[0]) for r in db.execute('SELECT payload FROM sales_v2_outbox WHERE scope=?', (scope.key,)).fetchall()]
        self.assertTrue(any(p.get('confirm_photo_product', {}).get('product_id') == 'P038' for p in out))

    def test_31_dec19_contradictory_bundle_price_text_is_never_leaked(self):
        # لااحد لااحد: P028 card says "12000 قطعتين ب 25 الف" (25k > 2*12k=24k) -> facts MUST NOT leak "25 الف"!
        bad_p028 = {
            'product_id': 'P028', 'product_name': 'تراك ولادي بناتي',
            'price': '12000 قطعتين ب 25 الف', 'stock': 'متوفر', 'status': 'active',
        }
        f = facts.product_fact(bad_p028, 'price')
        self.assertIsNotNone(f)
        self.assertIn('12000', f['value'])
        self.assertNotIn('25', f['value'])
        # Valid discount bundle ("15000 قطعتين ب 25 الف", 25k < 30k) stays untouched!
        good_p = {
            'product_id': 'P035', 'product_name': 'قمصلة بيبي',
            'price': '15000 قطعتين ب 25 الف', 'stock': 'متوفر', 'status': 'active',
        }
        f_good = facts.product_fact(good_p, 'price')
        self.assertIn('25', f_good['value'])


if __name__ == '__main__':
    unittest.main()
