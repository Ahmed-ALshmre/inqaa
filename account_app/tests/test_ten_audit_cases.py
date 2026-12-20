"""Regression tests for the 10 live-audit edge cases (Dec 20, 2026)."""
import json
import sqlite3
import unittest

import account_app.app as app_module
from account_app import variant_inventory, zernio
from account_app.sales_runtime import live as sales_runtime_live
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.store import Scope, Store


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


def _fake_photos(prod, colors, *, include_unavailable=False):
    if not prod:
        return []
    return [{'type': 'image', 'url': f"https://sim.local/product_image/{prod['product_id']}.jpg",
             'product_id': prod['product_id'], 'color': ''}]


def _drain(db, scope):
    rows = db.execute("SELECT id, payload FROM sales_v2_outbox WHERE scope=? AND status='queued' ORDER BY id",
                      (scope.key,)).fetchall()
    out = []
    for r in rows:
        pl = json.loads(r['payload'])
        out.append(pl)
        db.execute("UPDATE sales_v2_outbox SET status='accepted', provider_id=? WHERE id=?",
                   (f'sent-{r["id"]}', r['id']))
    db.commit()
    return out


class TenAuditCasesTests(unittest.TestCase):
    def setUp(self):
        self.db = _make_db()

    def tearDown(self):
        self.db.close()

    def test_case3_and_17_iraqi_non_delivery_escalates_immediately_without_upsell(self):
        products = [{
            'store_id': 'baraah-kids', 'product_id': 'P034', 'product_name': 'قمصلة فرو',
            'price': '17000', 'colors': 'أسود', 'sizes': '5 إلى 10 سنوات',
            'selection_mode': 'age', 'size_system': 'age', 'stock': 'متوفر', 'status': 'active',
        }]
        decide = lambda ctx: {'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {'facts': [], 'question_field': None, 'goal': ''}}
        entry = Entrypoint(self.db, lambda s: products, lambda s, p: 5000, decide, 'تم الحجز', product_photos=_fake_photos)
        # Case 17: "شو موصلت القمصله" / "شو موصلن" immediately escalates to order_tracking!
        r1 = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a1',
                           sender_id='baraah-kids::c17a', message_id='m1', text='شو موصلت القمصله')
        self.assertEqual(r1['action'], 'human')
        self.assertEqual(r1['reason'], 'order_tracking')
        r2 = entry.receive(store_id='baraah-kids', channel='zernio', account_id='a1',
                           sender_id='baraah-kids::c17b', message_id='m2', text='شو موصلن')
        self.assertEqual(r2['action'], 'human')
        self.assertEqual(r2['reason'], 'order_tracking')
        # Case 3: "عيني لهسه ماكو الطلب شنو الوضع ؟" immediately escalates to order_tracking!
        r3 = entry.receive(store_id='al-fatena', channel='zernio', account_id='a1',
                           sender_id='al-fatena::c3', message_id='m3', text='عيني لهسه ماكو الطلب شنو الوضع ؟')
        self.assertEqual(r3['action'], 'human')
        self.assertEqual(r3['reason'], 'order_tracking')

    def test_case5_and_6_oos_and_unavailable_auto_adopt_single_alternative_without_loop_or_price_flip(self):
        products = [
            {'store_id': 'khuyoot', 'product_id': 'P003', 'product_name': 'تنورة قديمة',
             'product_family': 'skirts', 'price': '12000', 'colors': 'أسود', 'sizes': '38 إلى 48',
             'selection_mode': 'legacy', 'size_system': 'numeric', 'stock': 'نفذ', 'status': 'inactive'},
            {'store_id': 'khuyoot', 'product_id': 'P007', 'product_name': 'تنورة إيطالي',
             'product_family': 'skirts', 'price': '16000', 'colors': 'أسود، أزرق، رصاصي', 'sizes': '38 إلى 48',
             'selection_mode': 'legacy', 'size_system': 'numeric', 'stock': 'متوفر', 'status': 'active'},
        ]
        decide = lambda ctx: {'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {'facts': [], 'question_field': None, 'goal': ''}}
        writer = lambda ctx: [{'type': 'text', 'text': 'عيوني الموديل البديل متوفر وسعره 16 ألف 🌷'}]
        entry = Entrypoint(
            self.db, lambda s: products, lambda s, p: 5000, decide, 'تم الحجز',
            media=lambda c, k, r, p: {'status': 'matched', 'product_ids': ['P003'], 'positions': [{'product_id': 'P003'}]},
            writer=writer, product_photos=_fake_photos,
            text_reference=lambda c, t, cat, preferred=None: {'source': 'conversation', 'product_id': preferred or 'P003'},
        )
        scope = Scope('khuyoot', 'zernio', 'a1', 'khuyoot::c6')
        # Turn 1: unavailable P003 -> sends P007 photo ONCE and tags offered_single_product='P007'
        entry.receive(store_id='khuyoot', channel='zernio', account_id='a1', sender_id='khuyoot::c6',
                      message_id='m1', text='بيش', media_kind='image', media_ref=['https://cdn.sim/p003.jpg'])
        out1 = _drain(self.db, scope)
        imgs1 = [p for p in out1 if p.get('type') == 'image']
        self.assertEqual(len(imgs1), 1)
        self.assertEqual(imgs1[0]['product_id'], 'P007')
        self.assertEqual(out1[-1].get('offered_single_product'), 'P007')
        # Turn 2: customer asks "قياس 46" -> MUST auto-adopt P007 and NOT re-send P007 photo!
        entry.receive(store_id='khuyoot', channel='zernio', account_id='a1', sender_id='khuyoot::c6',
                      message_id='m2', text='قياس 46')
        out2 = _drain(self.db, scope)
        imgs2 = [p for p in out2 if p.get('type') == 'image']
        self.assertEqual(len(imgs2), 0)
        self.assertEqual(Store(self.db).snapshot(scope)['data'].get('focus_product_id'), 'P007')

    def test_case2_kids_age_mismatch_attaches_in_stock_age_alternatives(self):
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P026', 'product_name': 'قمصلة بني',
             'product_family': 'outerwear', 'price': '12000', 'colors': 'جوزي', 'sizes': '6 إلى 7 سنوات',
             'selection_mode': 'age', 'size_system': 'age', 'age_min_months': 72, 'age_max_months': 84,
             'stock': 'متوفر', 'status': 'active'},
            {'store_id': 'baraah-kids', 'product_id': 'P009', 'product_name': 'فستان شتوي',
             'product_family': 'dresses', 'price': '10000', 'colors': 'أحمر', 'sizes': '1 إلى 3 سنوات',
             'selection_mode': 'age', 'size_system': 'age', 'age_min_months': 12, 'age_max_months': 36,
             'stock': 'متوفر', 'status': 'active'},
        ]
        decide = lambda ctx: {'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {'facts': [], 'question_field': None, 'goal': ''}}
        writer = lambda ctx: [{'type': 'text', 'text': 'أخي القمصلة تبدي من 6 سنوات، دزيتلك بديل متوفر لعمر سنة و3 أشهر 🌷 يعجبك؟'}]
        entry = Entrypoint(
            self.db, lambda s: products, lambda s, p: 5000, decide, 'تم الحجز',
            writer=writer, product_photos=_fake_photos,
            text_reference=lambda c, t, cat, preferred=None: {'source': 'conversation', 'product_id': 'P026'},
        )
        scope = Scope('baraah-kids', 'zernio', 'a1', 'baraah-kids::c2')
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a1', sender_id='baraah-kids::c2',
                      message_id='m1', text='العمر سنة وثلاث شهور عندك')
        out = _drain(self.db, scope)
        alt_imgs = [p for p in out if p.get('type') == 'image']
        self.assertTrue(any(p.get('product_id') == 'P009' for p in alt_imgs))

    def test_case8_feature_mismatch_triggers_soft_pivot_instead_of_dead_withdraw(self):
        products = [
            {'store_id': 'al-fatena', 'product_id': 'P016', 'product_name': 'عباءة',
             'product_family': 'abayas', 'price': '18000', 'colors': 'وردي', 'sizes': '38 إلى 52',
             'selection_mode': 'legacy', 'size_system': 'numeric', 'stock': 'متوفر', 'status': 'active'},
            {'store_id': 'al-fatena', 'product_id': 'P010', 'product_name': 'سوت قطعتين',
             'product_family': 'sets', 'price': '20000', 'colors': 'أسود', 'sizes': '38 إلى 52',
             'selection_mode': 'legacy', 'size_system': 'numeric', 'stock': 'متوفر', 'status': 'active'},
        ]
        decide = lambda ctx: {'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {'facts': [], 'question_field': None, 'goal': ''}}
        writer = lambda ctx: [{'type': 'text', 'text': 'ولا يهمج عيوني، دزيتلج صورة سوت قطعتين راقي متوفر، يعجبج؟ 🌷'}]
        entry = Entrypoint(
            self.db, lambda s: products, lambda s, p: 5000, decide, 'تم الحجز',
            writer=writer, product_photos=_fake_photos,
            text_reference=lambda c, t, cat, preferred=None: {'source': 'conversation', 'product_id': 'P016'},
        )
        scope = Scope('al-fatena', 'zernio', 'a1', 'al-fatena::c8')
        res = entry.receive(store_id='al-fatena', channel='zernio', account_id='a1', sender_id='al-fatena::c8',
                            message_id='m1', text='لا شكرا حبيبتي عبالي بينصل ويه العباية')
        self.assertEqual(res['action'], 'continue')
        out = _drain(self.db, scope)
        self.assertTrue(any(p.get('type') == 'image' and p.get('product_id') == 'P010' for p in out))

    def test_case16_explicit_intent_switch_normalizes_jeans_and_switches_product(self):
        products = [
            {'store_id': 'baraah-kids', 'product_id': 'P038', 'product_name': 'فستان كروهات',
             'product_family': 'dresses', 'price': '12000', 'colors': 'أسود', 'sizes': '2 إلى 6 سنوات',
             'selection_mode': 'age', 'size_system': 'age', 'stock': 'متوفر', 'status': 'active'},
            {'store_id': 'baraah-kids', 'product_id': 'P035', 'product_name': 'طقم جنز',
             'product_family': 'sets', 'price': '22000', 'colors': 'أزرق', 'sizes': '4 إلى 10 سنوات',
             'selection_mode': 'age', 'size_system': 'age', 'stock': 'متوفر', 'status': 'active'},
        ]
        # Verify first_message_named_products matches "طقم الجينز" -> "طقم جنز"
        token = app_module._current_store_id.set('baraah-kids')
        try:
            named = app_module.first_message_named_products('اريد طقم الجينز الولادي عمر 6 سنوات', products)
        finally:
            app_module._current_store_id.reset(token)
        self.assertEqual([p['product_id'] for p in named], ['P035'])

        # Verify runtime switches focus to P035 when customer says "دااقصد على طقم الجينز الولادي"
        decide = lambda ctx: {'intent': 'continue', 'changes': [], 'contact': {}, 'answer': {'facts': [], 'question_field': None, 'goal': ''}}
        writer = lambda ctx: [{'type': 'text', 'text': 'عيوني طقم الجنز سعره 22 ألف ومتوفر لعمر 6 سنوات 🌷'}]
        entry = Entrypoint(
            self.db, lambda s: products, lambda s, p: 5000, decide, 'تم الحجز',
            writer=writer, product_photos=_fake_photos,
            text_reference=lambda c, t, cat, preferred=None: {'source': 'conversation', 'product_id': preferred or 'P038'},
        )
        scope = Scope('baraah-kids', 'zernio', 'a1', 'baraah-kids::c16')
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a1', sender_id='baraah-kids::c16',
                      message_id='m1', text='شكد سعر فستان كروهات')
        _drain(self.db, scope)
        entry.receive(store_id='baraah-kids', channel='zernio', account_id='a1', sender_id='baraah-kids::c16',
                      message_id='m2', text='فستان البنية اريد عمر 6 سنوات حبي دااقصد على طقم الجينز الولادي كاتبين ب18')
        _drain(self.db, scope)
        self.assertEqual(Store(self.db).snapshot(scope)['data'].get('focus_product_id'), 'P035')


if __name__ == '__main__':
    unittest.main()
