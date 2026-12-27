"""Check complete isolated sales conversations, including the messages actually queued."""
import json
import os
import unittest
from unittest.mock import Mock, patch

from account_app import zernio, warehouse_sync
from account_app.sales_runtime import copy_guard, live
from account_app.sales_runtime.contact import declarations
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.intent import purchase_selected
from account_app.sales_runtime.runtime import Runtime
from account_app.sales_runtime.response import photo_stock
from account_app.sales_runtime.store import Scope
from account_app.tests.test_post_v3_fixes import _make_db, _sample_baraah_products, _photos_fn, FakeWriter


class ContinuityTests(unittest.TestCase):
    def setUp(self):
        self.db = _make_db()
        self.addCleanup(self.db.close)
        self.scope = Scope('baraah-kids', 'zernio', 'a' * 24, 'baraah-kids::zn-qa')
        self.positions = [dict(product_id=p) for p in ('P039', 'P034', 'P036')]
        self.decisions = []
        self.plan = dict(intent='continue')
        self.idx = 0

        def decide(context):
            self.decisions.append(context)
            return self.plan

        def observe(*args):
            ids = [p['product_id'] for p in self.positions if p.get('product_id')]
            return dict(status='ambiguous', product_ids=sorted(set(ids)), positions=self.positions,
                        latest_match=ids[-1], unmatched_count=self.positions.count({}))

        self.entry = Entrypoint(self.db, lambda _: _sample_baraah_products(), lambda *_: 5000,
                                decide, writer=FakeWriter(), media=observe, product_photos=_photos_fn)
        self.entry.migrate()

    def turn(self, text, **kwargs):
        self.idx += 1
        result = self.entry.receive(store_id=self.scope.store, channel=self.scope.channel,
            account_id=self.scope.account, sender_id=self.scope.sender, message_id=str(self.idx), text=text, **kwargs)
        parts = []
        while record := self.entry.store.claim_reply(self.scope):
            parts.append(record['payload'])
            self.entry.store.settle_reply(self.scope, record['id'], 'accepted', str(record['id']))
            if record['payload'].get('purpose') == 'checkout_contacts':
                self.entry.runtime.accept_checkout_prompt(self.scope, 'prompt:'+str(record['id']),
                                                          self.entry.store.snapshot(self.scope)['version'], record['id'])
        self.state = self.entry.store.snapshot(self.scope)['data']
        return result, parts

    def album(self, text=''):
        return self.turn(text, media_kind='image', media_ref=['https://example.test/'+str(i)
                                                             for i in range(len(self.positions))])

    def test_position_and_contact_are_independent(self):
        result, parts = self.album()
        self.assertEqual([p['product_id'] for p in parts if p['type'] == 'image'], ['P039','P034','P036'])
        for text in ['07700000001', 'بغداد المنصور قرب مدرسة الاختبار']:
            outcome, sent = self.turn(text)
            self.assertTrue(sent, outcome)
            self.assertFalse(self.state['cart'])
            self.assertFalse(self.decisions, 'An address may not resolve the model by its landmark')
            self.assertIsNone(self.state.get('focus_product_id'))
            self.assertEqual('active', self.state['control_mode'])
        self.assertEqual('07700000001', self.state['contact']['phone'])
        self.plan = dict(intent='buy', changes=[dict(values=dict(product_id='P034', color='نيلي', age_months=84))])
        result, _ = self.turn('احجزيلي الثانية نيلي عمر ٧')
        self.assertEqual('booked', result['action'], result)
        self.assertEqual(['P034'], [r[0] for r in self.db.execute('SELECT product_id FROM orders')])

    def test_pair_subset_uses_customer_order(self):
        self.album()
        self.plan = dict(intent='buy', changes=[dict(new_line=True, values=dict(product_id=pid,
                         color=color, age_months=120)) for pid, color in [('P039','أزرق'),('P036','رصاصي')]])
        outcome, _ = self.turn('اريد الأولى والثالثة ازرق ورصاصي عمر 10')
        self.assertEqual('continue', outcome['action'], outcome)
        self.assertEqual(['P039','P036'], self.decisions[-1]['requested_photo_products'])
        self.assertEqual({'P039','P036'}, {line['product_id'] for line in self.state['cart']})
        result, _ = self.turn('بغداد المنصور قرب مدرسة الاختبار 07700000001')
        self.assertEqual('booked', result['action'], result)
        self.assertEqual(1, self.db.execute('SELECT count(*) FROM orders').fetchone()[0])

    def test_unknown_middle_slot_does_not_shift_numbering_or_book_all(self):
        self.positions.insert(1, {})
        _, parts = self.album()
        self.assertIn('رقم 2', parts[-1]['text'])
        self.assertIn('رقم 3', next(p['text'] for p in parts if p.get('product_id') == 'P034' and p['type'] == 'text'))
        self.assertEqual([], Runtime.album_ordinals('الثانية', self.positions))
        self.assertEqual(['P034'], Runtime.album_ordinals('الصورة رقم ٣', self.positions))
        for message in ('اريد الثانية', 'احجزيلي كلهن', '07700000001 بغداد المنصور قرب مدرسة الاختبار'):
            result, parts = self.turn(message)
            self.assertNotIn(result['action'], ('human', 'booked'), result)
            self.assertTrue(parts, message)
            self.assertFalse(self.state['cart'])

    def test_partial_album_with_six_photos_and_sticker(self):
        self.positions = [dict(product_id='P039'), dict(sticker=True), {}, dict(product_id='P034'),
                          dict(product_id='P035'), dict(product_id='P024'), dict(product_id='P032')]
        _, parts = self.album('شنو بيه قياسات')
        self.assertEqual([p['product_id'] for p in parts if p['type']=='image'], ['P039','P034','P035','P024','P032'])
        self.assertIn('رقم 2', parts[-1]['text'])
        self.assertIn('رقم 6', parts[-2]['text'])
        self.assertFalse(self.state['cart'])

    def test_large_album_requests_smaller_batches_without_guessing(self):
        self.positions *= 3
        _, parts = self.album()
        self.assertIn('8 صور', parts[-1]['text'])
        self.assertFalse(self.state['cart'])

    def test_sticker_and_contact_do_not_take_a_position(self):
        slots = [dict(sticker=True), self.positions[1], dict(contact_image=True), self.positions[0]]
        self.assertEqual(['P039'], Runtime.album_ordinals('الثانية', slots))
        self.assertIsNone(Runtime.album_ordinals('الاولى لو الثانية', slots))
        self.assertIsNone(Runtime.album_ordinals('لون ثاني', slots))

    def test_no_ghost_booking(self):
        for msg in ('حجزنا طلبج بنجاح','خلص طلبج تأكد','تأكد حجزج','تدللين حياتي، ثبتت اللون الأسود للقمصلة 🌸',
                    'سجلت القطعتين لعمر 10 سنين','شاtransfري براحتج'):
            with self.assertRaises(ValueError):
                copy_guard.validate_copy([dict(type='text', text=msg)],None,dict(order_saved=False,store_id=self.scope.store))

    def test_customer_can_reply_with_photo_number_after_separate_shipping_data(self):
        self.album()
        self.turn('07700000001')
        self.turn('بغداد المنصور قرب مدرسة الاختبار')
        outcome, _ = self.turn('٢')
        self.assertEqual('continue', outcome['action'])
        self.assertEqual('P034', self.state['focus_product_id'])
        self.assertFalse(self.state.get('order_id'))

    def test_swapped_prices_do_not_reach_customer(self):
        self.entry.responses.writer = FakeWriter(lambda _: [
            dict(type='text',text='الأول بـ17 ألف'),dict(type='text',text='الثاني بـ22 ألف'),
            dict(type='text',text='الثالث بـ16 ألف'),dict(type='text',text='يا واحد عجبج؟')])
        _, parts = self.album()
        self.assertEqual(['P039','P034','P036'],[p['product_id'] for p in parts if p['type']=='image'])
        for pos,price in enumerate(('22 ألف','17 ألف','16 ألف')):
            self.assertIn(price, parts[pos*2+1]['text'])

    def test_photo_inventory_is_scoped_to_size_and_product(self):
        p = dict(product_id='A', sizes='40 إلى 48', size_system='clothing', variant_stock=[
            dict(size='44',color='اسود',quantity=0), dict(size='46',color='اسود',quantity=1),
            dict(size='44',color='نيلي',quantity=1)])
        lines = [dict(product_id='A',size='44'), dict(product_id='B',size='46')]
        view = photo_stock(p, lines, 'دزي الالوان')
        self.assertEqual(['نيلي'], [r['color'] for r in view['variant_stock']])
        self.assertEqual(['اسود'], [r['color'] for r in photo_stock(p, lines, 'دزي صور قياس 46')['variant_stock']])
        self.assertIsNone(photo_stock(p, lines, 'دزي صور قياس 48'))
        self.assertEqual(3,len(p['variant_stock']))

    def test_same_image_cannot_replace_a_requested_subset_with_everything(self):
        self.album()
        self.assertEqual([], Runtime.resolved_multi_photo_picks(self.entry.load_catalog(self.scope.store),
                         ['P039','P034','P036'], 'اريدهن ثنينهن'))
        result, parts = self.turn('اريد هذني الاثنين')
        self.assertNotIn(result['action'], ('human', 'booked'))
        self.assertTrue(parts)
        self.assertFalse(self.state['cart'])

    def test_phone_last_and_intent(self):
        self.assertTrue(purchase_selected('اخذيلي الاسود عمر ٧'))
        for q in ('لا اخذيلي صورة الاسود', 'اخذيلي صورة قياس 44', 'اخذيلي الاسود شكد؟'):
            self.assertFalse(purchase_selected(q), q)
        info = declarations('احجزيلي أسود قياس 44 بغداد المنصور قرب مدرسة الاختبار 07700000001', {})
        self.assertEqual('بغداد', info['province'])
        self.assertIn('المنصور', info['address'])
        self.assertNotIn('44', info['address'])

    def test_external_page_replies_are_isolated(self):
        s = self.scope
        zernio.init_db(self.db)
        self.db.execute("INSERT INTO zernio_conversations VALUES(?,?,?,?,?,?)",
                        (s.sender, s.account, 'test','contact','facebook',s.store))
        msg = dict(direction='outgoing', message='النيلي موجود', createdAt='2026-12-17T10:00:00Z')
        body = [msg, msg, dict(msg, accountId='bad'), dict(msg, conversationId='other'), dict(msg, sentVia='api'),
                dict(msg, direction='incoming'), dict(msg, isDeleted=True), dict(msg, createdAt='wrong'),
                dict(msg, createdAt='2026-12-17T12:00:00Z'), dict(msg, isAutomated=True)]
        fake = Mock(status_code=200)
        fake.json.return_value = dict(messages=[dict(m, message=str(i)) if i > 1 else m for i,m in enumerate(body)])
        with patch.dict(os.environ, ZERNIO_BARAAH_KIDS_ENABLED='1', ZERNIO_API_KEY='test',
                ZERNIO_ACCOUNTS=json.dumps({s.account:dict(platform='facebook', store_id=s.store)})), \
             patch.object(zernio.requests,'get',return_value=fake) as get:
            cutoff = '2026-12-17T14:00:00+03:00'
            self.assertEqual([msg['message']], [x[1] for x in zernio.external_page_replies(self.db, s, cutoff)])
            self.assertEqual([], zernio.external_page_replies(self.db,Scope('default',s.channel,s.account,s.sender),cutoff))
            get.assert_called_once()
            asked = get.call_args.kwargs['params']
            self.assertEqual(('desc', 100), (asked['sortOrder'], asked['limit']))  # Newest first, or long chats hide staff.
            for days, seen in ((3, True), (8, False)):
                late = f'2026-12-{17 + days}T14:00:00+03:00'
                found = [x[1] for x in zernio.external_page_replies(self.db, s, late)]
                self.assertEqual(seen, msg['message'] in found, days)
            get.side_effect = zernio.requests.Timeout()
            self.assertEqual([], zernio.external_page_replies(self.db,s,cutoff))

    def test_history_merges_one_external_reply_without_duplicate_or_cart_write(self):
        from datetime import datetime
        self.db.execute('''CREATE TABLE messages(id INTEGER PRIMARY KEY, direction TEXT, text TEXT,
            raw_payload TEXT, image_url TEXT, message_type TEXT, created_at TEXT, store_id TEXT, sender_id TEXT)''')
        s = self.scope
        for idx, (direction, text) in enumerate([('incoming','شكد سعره'),('outgoing','17 ألف'),('incoming','اي')],1):
            self.db.execute("INSERT INTO messages VALUES(?,?,?,'{}','','text',?,?,?)",
                            (idx, direction, text, f'2026-12-17T12:0{idx}:00+03:00',s.store,s.sender))
        self.db.commit()
        event = self.entry.store.append(s,'incoming:3',kind='message',actor='customer',payload={'text':'اي'})
        module = Mock()
        module.get_ai_model.return_value = 'synthetic'
        module.get_order_confirmation_text.return_value = 'تم تثبيت الطلب. الفحص عند الاستلام'
        reader = live.make_entry(module, self.db, s, lambda *_:False).runtime.history_loader
        timestamp = datetime.fromisoformat('2026-12-17T12:02:00+03:00').timestamp()
        with patch.object(zernio, 'external_page_replies', return_value=[
                (timestamp, '17 ألف'), (timestamp+10, 'تحبين أدزلج صور الألوان؟')]) as external:
            for mode in [False,True]:
                history = reader(s,event['id'],consultation=mode)
                self.assertEqual(['customer','assistant','staff'],[r['actor'] for r in history])
                self.assertEqual('تحبين أدزلج صور الألوان؟', history[-1]['text'])
            external.assert_called_once()
        self.assertEqual(3, self.db.execute('SELECT COUNT(*) FROM messages').fetchone()[0])
        self.assertFalse(self.entry.store.snapshot(s)['data']['cart'])

    def test_sold_out_largest_row_cannot_change_the_age_of_remaining_sizes(self):
        product = dict(store_id='baraah-kids',product_id='P035',sizes='من 1 الى 4 سنوات',
                       selection_mode='age',size_system='age',colors='نيلي')
        stock = [dict(color='نيلي',size=s,quantity=i) for i,s in enumerate(('XXL','XL','L'))]
        for rows in [stock,stock[1:]]:
            normalized = warehouse_sync.normalize_variants_for_product(product,rows)
            self.assertEqual('36 شهر', next(r['size'] for r in normalized if r['quantity']==1))
