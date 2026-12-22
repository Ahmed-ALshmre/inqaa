"""Section 5.3 verification: 12 synthetic end-to-end dialogues (zero real customer data, isolated offline)."""
import json
import unittest
from unittest.mock import Mock, patch

from account_app import app as m, zernio
from account_app.sales_runtime.contracts import DecisionUnavailable
from account_app.sales_runtime.orders import CONFIRMATION
from account_app.sales_runtime.store import encode
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures
from account_app.tests import test_sales_runtime_live as live_fixtures


class Synthetic12DialoguesTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def _baraah_catalog(self, *, main_facts=None):
        base = dict(
            product_id='P1', product_name='تراك شتوي أطفال', product_type='tracksuits',
            audience='girls', sizes='من 3 إلى 8 سنوات', colors='وردي، أبيض',
            price='12000', offer='قطعتين ب20 الف', stock='متوفر', status='active',
            image_url='https://catalog.test/p1.jpg', ad_ids=['ad-audit'],
        )
        base.update(main_facts or {})
        self.replay(store='baraah-kids', facts=base, fee=5000)
        self.products = [
            self.products[0],
            dict(product_id='P2', store_id='baraah-kids', product_name='تراك بناتي أزرق',
                 product_type='tracksuits', audience='girls', sizes='من 3 إلى 8 سنوات',
                 colors='أزرق، أخضر', price='13000', stock='متوفر', status='active',
                 image_url='https://catalog.test/p2.jpg', ad_ids=[]),
            dict(product_id='P3', store_id='baraah-kids', product_name='فستان شتوي بناتي',
                 product_type='dresses', audience='girls', sizes='من 4 إلى 7 سنوات',
                 colors='أخضر، أحمر', price='14000', stock='متوفر', status='active',
                 image_url='https://catalog.test/p3.jpg', ad_ids=[]),
        ]
        self.entry.responses.policy_loader = lambda _: {'delivery_fee': {'بغداد': 5000}}

    def test_dialogue_01_greeting_price_tamam_contact_creates_one_order(self):
        self._baraah_catalog(main_facts=dict(offer=''))
        # 1. Greeting
        r1, p1 = self.send('السلام عليكم')
        self.assertEqual('continue', r1['action'], r1)
        self.assertIn('تراك شتوي أطفال', self.text(p1))
        # 2. Price & selection
        self.entry.responses.writer = lambda ctx: [dict(type='text', text='سعره 12 ألف، تحبين أثبته الج؟')]
        r2, p2 = self.send('شكد السعر اريد وردي عمر 5 سنوات')
        self.assertEqual('continue', r2['action'], r2)
        # 3. Bare "تمام" after price -> asks phone & address
        self.entry.responses.writer = replay_fixtures.OfflineWriter()
        r3, p3 = self.send('تمام')
        self.assertEqual('continue', r3['action'], r3)
        self.assertIn('العنوان', self.text(p3))
        # 4. Phone & address -> books ONE order
        r4, _ = self.send('بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        self.assertEqual('booked', r4['action'], r4)
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def test_dialogue_02_oos_color_returns_two_alternatives_with_photos(self):
        self._baraah_catalog()
        r, parts = self.send('اريد لون أخضر')
        self.assertEqual('continue', r['action'], r)
        imgs = [p for p in parts if p.get('type') == 'image']
        self.assertGreaterEqual(len(imgs), 2, parts)

    def test_dialogue_03_age_outside_model_returns_alternatives_for_age(self):
        self._baraah_catalog(main_facts=dict(sizes='من 9 إلى 14 سنة'))
        r, parts = self.send('متوفر لعمر 5 سنوات؟')
        self.assertEqual('continue', r['action'], r)
        imgs = [p for p in parts if p.get('type') == 'image']
        self.assertGreaterEqual(len(imgs), 2, parts)
        self.assertIn('بدائل', self.text(parts))

    def test_dialogue_04_prior_review_then_contact_auto_resumes_and_books(self):
        self._baraah_catalog(main_facts=dict(offer=''))
        self.entry.responses.writer = lambda ctx: [dict(type='text', text='دزّيلي العنوان ورقم الموبايل؟')]
        self.send('اريد وردي عمر 5 سنوات')
        snap = self.entry.store.snapshot(self.scope)
        st = snap['data']
        st['control_mode'] = 'human'
        st['pause_reason'] = 'sales_runtime_review'
        self.db.execute('UPDATE sales_v2_scopes SET version=version+1, data=? WHERE scope=?', (encode(st), self.scope.key))
        self.db.commit()
        r, _ = self.send('بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        self.assertEqual('booked', r['action'], r)
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def test_dialogue_05_unrecorded_length_question_keeps_selling_active(self):
        self._baraah_catalog(main_facts=dict(measurements='', description='', notes=''))
        r, parts = self.send('شكد طوله؟')
        self.assertEqual('continue', r['action'], r)
        self.assertIn('أتأكدلج', self.text(parts))
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])
        self.assertEqual(1, self.db.execute("SELECT COUNT(*) FROM product_questions WHERE topic='length'").fetchone()[0])

    def test_dialogue_06_unknown_image_then_text_question_gets_answer(self):
        self._baraah_catalog()
        r1, p1 = self.send('', kind='image', refs=['unknown-sim-1'], ad=False)
        self.assertEqual('media_unresolved', r1['action'], r1)
        self.assertIn('هاي الصورة من يا موديل', self.text(p1))
        r2, p2 = self.send('عمر 5 شكد السعر', ad=False)
        self.assertEqual('continue', r2['action'], r2)
        self.assertTrue(self.text(p2).strip())

    def test_dialogue_07_order_not_arrived_reassures_without_asking_age(self):
        self._baraah_catalog()
        self.db.execute(
            """INSERT INTO orders(store_id, sender_id, phone, province, address, status, order_items, total_amount, created_at)
               VALUES('baraah-kids', 'replay', '07801234567', 'بغداد', 'الكرادة', 'new', '[]', 17000, '2026-12-20T10:00:00+03:00')"""
        )
        self.db.commit()
        r, parts = self.send('طلبي ما وصل', ad=False)
        self.assertEqual('order_tracking', r.get('reason'), r)
        reply = self.text(parts)
        self.assertIn('شركة التوصيل', reply)
        self.assertNotIn('عمر', reply)

    def test_dialogue_08_two_pieces_total_with_delivery_is_accurate(self):
        self._baraah_catalog()
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue', changes=[dict(values=dict(product_id='P1', quantity=2))])
        r, parts = self.send('المجموع مع التوصيل لقطعتين')
        self.assertNotEqual('booked', r['action'])
        self.assertIn('25 ألف', self.text(parts))

    def test_dialogue_09_two_children_two_ages_proposes_two_pieces(self):
        self._baraah_catalog()
        r, parts = self.send('عندي عمر 4 وعمر 7')
        self.assertEqual('continue', r['action'], r)
        reply = self.text(parts)
        self.assertIn('4 سنوات', reply)
        self.assertIn('7 سنوات', reply)
        self.assertIn('25 ألف', reply)

    def test_dialogue_10_kurdish_message_gets_clear_reply(self):
        self._baraah_catalog()
        r, parts = self.send('سڵاو، نرخی ئەم تراکە چەندە؟')
        self.assertEqual('continue', r['action'], r)
        reply = self.text(parts)
        self.assertTrue(reply.strip())
        self.assertIn('12', reply)


class SyntheticLiveDialogues11And12Tests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    phone = live_fixtures.LiveSalesRuntimeTests.phone
    address = live_fixtures.LiveSalesRuntimeTests.address
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    post = live_fixtures.LiveSalesRuntimeTests.post
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch
    incoming = live_fixtures.LiveSalesRuntimeTests.incoming
    work = live_fixtures.LiveSalesRuntimeTests.work

    def test_dialogue_11_model_fails_twice_sends_one_wait_message_then_review(self):
        outage = Mock(status_code=503)
        outage.json.return_value = {'error': {'message': 'unavailable'}}
        with patch.object(m.ai_transport, 'post', return_value=outage):
            self.incoming(911, 'ممكن تفاصيل القميص اللي بالاعلان')
            _, r1 = self.work()
            self.assertTrue(r1.get('retry_scheduled'), r1)
            self.transport.assert_not_called()
            _, r2 = self.work()
            self.assertTrue(r2.get('needs_human'), r2)
            self.assertTrue(r2.get('wait_message_sent'), r2)
        sent = [call.args[2][0]['text'] for call in self.transport.call_args_list if call.args[2][0].get('type') == 'text']
        self.assertEqual(['ثواني حبيبتي وأرجعلج 🌷'], sent)

    def test_dialogue_12_staff_backup_staff_replies_before_deadline_bot_stays_silent(self):
        with m.app.app_context():
            db = m.get_db()
            m.set_store_setting(db, 'ai_staff_backup_minutes', '5', 'khuyoot')
            m.set_store_ai_enabled(db, 'khuyoot', False)
        self.incoming(912, 'شكد سعره؟')
        with m.app.app_context():
            db = m.get_db()
            zernio._record_zernio_staff_echo(
                m, db, 'khuyoot', self.sender, 'acc-1',
                {'id': 'z-sim-12', 'platformMessageId': 'pm-sim-12', 'direction': 'outgoing', 'text': 'سعره 15 ألف عيوني'},
                '2026-12-22T12:00:00+00:00',
            )
        self.transport.reset_mock()
        _, res = self.work()
        self.assertEqual('staff_replied', res.get('reason'), res)
        self.transport.assert_not_called()


if __name__ == '__main__':
    unittest.main()
