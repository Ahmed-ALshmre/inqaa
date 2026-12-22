"""Task 1 acceptance tests: purchase-signal auto-resume (Dec 22 spec)."""
import json
import os
import unittest
from unittest.mock import Mock, patch

from account_app import app as m
from account_app.sales_runtime import Scope, live
from account_app.sales_runtime.contracts import DecisionUnavailable
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.orders import CONFIRMATION
from account_app.sales_runtime.purchase_signal import purchase_signal
from account_app.sales_runtime.store import Store, encode
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures
from account_app.tests import test_sales_runtime_live as live_fixtures


class PurchaseSignalUnitTests(unittest.TestCase):
    def test_contact_signals(self):
        for text in (
            '07801234567',
            '٠٧٨٠١٢٣٤٥٦٧',
            '780 123 4567',
            '+964 770-123-4567',
            '00964 780 123 4567',
            'بغداد الكرادة قرب ساحة كهرمانة 07801234567',
            'قرب ساحة كهرمانة',
            'شارع الربيعي زيونة',
            'بغداد الكرادة',
        ):
            with self.subTest(text=text):
                self.assertEqual('contact', purchase_signal(text))

    def test_confirm_signals_and_exclusions(self):
        for text in ('ثبتي', 'احجزيلي', 'اريد اطلب', 'تمام ثبت', 'اوكي احجز', 'ثبت الطلب'):
            with self.subTest(text=text):
                self.assertEqual('confirm', purchase_signal(text))
        for text in ('تمام', 'اوك', 'اوكي', 'نعم', 'اي', 'ماشي', 'شكد التوصيل لبغداد؟', 'لا تثبت', 'شلون احجز؟'):
            with self.subTest(text=text):
                self.assertIsNone(purchase_signal(text))


class EntrypointPurchaseResumeTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def _setup_baraah_cart_and_pause(self, *, pause_reason='sales_runtime_review', handoff_reason=None):
        self.replay(
            store='baraah-kids',
            facts=dict(
                product_id='P1',
                product_name='فستان اختبار بناتي',
                product_type='dresses',
                sizes='من 2 إلى 8 سنوات',
                colors='وردي، أبيض',
                price='15000',
            ),
        )
        self.entry.responses.writer = lambda ctx: [dict(type='text', text='دزّيلي العنوان ورقم الموبايل حتى أثبتلج الحجز؟')]
        self.send('اريد وردي عمر 5 سنوات')
        snap = self.entry.store.snapshot(self.scope)
        state = snap['data']
        self.assertEqual(1, len(state['cart']))
        state['control_mode'] = 'human'
        if handoff_reason:
            state['handoff_reason'] = handoff_reason
        else:
            state.pop('handoff_reason', None)
        state['pause_reason'] = pause_reason
        self.db.execute(
            'UPDATE sales_v2_scopes SET version=version+1, data=? WHERE scope=?',
            (encode(state), self.scope.key),
        )
        self.db.commit()

    def test_resumes_after_sales_runtime_review_and_books_once(self):
        self._setup_baraah_cart_and_pause(pause_reason='sales_runtime_review')
        self.decide.side_effect = DecisionUnavailable('offline')
        result, _ = self.send('بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        self.assertEqual('booked', result['action'], result)
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])
        task = self.db.execute(
            "SELECT payload FROM sales_v2_order_tasks WHERE scope=? AND kind='confirmation'",
            (self.scope.key,),
        ).fetchone()
        self.assertIsNotNone(task)
        self.assertEqual(CONFIRMATION, json.loads(task[0])['text'])
        state = self.entry.store.snapshot(self.scope)['data']
        self.assertEqual('active', state['control_mode'])
        self.assertTrue(
            any(a.get('reason') == 'purchase_signal_resume' for a in state.get('activity', [])),
            state.get('activity'),
        )
        # Duplicate delivery of the exact same message_id must not create a second order.
        dup = self.entry.receive(
            store_id=self.sid, channel='chatwoot', account_id='audit', sender_id='replay',
            message_id=str(self.mid), text='بغداد الكرادة قرب ساحة كهرمانة 07801234567',
            ad={'ad_id': 'ad-audit'},
        )
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])
        self.assertIn(dup['action'], {'booked', 'superseded', 'already_handled'})

    def test_does_not_resume_on_order_tracking_handoff(self):
        self._setup_baraah_cart_and_pause(
            pause_reason='sales_runtime_review',
            handoff_reason='order_tracking',
        )
        result, parts = self.send('بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        self.assertEqual('human', result['action'], result)
        self.assertEqual([], parts)
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def test_does_not_resume_on_bare_tamam(self):
        self._setup_baraah_cart_and_pause(pause_reason='sales_runtime_review')
        result, parts = self.send('تمام')
        self.assertEqual('human', result['action'], result)
        self.assertEqual([], parts)
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])


class LivePurchaseResumeTests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    phone = live_fixtures.LiveSalesRuntimeTests.phone
    address = live_fixtures.LiveSalesRuntimeTests.address
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    post = live_fixtures.LiveSalesRuntimeTests.post
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch
    incoming = live_fixtures.LiveSalesRuntimeTests.incoming
    work = live_fixtures.LiveSalesRuntimeTests.work
    model_response = staticmethod(live_fixtures.LiveSalesRuntimeTests.model_response)

    def _prepare_paused_cart(self, pause_reason='sales_runtime_review', handoff_reason=None, incomplete=False):
        with patch.object(
            m.ai_transport, 'post',
            side_effect=[
                self.model_response(dict(
                    intent='continue' if incomplete else 'buy',
                    changes=[dict(values=dict(
                        product_id='P1',
                        size='44',
                        **({} if incomplete else {'color': 'أزرق'}),
                    ))],
                    contact={},
                )),
                self.model_response({'parts': [{'type': 'text', 'text': 'متوفر عيوني، يا لون تحبين؟' if incomplete else 'متوفر أزرق قياس 44، دزّيلي العنوان ورقم الموبايل حتى أثبتلج الحجز؟'}]}),
            ],
        ):
            self.incoming(100, 'اريد قياس 44' if incomplete else 'اريد ازرق قياس 44')
            self.work()
        with m.app.app_context():
            db = m.get_db()
            m.create_human_review(
                db,
                {'sender_id': self.sender, 'store_id': 'khuyoot', 'text': 'سؤال قديم'},
                'مراجعة اختبار',
                notify_telegram=False,
            )
            m.set_customer_ai_enabled(db, self.sender, False, reason=pause_reason)
            if handoff_reason:
                row = live.route(db, self.sender)
                scope = live.scope_for(row)
                snap = Store(db).snapshot(scope)
                snap['data']['handoff_reason'] = handoff_reason
                db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (encode(snap['data']), scope.key))
                db.commit()

    def test_live_resumes_sales_runtime_review_and_books_once(self):
        self._prepare_paused_cart(pause_reason='sales_runtime_review')
        self.transport.reset_mock()
        self.incoming(101, 'بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        _, result = self.work()
        self.assertTrue(result.get('ok'), result)
        self.assertEqual('booked', result.get('action'), result)
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual(1, db.execute('SELECT COUNT(*) FROM orders WHERE sender_id=?', (self.sender,)).fetchone()[0])
            self.assertTrue(m.is_customer_ai_enabled(db, self.sender))
        sent_texts = [call.args[2][0]['text'] for call in self.transport.call_args_list if call.args[2][0].get('type') == 'text']
        self.assertIn(CONFIRMATION, sent_texts)
        # Re-delivering exact same webhook id must not create duplicate orders.
        self.incoming(101, 'بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        self.work()
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual(1, db.execute('SELECT COUNT(*) FROM orders WHERE sender_id=?', (self.sender,)).fetchone()[0])

    def test_live_manual_pause_never_resumes(self):
        self._prepare_paused_cart(pause_reason='manual')
        self.transport.reset_mock()
        self.incoming(102, 'بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        _, result = self.work()
        self.assertEqual('ai_disabled', result.get('reason'), result)
        self.transport.assert_not_called()
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual(0, db.execute('SELECT COUNT(*) FROM orders WHERE sender_id=?', (self.sender,)).fetchone()[0])
            self.assertFalse(m.is_customer_ai_enabled(db, self.sender))

    def test_live_does_not_resume_after_staff_reply(self):
        self._prepare_paused_cart(pause_reason='sales_runtime_review')
        with m.app.app_context():
            db = m.get_db()
            token = m._current_store_id.set('khuyoot')
            try:
                m.save_message(
                    db, self.sender, 'outgoing', 'text', 'أهلاً حبيبتي أني أتابع وياج',
                    raw_payload={'sender_type': 'staff'},
                )
            finally:
                m._current_store_id.reset(token)
            db.commit()
        self.transport.reset_mock()
        self.incoming(103, 'بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        _, result = self.work()
        self.assertEqual('ai_disabled', result.get('reason'), result)
        self.transport.assert_not_called()

    def test_live_setting_can_disable_purchase_resume(self):
        self._prepare_paused_cart(pause_reason='sales_runtime_review')
        with m.app.app_context():
            db = m.get_db()
            m.set_store_setting(db, 'sales_purchase_resume_enabled', '0', 'khuyoot')
        self.transport.reset_mock()
        self.incoming(104, 'بغداد الكرادة قرب ساحة كهرمانة 07801234567')
        _, result = self.work()
        self.assertEqual('ai_disabled', result.get('reason'), result)
        self.transport.assert_not_called()

    def test_live_incomplete_cart_resumes_and_asks_only_missing_field(self):
        self._prepare_paused_cart(pause_reason='sales_runtime_review', incomplete=True)
        self.transport.reset_mock()
        with patch.object(
            m.ai_transport, 'post',
            side_effect=[
                self.model_response(dict(intent='buy', changes=[], contact={'phone': '07801234567', 'address': 'بغداد الكرادة قرب ساحة كهرمانة'})),
                self.model_response({'parts': [{'type': 'text', 'text': 'عيوني باقي بس تحددين اللون ماروني لو أزرق؟'}]}),
            ],
        ):
            self.incoming(105, 'بغداد الكرادة قرب ساحة كهرمانة 07801234567')
            _, result = self.work()
        self.assertTrue(result.get('ok'), result)
        self.assertNotEqual('booked', result.get('action'))
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual(0, db.execute('SELECT COUNT(*) FROM orders WHERE sender_id=?', (self.sender,)).fetchone()[0])
            self.assertTrue(m.is_customer_ai_enabled(db, self.sender))
        self.assertTrue(self.transport.called)


if __name__ == '__main__':
    unittest.main()
