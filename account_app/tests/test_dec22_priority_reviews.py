"""Task 2 acceptance tests: no silent ai_disabled & priority review queue (Dec 22 spec)."""
import unittest
from unittest.mock import patch

from account_app import app as m, inbox_queries
from account_app.tests import test_sales_runtime_live as live_fixtures


class PriorityReviewQueueTests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    phone = live_fixtures.LiveSalesRuntimeTests.phone
    address = live_fixtures.LiveSalesRuntimeTests.address
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    post = live_fixtures.LiveSalesRuntimeTests.post
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch
    incoming = live_fixtures.LiveSalesRuntimeTests.incoming
    work = live_fixtures.LiveSalesRuntimeTests.work
    model_response = staticmethod(live_fixtures.LiveSalesRuntimeTests.model_response)

    def _enroll_and_pause_manual(self):
        with patch.object(
            m.ai_transport, 'post',
            side_effect=[
                self.model_response(dict(intent='continue', changes=[], contact={})),
                self.model_response({'parts': [{'type': 'text', 'text': 'أهلاً حبيبتي، سعره {{unit_price}}، يا قياس تلبسين؟'}]}),
            ],
        ):
            self.incoming(200, 'شكد السعر؟')
            self.work()
        with m.app.app_context():
            db = m.get_db()
            m.set_customer_ai_enabled(db, self.sender, False, reason='manual')

    def test_manual_pause_creates_one_review_and_updates_on_second_message(self):
        self._enroll_and_pause_manual()
        self.transport.reset_mock()
        self.incoming(201, 'متوفر لون أزرق؟')
        _, res1 = self.work()
        self.assertEqual('ai_disabled', res1['reason'])
        self.assertIsNotNone(res1.get('human_review_id'))
        self.transport.assert_not_called()

        with m.app.app_context():
            db = m.get_db()
            rows1 = db.execute(
                "SELECT id, message_text, priority, reason FROM human_reviews WHERE sender_id=? AND status='pending'",
                (self.sender,),
            ).fetchall()
            self.assertEqual(1, len(rows1))
            self.assertEqual('buying_question', rows1[0]['priority'])
            first_id = rows1[0]['id']

        # Second message with phone/address updates the SAME review and escalates to hot_checkout.
        self.incoming(202, 'بغداد الكرادة 07801234567')
        _, res2 = self.work()
        self.assertEqual('ai_disabled', res2['reason'])
        with m.app.app_context():
            db = m.get_db()
            rows2 = db.execute(
                "SELECT id, message_text, priority, reason FROM human_reviews WHERE sender_id=? AND status='pending'",
                (self.sender,),
            ).fetchall()
            self.assertEqual(1, len(rows2))
            self.assertEqual(first_id, rows2[0]['id'])
            self.assertIn('07801234567', rows2[0]['message_text'])
            self.assertEqual('hot_checkout', rows2[0]['priority'])
            self.assertIn('🔥 حجز جاهز', rows2[0]['reason'])

    def test_priority_sorting_in_problems_queue_and_human_reviews(self):
        with m.app.app_context():
            db = m.get_db()
            token = m._current_store_id.set('khuyoot')
            try:
                for sid, msg, reason, ts in (
                    ('khuyoot::cw-1-901', 'هلو', 'مراجعة عادية', '2026-12-22T12:05:00+03:00'),
                    ('khuyoot::cw-1-902', 'طلبي ما وصل', 'خدمة مطلوبة: order_tracking', '2026-12-22T12:04:00+03:00'),
                    ('khuyoot::cw-1-903', 'شكد سعره ومتوفر أزرق؟', 'سؤال منتج', '2026-12-22T12:03:00+03:00'),
                    ('khuyoot::cw-1-904', 'بغداد المنصور 07709998877', 'مراجعة متوقفة', '2026-12-22T12:01:00+03:00'),
                ):
                    m.get_or_create_customer(db, sid, 'p1', 'facebook')
                    m.save_message(db, sid, 'incoming', 'text', msg)
                    db.execute('UPDATE messages SET created_at=? WHERE sender_id=?', (ts, sid))
                    db.execute('UPDATE customers SET last_seen_at=? WHERE sender_id=?', (ts, sid))
                    m.create_human_review(db, {'sender_id': sid, 'store_id': 'khuyoot', 'text': msg}, reason, notify_telegram=False)
                db.commit()
            finally:
                m._current_store_id.reset(token)

        resp = self.client.get('/api/conversations?status=problems&store_id=khuyoot')
        self.assertEqual(200, resp.status_code, resp.get_json())
        senders = [row['sender_id'] for row in resp.get_json()['conversations']]
        self.assertEqual(
            ['khuyoot::cw-1-904', 'khuyoot::cw-1-903', 'khuyoot::cw-1-902', 'khuyoot::cw-1-901'],
            senders,
        )
        self.assertEqual('hot_checkout', resp.get_json()['conversations'][0]['human_review_priority'])

    def test_global_off_trivial_greeting_does_not_create_duplicate_or_downgrade(self):
        self._enroll_and_pause_manual()
        with m.app.app_context():
            db = m.get_db()
            m.set_customer_ai_enabled(db, self.sender, True, allow_manual_resume=True)
            m.set_store_ai_enabled(db, 'khuyoot', False)
        self.incoming(205, 'بغداد المنصور 07701112233')
        self.work()
        self.incoming(206, 'السلام عليكم')
        self.work()
        with m.app.app_context():
            db = m.get_db()
            rows = db.execute(
                "SELECT id, priority, reason, message_text FROM human_reviews WHERE sender_id=? AND status='pending'",
                (self.sender,),
            ).fetchall()
            self.assertEqual(1, len(rows))
            self.assertEqual('hot_checkout', rows[0]['priority'])
            self.assertIn('07701112233', rows[0]['message_text'])


if __name__ == '__main__':
    unittest.main()
